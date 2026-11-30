package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

const (
	// DefaultDueScanInterval 是兜底扫描的间隔（统一设计 D12）：提交副本在投递前退出时，任务最多晚
	// RunTaskFastPathGrace 加一个间隔投出。
	DefaultDueScanInterval = 2 * time.Second
	// dueScanLimit 是一轮扫描读取的投递意图上限；没处理完的留给下一轮。
	dueScanLimit = 500
	// unknownRunTaskKindDelay 是不认识种类的行每次推后的时长：这样的行每分钟至多记一次 WARN，也不堵在到期列表的队头。
	unknownRunTaskKindDelay = time.Minute
)

// DueScanner 是兜底扫描循环：每隔 Interval 做一次 ScanDue。MySQL 后端经 leader 选主（锁名 workflow:due-scanner，
// 与周期补偿的 workflow:reconciler 不同），只有 leader 副本扫描；内存后端与内嵌的 assembly.Engine 在本进程运行。
// 租约切换瞬间两个副本可能同时扫描，同一行被投两份，多出的那份在领取时按 state 丢弃。
type DueScanner struct {
	Server   *Server
	Interval time.Duration
}

func (DueScanner) Name() string { return "workflow-due-scanner" }

// Start 立即扫描一轮（进程启动或刚成为 leader 时，已到期的行不再等一个间隔），之后每隔 Interval 扫描，ctx 取消后返回。
func (d DueScanner) Start(ctx context.Context) error {
	interval := d.Interval
	if interval <= 0 {
		interval = DefaultDueScanInterval
	}
	scan := func(ctx context.Context) {
		if _, err := d.Server.ScanDue(ctx); err != nil {
			d.Server.logger.Error("workflow due scan incomplete", "err", err)
		}
	}
	scan(ctx)
	runEvery(ctx, interval, scan)
	return nil
}

// DueScanResult 统计一轮兜底扫描。
type DueScanResult struct {
	// StickyFallbacks 是清除的过期 sticky 会话数。
	StickyFallbacks int
	// Delivered 是投出的任务数；Stale 是按 state 判定已陈旧并删除的投递意图数。
	Delivered int
	Stale     int
}

// ScanDue 是一轮兜底扫描：先处理 sticky schedule-to-start 期限已过的 Run（fallbackExpiredStickyAssignments），再读
// fire_at 已到的投递意图（至多 dueScanLimit 条），逐行按 state 判定陈旧（scanRunTask）：陈旧的删除，其余投递并记一次
// 投递，下一次补投在 RunTaskRedeliveryWait 之后。单行失败不影响其余行，错误汇总返回。
//
// 到期的行来自：提交副本在快路径投递前退出（立即行的 fire_at 是提交时刻加 RunTaskFastPathGrace）、投递失败的推后、
// 超出本地 timer 窗口的 Activity 重试退避与契约拒绝的退避、投递之后迟迟没有被领取（队列里丢失或在等空闲 Worker）。
func (s *Server) ScanDue(ctx context.Context) (DueScanResult, error) {
	var result DueScanResult
	now := s.clock.Now()
	fallbacks, err := s.fallbackExpiredStickyAssignments(now)
	result.StickyFallbacks = fallbacks
	errs := []error{err}
	tasks, err := s.mgr.ListDueRunTasks(now, dueScanLimit)
	if err != nil {
		return result, errors.Join(append(errs, err)...)
	}
	var backlogWorkflow, backlogActivity int
	for _, task := range tasks {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		delivered, stale, err := s.scanRunTask(ctx, task, now)
		if err != nil {
			errs = append(errs, fmt.Errorf("scan %s intent of run %s at event %d: %w", task.Kind, task.RunID, task.ScheduledEventID, err))
			// 推后出错的行：fire_at 升序的列表里它不再排在队头，挡住后面到期的行。
			if deferErr := s.mgr.DeferRunTask(task.RunTaskKey, now.Add(execution.RunTaskFastPathGrace), err.Error()); deferErr != nil {
				errs = append(errs, deferErr)
			}
			continue
		}
		if stale {
			result.Stale++
		}
		if !delivered {
			continue
		}
		result.Delivered++
		if !unclaimedRedelivery(task) {
			continue
		}
		s.logger.Warn("task dispatched but not claimed; redelivering",
			slog.String("kind", string(task.Kind)),
			slog.String("run_id", task.RunID),
			slog.Int64("scheduled_event_id", task.ScheduledEventID),
			slog.Int("deliveries", task.Deliveries),
			slog.Any("last_delivered_at", task.LastDeliveredAt),
		)
		if task.Kind == execution.RunTaskWorkflowTask {
			backlogWorkflow++
		} else {
			backlogActivity++
		}
	}
	s.telemetry.recordBacklog(ctx, backlogWorkflow, backlogActivity)
	return result, errors.Join(errs...)
}

// unclaimedRedelivery 报告扫描投出的 task 是不是「投递过、补投等待到期仍没有被领取」的补投：投递过（Deliveries > 0），
// 且上一次投递之后没有被推后（LastError 为空）。DeferRunTask 写 LastError（契约拒绝的退避、sticky 期限回落、入队失败、
// 扫描出错），RecordRunTaskDelivery 清空它，所以被推后的行到期再投不算投递丢失。只有这种补投记 WARN 与 backlog 计数，
// 两种 kind 同一口径。
func unclaimedRedelivery(task *execution.RunTask) bool {
	return task.Deliveries > 0 && task.LastError == ""
}

// scanRunTask 处理一行到期的投递意图 task（扫描时的快照）：
//
//   - WFT：Run 已不存在或已终态、WFT 已关闭（!WorkflowTaskOpen）、已 started、Run 因 ConfigError 暂停 → 陈旧；
//   - Activity：state 不存在、不是 Scheduled、attempt 或 stamp 与行不同 → 陈旧；重试退避还没到（副本间时钟偏差）→ 推后到
//     NextAttemptAt；
//   - 不认识的 kind（更新版本的副本写下的种类）→ 记 WARN，推后 unknownRunTaskKindDelay；
//   - 否则投递，并按快照记一次投递（settleRunTaskDelivery）。
//
// 陈旧的行用 DeleteStaleRunTask 按快照删除：判定之后行被重新写入或记过投递时不删。
func (s *Server) scanRunTask(ctx context.Context, task *execution.RunTask, now time.Time) (delivered, stale bool, err error) {
	switch task.Kind {
	case execution.RunTaskWorkflowTask:
		current, err := s.workflowTaskIntentCurrent(task)
		if err != nil {
			return false, false, err
		}
		if !current {
			return false, true, s.deleteStaleRunTask(task)
		}
		err = s.dispatchWorkflowTask(ctx, workflowTaskOfIntent(task))
		s.settleRunTaskDelivery(task, err)
		return err == nil, false, nil
	case execution.RunTaskActivityTask:
		st, ok, err := s.mgr.GetActivityState(task.RunID, task.ScheduledEventID)
		if err != nil {
			return false, false, err
		}
		if !ok || !activityIntentCurrent(st, task) {
			return false, true, s.deleteStaleRunTask(task)
		}
		if st.RetryBackoffPending(now) {
			return false, false, s.mgr.DeferRunTask(task.RunTaskKey, *st.NextAttemptAt, "retry backoff pending")
		}
		err = s.dispatchActivityTask(ctx, s.activityTaskFromState(st))
		s.settleRunTaskDelivery(task, err)
		return err == nil, false, nil
	default:
		// 新种类只在全部副本升级到认识它的版本之后才写入；这里是混跑时的双保险。
		s.logger.Warn("task intent of an unknown kind; deferred (written by a newer server version?)",
			slog.String("kind", string(task.Kind)), slog.String("run_id", task.RunID), slog.Int64("scheduled_event_id", task.ScheduledEventID))
		return false, false, s.mgr.DeferRunTask(task.RunTaskKey, now.Add(unknownRunTaskKindDelay), "unknown run task kind")
	}
}

// workflowTaskIntentCurrent 报告 WFT 的投递意图 task 是否仍对应待领取的 WFT：Run 运行中且没有暂停、WFT 仍 open 且没有
// started。Run 已不存在时返回 false。
func (s *Server) workflowTaskIntentCurrent(task *execution.RunTask) (bool, error) {
	state, err := s.mgr.GetWorkflowExecutionState(task.RunID)
	if errors.Is(err, execution.ErrRunNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if state.IsTerminal() || !state.WorkflowTaskOpen(task.ScheduledEventID) || state.WorkflowTask.StartedScheduledEventID == task.ScheduledEventID {
		return false, nil
	}
	run, err := s.mgr.Get(task.RunID)
	if errors.Is(err, execution.ErrRunNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return run.ConfigError == "", nil
}

// deleteStaleRunTask 按快照删除一行陈旧的投递意图。
func (s *Server) deleteStaleRunTask(task *execution.RunTask) error {
	if _, err := s.mgr.DeleteStaleRunTask(task); err != nil {
		return err
	}
	s.logger.Debug("stale task intent deleted",
		slog.String("kind", string(task.Kind)), slog.String("run_id", task.RunID), slog.Int64("scheduled_event_id", task.ScheduledEventID))
	return nil
}
