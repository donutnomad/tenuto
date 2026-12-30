package engine

import (
	"context"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	tenutotel "github.com/donutnomad/tenuto/telemetry"

	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/dispatch"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"go.opentelemetry.io/otel/attribute"
)

// activityTaskFromState 按 Run 与 Activity state 重建任务。读不到 Run 时返回错误、由扫描器重投：任务缺了 Workflow ID 与 header
// 仍会被执行，Activity 读到的租户等值是空的。
func (s *Server) activityTaskFromState(st *execution.ActivityState) (protocol.Task, error) {
	run, err := s.mgr.Get(st.RunID)
	if err != nil {
		return protocol.Task{}, err
	}
	task := execution.ActivityTaskFromState(run, st)
	task.TaskQueue = dispatch.NormalizeActivityTaskQueue(task.TaskQueue)
	return task, nil
}

// dispatchActivityState 重建并投递 st 这个 attempt 的任务。
func (s *Server) dispatchActivityState(ctx context.Context, st *execution.ActivityState) error {
	task, err := s.activityTaskFromState(st)
	if err != nil {
		return err
	}
	return s.dispatchActivityTask(ctx, task)
}

// startActivityTimers 为刚调度的 Activity 的首个 attempt 挂扫描窗口内到期的 ScheduleToClose 与 ScheduleToStart（armNear），
// now 是调度时刻。
func (s *Server) startActivityTimers(runID string, cmd history.Command, scheduledEventID int64, now time.Time) {
	if cmd.ScheduleToCloseTimeout > 0 {
		s.armNear(activityTimerRef(timerActivityScheduleToClose, runID, scheduledEventID), now.Add(cmd.ScheduleToCloseTimeout))
	}
	if cmd.ScheduleToStartTimeout > 0 {
		s.armNear(activityTimerRef(timerActivityScheduleToStart, runID, scheduledEventID), now.Add(cmd.ScheduleToStartTimeout))
	}
}

// handleActivityTimeoutDue 是扫描器按 Activity 到期列（最早生效的超时）挂的 timer 的入口：读 state，处理截止时间已到的
// 那一类超时（execution.ExpiredActivityTimeout，优先级同 activityTimeoutTypes）。心跳推后了超时、attempt 已换或已结束时
// 没有已到的超时，直接返回；下一轮扫描按新的到期列重挂。
func (s *Server) handleActivityTimeoutDue(runID string, scheduledEventID int64) {
	st, ok, err := s.mgr.GetActivityState(runID, scheduledEventID)
	if err != nil || !ok {
		return
	}
	if reason, expired := execution.ExpiredActivityTimeout(st, s.clock.Now()); expired {
		s.handleActivityTimeoutAttempt(runID, scheduledEventID, st.Attempt, reason)
	}
}

// handleActivityTimeout 按持久化状态的当前 attempt 处理一次超时。
func (s *Server) handleActivityTimeout(runID string, scheduledEventID int64, reason protocol.TimeoutType) {
	st, ok, err := s.mgr.GetActivityState(runID, scheduledEventID)
	if err != nil || !ok {
		return
	}
	s.handleActivityTimeoutAttempt(runID, scheduledEventID, st.Attempt, reason)
}

func (s *Server) handleActivityTimeoutAttempt(runID string, scheduledEventID int64, attempt int, reason protocol.TimeoutType) {
	// activity 超时 timer goroutine 写 ActivityTimedOut 事件并经 HandleActivityFailed 改 run 事件/state、
	// 可能调度 WFT，须拿 per-(namespace, workflowID) keyed lock 与并发 WFT/signal 串行。所有 activity 超时入口
	// （s2c/hb/s2s/total timer）都汇聚到本函数，在此统一加锁；HandleActivityFailed
	// 不拿 keyed lock、WFT 随事务调度、提交后仅异步入队，同 workflowID 不重入。timer 无请求 ctx，用 Background。
	ref, release, err := s.lockRunWorkflow(context.Background(), runID)
	if err != nil {
		return
	}
	defer release()

	attempt = history.NormalizeActivityAttempt(attempt)
	if status, err := s.GetRunStatus(runID); err != nil || status != history.StatusRunning {
		return
	}
	// 前置校验读 ActivityState：已终态或 attempt 已变化的超时是过期的。
	st, ok, err := s.mgr.GetActivityState(runID, scheduledEventID)
	if err != nil || !ok || st.IsTerminal() || st.Attempt != attempt {
		return // stale 超时
	}
	ctx := s.telemetry.extract(context.Background(), st.TraceContext)
	ctx, span := s.telemetry.start(ctx, "FailActivity",
		attribute.String(tenutotel.AttrWorkflowRunID, runID),
		attribute.Int64(tenutotel.AttrScheduledEventID, scheduledEventID),
		attribute.Int(tenutotel.AttrAttempt, history.NormalizeActivityAttempt(attempt)),
	)
	defer tenutotel.FinishSpan(span, nil)
	tid, bid, err := ref.branch.treeID, ref.branch.branchID, ref.branch.err
	if err != nil {
		return
	}
	timeoutCtx := ctx
	var failure execution.ActivityFailureResult
	if err := s.runInTx(timeoutCtx, "timeout_activity", func(tx execution.ExecutionTx) error {
		var err error
		failure, err = execution.TimeoutActivity(tx, execution.ActivityTransition{
			RunID: runID, TreeID: tid, BranchID: bid,
			ScheduledEventID: scheduledEventID, Attempt: attempt, Stamp: st.Stamp, Now: s.clock.Now(),
		}, reason)
		if err != nil || !failure.Terminal {
			return err
		}
		return s.ensureWorkflowTask(timeoutCtx, tx, runID, nil)
	}); err != nil {
		s.logger.Error("mark activity timed out failed", "run_id", runID, "scheduled_event_id", scheduledEventID, "attempt", attempt, "reason", reason, "err", err)
		return
	}
	if !failure.Applied {
		return
	}
	s.settleActivityFailure(runID, scheduledEventID, failure)
}
