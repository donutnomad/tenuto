package engine

import (
	"context"
	"log/slog"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/domain/sticky"
)

// stickyFallbackScanLimit 给单轮 sticky 期限扫描封顶，避免大批量 sticky 同时过期时单轮无界。
// 未处理完的剩余部分由下一轮扫描继续。
const stickyFallbackScanLimit = 256

// dequeueWorkflowTask 长轮询一个 Workflow Task：定向给 workerIdentity 的 sticky 投递与普通投递都能领到。轮询按调用方
// 与队列的期限进行；sticky schedule-to-start 期限的回落由兜底扫描负责（fallbackExpiredStickyAssignments）。
func (s *Server) dequeueWorkflowTask(ctx context.Context, workerIdentity string) (protocol.TaskLease, error) {
	lease, err := s.wfQueue.DequeueForWorker(ctx, workerIdentity)
	if err != nil && ctx.Err() != nil {
		return protocol.TaskLease{}, ctx.Err()
	}
	return lease, err
}

// fallbackExpiredStickyAssignments 是兜底扫描（ScanDue）的 sticky 回落扫描，返回清除的会话数。候选是会话有 Worker、
// open WFT 等待领取已超过 sticky schedule-to-start 期限的运行中 Run（ListStickyFallbackCandidates），按会话谓词复核：
// 此刻仍 Routable 的跳过；其余清除会话（sticky.Session.Cleared）——期限已过的（FallbackDue）之后改投普通队列，
// 已经失效的（WFT 超时或失败、reset 之后不再 Bound）顺手清理，不让它们一直占着扫描名额。已 started 的 WFT 跳过，
// 留给领取它的 Worker 完成。
//
// 队列自己在 routing deadline 把定向投递交给普通 poller 时（TaskQ，HandlesStickyRoutingDeadline），扫描只清除会话；其它
// 队列（内存队列）的定向投递不会自己回落，清除会话后把 open WFT 的投递意图推到 now（DeferRunTask），同一轮扫描随后把它
// 投进普通通道。
func (s *Server) fallbackExpiredStickyAssignments(now time.Time) (int, error) {
	candidates, err := s.mgr.ListStickyFallbackCandidates(now.Add(-sticky.ScheduleToStartTimeout), stickyFallbackScanLimit)
	if err != nil {
		return 0, err
	}
	handledByQueue := s.wfQueue.HandlesStickyRoutingDeadline()
	cleared := 0
	for _, candidate := range candidates {
		runID, state := candidate.State.RunID, candidate.State
		// 已被领取的 WFT 留给领取它的 Worker 完成。正常情况下领取时调度时间清空、它不会是候选；滚动升级期间上一版本副本
		// 领取的 WFT 不清 open_workflow_task_scheduled_at 列，仍会被选中：这时清除会话会让 sticky_generation 加一，上一版本
		// 副本随后按旧 fence 拒绝这个 WFT 的合法完成，只能等 start-to-close 超时。
		if state.WorkflowTask.StartedScheduledEventID == state.OpenWorkflowTaskEventID {
			continue
		}
		if candidate.Session.Routable(state.WorkflowTaskView(), now) {
			continue
		}
		_, ok, err := s.mgr.ClearStickySession(candidate.Session)
		if err != nil {
			return cleared, err
		}
		// 没清掉说明会话已被 WFT 完成事务更替。
		if !ok {
			continue
		}
		cleared++
		if handledByQueue || state.WorkflowTask.OpenScheduledAt == nil {
			continue
		}
		key := execution.RunTaskKey{RunID: runID, Kind: execution.RunTaskWorkflowTask, ScheduledEventID: state.OpenWorkflowTaskEventID}
		if err := s.mgr.DeferRunTask(key, now, "sticky schedule-to-start timeout"); err != nil {
			// 会话已清除：投递意图在它原来的补投时刻投进普通通道。
			s.logger.Warn("move sticky workflow task intent to now failed; it is redelivered at its next redelivery time",
				slog.String("run_id", runID), slog.Int64("scheduled_event_id", key.ScheduledEventID), slog.Any("err", err))
		}
	}
	return cleared, nil
}
