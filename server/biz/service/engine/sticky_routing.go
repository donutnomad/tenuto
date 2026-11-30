package engine

import (
	"context"
	"log/slog"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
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

// fallbackExpiredStickyAssignments 是兜底扫描（ScanDue）的 sticky 期限扫描：清除 schedule-to-start 期限已过、WFT 仍未
// started 的 sticky 会话，返回清除的会话数。队列自己在 routing deadline 把定向投递交给普通 poller 时（TaskQ，
// HandlesStickyRoutingDeadline），扫描只清除会话；其它队列（内存队列）的定向投递不会自己回落，清除会话后把 open WFT
// 的投递意图推到 now（DeferRunTask），同一轮扫描随后按已清除的 sticky 把它投进普通通道。
func (s *Server) fallbackExpiredStickyAssignments(now time.Time) (int, error) {
	candidates, err := s.mgr.ListExpiredStickyExecutions(now, stickyFallbackScanLimit)
	if err != nil {
		return 0, err
	}
	handledByQueue := s.wfQueue.HandlesStickyRoutingDeadline()
	cleared := 0
	for _, state := range candidates {
		runID := state.RunID
		// 已被 Worker 领取的 Workflow Task 留给它完成：重投会签发新的 task token，激活 ID 随之改变，
		// 新任务过不了激活 fence，原 Worker 的提交又被清除 sticky 后的代数 fence 拒绝。
		if state.WorkflowTask.StartedScheduledEventID == state.OpenWorkflowTaskEventID {
			continue
		}
		_, ok, err := s.mgr.ClearStickyExecution(runID, state.ExecutionGeneration, state.StickyGeneration)
		if err != nil {
			return cleared, err
		}
		// 没清掉说明 sticky 会话已被别处更替。
		if !ok {
			continue
		}
		cleared++
		if handledByQueue {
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
