package engine

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/server/biz/domain/dispatch"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// dequeueWorkflowTask 长轮询一个 Workflow Task：定向给 workerIdentity 的 sticky 投递与普通投递都能领到。轮询按调用方
// 与队列的期限进行；sticky schedule-to-start 期限的回落由到期事项触发（handleStickyFallbackDue）。
func (s *Server) dequeueWorkflowTask(ctx context.Context, workerIdentity string) (protocol.TaskLease, error) {
	lease, err := s.wfQueue.DequeueForWorker(ctx, workerIdentity)
	if err != nil && ctx.Err() != nil {
		return protocol.TaskLease{}, ctx.Err()
	}
	return lease, err
}

// stickyAssignment 是投递时的 sticky 路由解析（dispatch.StickyAssignmentLookup，快路径与兜底扫描的投递都经这里）：
// Run 的会话此刻 Routable 时把 open WFT 投给会话的 Worker，期限从 open WFT 的调度时间推导，投递晚了不推后它。
//
// 定向投递时顺带挂 sticky 回落的加速 timer（timerStickyFallback）：期限总在调度之后 sticky.ScheduleToStartTimeout，
// 比扫描窗口（dueScanLookahead）略远，按 armNear 的规则提交副本挂不上，所以这里直接挂；进程退出丢掉的 timer 由 leader
// 的到期扫描在期限进入窗口时挂上（DueStickyFallback）。
func (s *Server) stickyAssignment(runID string, now time.Time) (dispatch.StickyAssignment, bool) {
	session, state, err := s.mgr.GetStickySession(runID)
	if err != nil || !session.Routable(state.WorkflowTaskView(), now) {
		return dispatch.StickyAssignment{}, false
	}
	deadline, _ := session.Deadline(state.WorkflowTaskView())
	s.timers.Arm(stickyFallbackRef(runID, state.OpenWorkflowTaskEventID), deadline)
	return dispatch.StickyAssignment{
		WorkerIdentity:      session.WorkerIdentity,
		StickyGeneration:    session.Generation,
		ExecutionGeneration: state.ExecutionGeneration,
		Deadline:            deadline,
	}, true
}

func (s *Server) stopStickyFallback(runID string, scheduledEventID int64) {
	s.timers.Stop(stickyFallbackRef(runID, scheduledEventID))
}

func stickyFallbackRef(runID string, scheduledEventID int64) timerRef {
	return timerRef{Kind: timerStickyFallback, RunID: runID, ScheduledEventID: scheduledEventID}
}

// handleStickyFallbackDue 是 sticky schedule-to-start 期限的到期入口（对标 Temporal 的 sticky schedule-to-start timer
// task）：在 Run 的 execution state 行锁下按会话谓词判定并清除会话（execution.FallBackStickySession，已 started 的 WFT
// 不动，期限未到的不写，已失效的会话只清除）。
//
// 期限已过时 WFT 改投普通队列：队列自己在 routing deadline 把定向投递交给普通 poller 时（TaskQ，
// HandlesStickyRoutingDeadline）只清除会话；其它队列（内存队列）的定向投递不会自己回落，会话清除（期限已过或会话已失效）后按普通路由再投一份
// （会话已清除，DispatchWorkflow 解析为普通通道）。投递意图不改：没被领取时扫描器按它原来的补投时刻再投。sticky Worker
// 之后领到定向的那一份时，领取事务按 WFT 是否已 started 只让一方开始。
func (s *Server) handleStickyFallbackDue(ctx context.Context, runID string) {
	// 不加锁的预判：WFT 已被领取或完成、会话仍 Routable 时 timer 到期什么也不用做，这里只花一条普通 SELECT，不开加锁事务。
	session, state, err := s.mgr.GetStickySession(runID)
	if errors.Is(err, execution.ErrRunNotFound) {
		return
	}
	if err == nil && !execution.StickyFallbackPending(session, state.WorkflowTaskView(), s.clock.Now()) {
		return
	}
	var result execution.StickyFallback
	err = s.runInTx(ctx, "sticky_fallback", func(tx execution.ExecutionTx) error {
		var err error
		result, err = execution.FallBackStickySession(tx, runID, s.clock.Now())
		return err
	})
	if errors.Is(err, execution.ErrRunNotFound) {
		return
	}
	if err != nil {
		s.logger.Error("sticky schedule-to-start fallback failed; the due scanner fires it again",
			slog.String("run_id", runID), slog.Any("err", err))
		return
	}
	if !result.Cleared || s.wfQueue.HandlesStickyRoutingDeadline() {
		return
	}
	task := protocol.Task{Namespace: s.runNamespace(runID), RunID: runID, ScheduledEventID: result.ScheduledEventID}
	// 投递意图还在时沿用它的 TraceContext，回落改投的任务与原投递在同一条 trace 上。
	intent, err := s.mgr.GetRunTask(execution.RunTaskKey{RunID: runID, Kind: execution.RunTaskWorkflowTask, ScheduledEventID: result.ScheduledEventID})
	if err != nil {
		s.logger.Warn("read workflow task intent for sticky redispatch failed; redispatching without trace context",
			slog.String("run_id", runID), slog.Any("err", err))
	} else if intent != nil {
		task.TraceContext = cloneStringMap(intent.TraceContext)
	}
	if err := s.dispatchWorkflowTask(ctx, task); err != nil {
		// 会话已清除：投递意图在它原来的补投时刻投进普通通道。
		s.logger.Warn("redispatch workflow task after sticky schedule-to-start timeout failed; it is redelivered at its next redelivery time",
			slog.String("run_id", runID), slog.Int64("scheduled_event_id", result.ScheduledEventID), slog.Any("err", err))
	}
}
