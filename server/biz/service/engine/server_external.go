package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/definition"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// ============================================
// 外部 Workflow 操作的动作（种类与键见 execution/external_workflow.go）
// ============================================
// 动作在调用方 Run 的投递意图上执行：WFT 完成提交后由快路径在独立 goroutine 里执行（不占调用方的 keyed lock，避免
// 两个互相发 Signal 的 Workflow 交叉持锁），没有做完时由扫描器执行。目标侧复用客户端入口：SignalWorkflow（RequestID 由调用方
// Run 与调度事件 ID 确定）与 UpdateWithStart（UpdateID 记在 Initiated 里，按 Accepted 阶段返回；接受它的事务同时按同一个
// RequestID 记下接受它的 Run，见 execution.RecordExternalUpdateRun），两者都按幂等键去重。
//
// Signal 投递之前、Update 被接受之后把目标 Run 绑定到调用方 execution state 的这项等待上（execution.BindExternalTarget），
// 之后的重试只认这个 Run。
// Signal 投递后、Update 拿到结果后在调用方 Run 的事务里写回结果事件（execution.RecordExternalResult，按 OpenWaits 与
// 去重键判重）并调度 WFT，然后删行。Update-With-Start 的请求失败只在这次操作没有被任何 Run 接受时写回
// （execution.RecordExternalUpdateFailure），已被接受时改在接受它的 Run 上取结果。Update 尚未完成时本进程起一个等待
// goroutine（每个行至多一个），经 runWatch 等目标 Run 变化，完成即写回；行推后 externalUpdateRecheck，扫描器到期在绑定的 Run 上再查一次（Server 重启、换 leader 之后由它恢复
// 等待）。
//
// 调用方 Run 已结束（含 continue-as-new、终止）或行已经没有事可做时直接删行：未投递的 Signal 不再投递，目标上的
// Update 不受影响，结果不再写回。
// ============================================

// externalUpdateRecheck 是 Update 尚未完成时行推后的间隔：等待 goroutine 在本进程里随时写回，这个间隔只决定 Server 重启
// 或等待 goroutine 所在进程退出之后多久恢复等待。
const externalUpdateRecheck = time.Minute

// externalSignalRebindAttempts 是按 Workflow ID 寻址的 Signal 在绑定的 Run 投递前结束时，一次动作里重新解析、重新绑定的
// 轮数上限。
const externalSignalRebindAttempts = 3

// externalSignalClosingWait 是 Signal 的目标正在关闭（ErrWorkflowClosing）时重新解析之前的等待。
const externalSignalClosingWait = 200 * time.Millisecond

// externalStartConflictAttempts 是 Update-With-Start 遇到并发启动冲突时的尝试次数。
const externalStartConflictAttempts = 3

// deliverExternalTask 是快路径：在独立 goroutine 里执行动作，成功后删行；出错与等待都留给扫描器。
func (s *Server) deliverExternalTask(task *execution.RunTask) {
	go func() {
		ctx := context.Background()
		done, err := s.runExternalTask(ctx, task)
		if err != nil {
			s.logger.Warn("external workflow operation failed; the due scanner retries it",
				slog.String("kind", string(task.Kind)), slog.String("run_id", task.RunID),
				slog.Int64("scheduled_event_id", task.ScheduledEventID), slog.Any("err", err))
			return
		}
		if done {
			s.completeExternalTask(task.RunTaskKey)
		}
	}()
}

// scanExternalRunTask 处理一行到期的外部 Workflow 操作（扫描时的快照）：完成删行，等待推后 externalUpdateRecheck，出错按
// RunTaskRedeliveryWait 退避（deliveries 记失败次数）。
func (s *Server) scanExternalRunTask(ctx context.Context, task *execution.RunTask, now time.Time) (done bool, err error) {
	done, err = s.runExternalTask(ctx, task)
	switch {
	case err != nil:
		next := now.Add(execution.RunTaskRedeliveryWait(task.Deliveries + 1))
		s.logger.Warn("external workflow operation failed; deferred",
			slog.String("kind", string(task.Kind)), slog.String("run_id", task.RunID), slog.Int64("scheduled_event_id", task.ScheduledEventID),
			slog.Int("failures", task.Deliveries+1), slog.Time("next", next), slog.Any("err", err))
		if _, recordErr := s.mgr.RecordRunTaskDelivery(task, next, now); recordErr != nil {
			err = errors.Join(err, recordErr)
		}
		return false, err
	case done:
		_, err = s.mgr.CompleteRunTask(task.RunTaskKey)
		return err == nil, err
	default:
		return false, s.mgr.DeferRunTask(task.RunTaskKey, now.Add(externalUpdateRecheck), "waiting for the external update to complete")
	}
}

func (s *Server) completeExternalTask(key execution.RunTaskKey) {
	if _, err := s.mgr.CompleteRunTask(key); err != nil {
		s.logger.Warn("complete external workflow task intent failed; the due scanner deletes it",
			slog.String("run_id", key.RunID), slog.Int64("scheduled_event_id", key.ScheduledEventID), slog.Any("err", err))
	}
}

// runExternalTask 按种类做动作。done 为 false 且 err 为 nil 表示 Update 还在等待。
func (s *Server) runExternalTask(ctx context.Context, task *execution.RunTask) (done bool, err error) {
	initiated, targetRunID, pending, err := s.pendingExternalOperation(task)
	if err != nil || !pending {
		return err == nil, err
	}
	if task.Kind == execution.RunTaskExternalSignal {
		return true, s.signalExternal(ctx, task, initiated, targetRunID)
	}
	return s.updateExternal(ctx, task, initiated, targetRunID)
}

// pendingExternalOperation 读调用方 Run 的 state 与 Initiated 事件，返回操作绑定的目标 Run（没有绑定时为空）；调用方已
// 不存在或已结束、操作已有结果时 pending 为 false。
func (s *Server) pendingExternalOperation(task *execution.RunTask) (initiated history.Event, targetRunID string, pending bool, err error) {
	state, err := s.mgr.GetWorkflowExecutionState(task.RunID)
	if errors.Is(err, execution.ErrRunNotFound) {
		return history.Event{}, "", false, nil
	}
	if err != nil || !execution.ExternalOperationPending(state, task.ScheduledEventID) {
		return history.Event{}, "", false, err
	}
	events, err := s.mgr.GetEventsRange(task.RunID, task.ScheduledEventID-1, task.ScheduledEventID)
	if err != nil {
		return history.Event{}, "", false, err
	}
	for _, event := range events {
		if event.ID == task.ScheduledEventID && (event.SignalExternalWorkflowInitiated != nil || event.ExternalWorkflowUpdateInitiated != nil) {
			return event, execution.ExternalTargetRunID(state, task.ScheduledEventID), true, nil
		}
	}
	return history.Event{}, "", false, nil
}

// signalExternal 向目标写 Signal 并写回结果。目标不存在、已结束或拒绝请求时写回 SignalExternalWorkflowFailed；其余错误
// （存储故障、目标正在关闭）返回给调用方重试。投递之前把解析到的 Run 绑定到这次操作上（按读到的旧绑定比较后写），Signal
// 只投给绑定的 Run；每一轮先解析目标，再查绑定的 Run 是否已记下这个 Signal，已记下即已投递。另一个执行者先绑定时改认它的
// 绑定。绑定的 Run 在预检之后、投递之前结束时下一轮重新解析：按 Workflow ID 寻址的改绑 current Run 再投递，指定了 Run ID
// 的写回 ExternalWorkflowClosed。失败只在绑定仍是本执行者读到的那个时写回（recordExternalSignalFailure），绑定已变时改认
// 新绑定、先在它上面去重。至多 externalSignalRebindAttempts 轮，之后留给扫描器重试。
func (s *Server) signalExternal(ctx context.Context, task *execution.RunTask, initiated history.Event, bound string) error {
	ev := initiated.SignalExternalWorkflowInitiated
	requestID := execution.ExternalRequestID(task.RunID, initiated.ID)
	result := history.ExternalWorkflowSignaledEvent{ExternalID: ev.ExternalID, ScheduledEventID: initiated.ID, WorkflowID: ev.WorkflowID}
	for attempt := 1; attempt <= externalSignalRebindAttempts; attempt++ {
		// 先解析、后查绑定的 Run：解析到别的 Run 或终态说明绑定的 Run 已结束，不会再记下 Signal，此后的去重结果是确定的。
		targetRunID, err := s.externalSignalTarget(task.Namespace, ev.WorkflowID, ev.RunID)
		if bound != "" {
			events, dedupeErr := s.mgr.GetEventsByDedupeKeys(bound, []string{execution.ExternalSignalDedupeKey(requestID)})
			if dedupeErr != nil && !errors.Is(dedupeErr, execution.ErrRunNotFound) {
				return dedupeErr
			}
			if len(events) > 0 {
				result.RunID = bound
				return s.recordExternalResult(ctx, task, history.NewExternalWorkflowSignaledEvent(result))
			}
		}
		if err == nil {
			if targetRunID != bound {
				current, pending, bindErr := s.bindExternalTarget(ctx, task, bound, targetRunID)
				if bindErr != nil || !pending {
					return bindErr
				}
				if current != targetRunID {
					// 另一个执行者先绑定了 current：改认它，下一轮先在它上面去重，不向别的 Run 投递。
					bound = current
					continue
				}
				bound = targetRunID
			}
			if _, err = s.SignalWorkflow(ctx, task.Namespace, ev.WorkflowID, targetRunID, ev.SignalName, requestID, ev.Input); err == nil {
				result.RunID = targetRunID
				return s.recordExternalResult(ctx, task, history.NewExternalWorkflowSignaledEvent(result))
			}
			// 目标 Run 在预检之后结束：下一轮重新解析（指定 Run ID 时得到 ExternalWorkflowClosed），并先在它上面去重——
			// 另一个执行者可能在它结束之前投递过。
			if status, statusErr := s.GetRunStatus(targetRunID); statusErr == nil && history.IsTerminalStatus(status) {
				continue
			}
			// 目标正在关闭（重做的 WFT 带着结束 Run 的命令）：稍等后重新解析，按 Workflow ID 寻址时通常落到它
			// continue-as-new 出的 Run 上，不交给扫描器的补投退避。
			if errors.Is(err, execution.ErrWorkflowClosing) && attempt < externalSignalRebindAttempts {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(externalSignalClosingWait):
				}
				continue
			}
		}
		failure, permanent := externalFailure(err)
		if !permanent {
			return err
		}
		rebound, err := s.recordExternalSignalFailure(ctx, task, history.NewSignalExternalWorkflowFailedEvent(history.SignalExternalWorkflowFailedEvent{
			ExternalID: ev.ExternalID, ScheduledEventID: initiated.ID, WorkflowID: ev.WorkflowID, RunID: ev.RunID, Failure: failure,
		}), bound)
		if err != nil || rebound == bound {
			return err
		}
		bound = rebound
	}
	return fmt.Errorf("external signal to workflow %s: the target run kept changing within %d attempts; the due scanner retries it",
		ev.WorkflowID, externalSignalRebindAttempts)
}

// recordExternalSignalFailure 在调用方 Run 的事务里写回 Signal 的失败，条件是这次操作的绑定仍是 bound
// （execution.RecordExternalResultIfBound）；绑定已被另一个执行者改掉时不写，返回新的绑定。
func (s *Server) recordExternalSignalFailure(ctx context.Context, task *execution.RunTask, event history.Event, bound string) (string, error) {
	rebound := bound
	err := s.runInTx(ctx, "record_external_workflow_result", func(tx execution.ExecutionTx) error {
		rebound = bound
		run, err := tx.GetRunForUpdate(task.RunID)
		if errors.Is(err, execution.ErrRunNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		treeID, branchID, err := runBranchInfoFromRun(run)
		if err != nil {
			return err
		}
		current, inserted, err := execution.RecordExternalResultIfBound(tx, run, treeID, branchID, event, bound)
		rebound = current
		if err != nil || !inserted {
			return err
		}
		return s.ensureWorkflowTask(ctx, tx, run.ID, run)
	})
	return rebound, err
}

// bindExternalTarget 在调用方 Run 的事务里把这次操作的绑定从 expected 换成 targetRunID（execution.BindExternalTarget），
// 返回换完之后的绑定；另一个执行者先绑定时返回它的绑定。调用方已结束或操作已有结果时 pending 为 false，动作不再做。
func (s *Server) bindExternalTarget(ctx context.Context, task *execution.RunTask, expected, targetRunID string) (bound string, pending bool, err error) {
	err = s.runInTx(ctx, "bind_external_workflow_target", func(tx execution.ExecutionTx) error {
		var err error
		bound, pending, err = execution.BindExternalTarget(tx, task.RunID, task.ScheduledEventID, expected, targetRunID)
		return err
	})
	return bound, pending, err
}

// errExternalTargetClosed 表示 Signal 的目标 Run 已结束。
var errExternalTargetClosed = errors.New("external workflow is closed")

// externalSignalTarget 是事务外的预检：解析目标 Run，已结束时返回 errExternalTargetClosed。写入的事务（SignalWorkflow）在
// 目标的锁下重新判定。
//
// 按 Workflow ID 寻址时 current 指针与 Run 分两次读：读到的 Run 已结束可能只是两次读之间目标 continue-as-new 或被 Reset，
// 此时重新解析；同一个已结束的 Run 连续两次解析都是 current 才判定已结束。至多 externalSignalRebindAttempts 次解析，
// current 一直在换时返回可重试的错误，留给扫描器。
func (s *Server) externalSignalTarget(namespace, workflowID, runID string) (string, error) {
	target, err := s.resolveRun(namespace, workflowID, runID)
	for attempt := 1; err == nil && runID == "" && history.IsTerminalStatus(target.Status); attempt++ {
		if attempt == externalSignalRebindAttempts {
			return "", fmt.Errorf("external signal to workflow %s: the current run kept changing within %d resolutions",
				workflowID, externalSignalRebindAttempts)
		}
		var again *execution.Run
		again, err = s.resolveRun(namespace, workflowID, runID)
		if err == nil && again.ID == target.ID {
			break
		}
		target = again
	}
	if err != nil {
		return "", err
	}
	if history.IsTerminalStatus(target.Status) {
		return "", fmt.Errorf("workflow %s run %s is %s: %w", workflowID, target.ID, target.Status, errExternalTargetClosed)
	}
	return target.ID, nil
}

// updateExternal 对目标执行 Update-With-Start（只等到 Accepted）：已有结果时写回并完成，否则把接受它的 Run 绑定到这次操作上，
// 起等待 goroutine 并报告等待。已绑定 Run 时只在那个 Run 上查结果与等待（resumeExternalUpdate）。
func (s *Server) updateExternal(ctx context.Context, task *execution.RunTask, initiated history.Event, targetRunID string) (bool, error) {
	if targetRunID != "" {
		return s.resumeExternalUpdate(ctx, task, initiated, targetRunID)
	}
	ev := initiated.ExternalWorkflowUpdateInitiated
	requestID := execution.ExternalRequestID(task.RunID, initiated.ID)
	// 已有 Run 接受过这次操作（另一个执行者接受之后没有绑定成：进程退出、绑定事务出错、快照过期）：绑定它并在它上面取结果。
	if recorded, found, err := s.mgr.GetExternalUpdateRunID(requestID); err != nil || found {
		if err != nil {
			return false, err
		}
		return s.bindAndResumeExternalUpdate(ctx, task, initiated, recorded)
	}
	header, err := s.runHeader(task.RunID)
	if err != nil {
		return false, err
	}
	// 目标没有运行中的 Run 时由这次操作启动，新 Run 继承调用方的 header。
	ctx = execution.WithHeader(ctx, header)
	var runID string
	var result protocol.WorkflowUpdateResult
	// 另一个副本同时为同一个 Workflow ID 启动 Run 时 current 指针的 CAS 失败（ErrCurrentRunConflict）：重新解析即可复用
	// 它启动的 Run，立即重试几次，不等扫描器的退避。
	for attempt := 1; ; attempt++ {
		runID, result, err = s.updateWithStart(ctx, task.Namespace, ev.WorkflowType, ev.WorkflowID, ev.Input,
			ev.UpdateName, ev.UpdateID, ev.Args, protocol.UpdateWaitStageEnums.Accepted, requestID)
		if !errors.Is(err, execution.ErrCurrentRunConflict) || attempt == externalStartConflictAttempts {
			break
		}
	}
	// 另一个 Run 在点读之后接受了这次操作：接受它的事务已回滚，改在记录的 Run 上取结果。
	if recorded, ok := errors.AsType[*execution.ExternalUpdateRecordedError](err); ok {
		return s.bindAndResumeExternalUpdate(ctx, task, initiated, recorded.RunID)
	}
	if err != nil {
		failure, permanent := externalFailure(err)
		if !permanent {
			return false, err
		}
		accepted, err := s.recordExternalUpdateFailure(ctx, task, initiated, requestID, failure)
		if err != nil || accepted == "" {
			return err == nil, err
		}
		// 另一个执行者的 Update-With-Start 先被接受：失败不写，改在接受它的 Run 上取结果。
		return s.bindAndResumeExternalUpdate(ctx, task, initiated, accepted)
	}
	if result.Stage == protocol.UpdateReachedStageEnums.Completed && result.Outcome != nil {
		return true, s.recordExternalUpdate(ctx, task, initiated, runID, result.Outcome)
	}
	bound, pending, err := s.bindExternalTarget(ctx, task, "", runID)
	if err != nil || !pending {
		return !pending && err == nil, err
	}
	if bound != runID {
		// 另一个执行者已把这次 Update 绑定到接受它的 Run：只在那个 Run 上取结果，不改绑。
		return s.resumeExternalUpdate(ctx, task, initiated, bound)
	}
	s.awaitExternalUpdate(task, initiated, runID, result)
	return false, nil
}

// bindAndResumeExternalUpdate 把这次 Update 绑定到记录里接受它的 Run（另一个执行者已绑定时沿用它的绑定），在绑定的 Run
// 上取结果。
func (s *Server) bindAndResumeExternalUpdate(ctx context.Context, task *execution.RunTask, initiated history.Event, runID string) (bool, error) {
	bound, pending, err := s.bindExternalTarget(ctx, task, "", runID)
	if err != nil || !pending {
		return !pending && err == nil, err
	}
	return s.resumeExternalUpdate(ctx, task, initiated, bound)
}

// resumeExternalUpdate 在绑定的 Run 上取 Update 的结果：已完成（含 Run 结束时的 AcceptedUpdateCompletedWorkflow）时
// 写回并完成，否则起等待 goroutine。
func (s *Server) resumeExternalUpdate(ctx context.Context, task *execution.RunTask, initiated history.Event, targetRunID string) (bool, error) {
	updateID := initiated.ExternalWorkflowUpdateInitiated.UpdateID
	result := protocol.WorkflowUpdateResult{UpdateID: updateID, RunID: targetRunID, Stage: protocol.UpdateReachedStageEnums.Accepted}
	if record, ok := s.lookupUpdate(task.Namespace, "", targetRunID, updateID).on(targetRunID); ok {
		result = execution.RecordedUpdateResult(targetRunID, updateID, record)
	}
	if result.Stage == protocol.UpdateReachedStageEnums.Completed && result.Outcome != nil {
		bound, pending, err := s.followExternalUpdateReset(ctx, task, updateID, targetRunID, result.Outcome)
		if err != nil || !pending {
			return !pending && err == nil, err
		}
		if bound != targetRunID {
			return s.resumeExternalUpdate(ctx, task, initiated, bound)
		}
		return true, s.recordExternalUpdate(ctx, task, initiated, targetRunID, result.Outcome)
	}
	s.awaitExternalUpdate(task, initiated, targetRunID, result)
	return false, nil
}

// followExternalUpdateReset 处理绑定的 Run 被 Reset 结束的情况：outcome 是 Run 结束带来的 AcceptedUpdateCompletedWorkflow、
// Reset 出的新 Run 带着同一次接受（resetUpdateRun）时，把绑定从 targetRunID 改到新 Run（按旧值比较后写，另一个执行者先改绑
// 时沿用它的绑定），返回新的绑定。新 Run 又被 Reset 时由调用方在新的绑定上再跟随一次。其余情况返回 targetRunID，结果照常
// 写回。调用方已结束或操作已有结果时 pending 为 false。
func (s *Server) followExternalUpdateReset(ctx context.Context, task *execution.RunTask, updateID, targetRunID string, outcome *protocol.UpdateOutcome) (bound string, pending bool, err error) {
	if outcome.Failure == nil || outcome.Failure.Type != protocol.UpdateFailureTypeWorkflowClosed {
		return targetRunID, true, nil
	}
	next, err := s.resetUpdateRun(targetRunID, updateID)
	if err != nil {
		return "", false, err
	}
	if next == "" {
		return targetRunID, true, nil
	}
	return s.bindExternalTarget(ctx, task, targetRunID, next)
}

// resetUpdateRun 返回 runID 被 Reset 终止之后带着同一次 Update 接受的新 Run，一次只走一步；没有时返回空串。
//
// 新 Run 只取 Reset 终止 runID 时记在 WorkflowTerminated 上的 resetRunId（v1.2.4 起写入），不按终止原因、current Run 或
// base 的 Run.ResetRunID 推断：不是被 Reset 终止的 Run（完成、失败、用户终止，之后才被 Reset 的已结束 Run）的 Update 已随
// Run 结束，调用方得到 AcceptedUpdateCompletedWorkflow。新 Run 的 WorkflowUpdateAccepted 必须与 runID 上的那条带同一个
// 非空 RequestID（外部操作的 request ID，Reset 原样复制这条事件）：只有这样它才是同一次接受的副本，而不是之后另一个请求
// 复用同一个 UpdateID 的接受。v1.2.4 之前写下的接受事件没有 RequestID，不跟随。只读预检，改绑按旧值比较后写。
func (s *Server) resetUpdateRun(runID, updateID string) (string, error) {
	events, err := s.mgr.GetEventsByDedupeKeys(runID, execution.UpdateDedupeKeys(updateID))
	if err != nil {
		return "", err
	}
	record, found := execution.UpdateRecordFromEvents(updateID, events)
	next := terminatedResetRunID(events)
	if !found || record.RequestID == "" || next == "" || next == runID {
		return "", nil
	}
	carried, err := s.mgr.GetEventsByDedupeKeys(next, execution.UpdateDedupeKeys(updateID))
	if err != nil {
		return "", err
	}
	if copied, ok := execution.UpdateRecordFromEvents(updateID, carried); !ok || copied.AcceptedEventID == 0 || copied.RequestID != record.RequestID {
		return "", nil
	}
	return next, nil
}

// terminatedResetRunID 返回 events 里 Reset 终止 Run 时写的 WorkflowTerminated 记下的新 Run；不是这样的终止时为空串。
func terminatedResetRunID(events []history.Event) string {
	for _, event := range events {
		if event.WorkflowTerminated != nil {
			return event.WorkflowTerminated.ResetRunID
		}
	}
	return ""
}

// awaitExternalUpdate 在本进程起一个等待 goroutine（同一行至多一个）：经 awaitUpdateResult 等目标 Run 上的 Update 完成，
// 每轮软超时之后确认调用方仍在等待；完成时写回并删行。StopLongPolls 时退出，扫描器在下一次到期时恢复等待。
func (s *Server) awaitExternalUpdate(task *execution.RunTask, initiated history.Event, targetRunID string, accepted protocol.WorkflowUpdateResult) {
	key := task.RunTaskKey
	if _, running := s.externalWaiters.LoadOrStore(key, struct{}{}); running {
		return
	}
	go func() {
		defer s.externalWaiters.Delete(key)
		ctx := s.longPolls
		ev := initiated.ExternalWorkflowUpdateInitiated
		result := accepted
		for ctx.Err() == nil {
			result = s.awaitUpdateResult(ctx, task.Namespace, targetRunID, ev.UpdateID, result)
			if result.Stage == protocol.UpdateReachedStageEnums.Completed && result.Outcome != nil {
				bound, pending, err := s.followExternalUpdateReset(context.Background(), task, ev.UpdateID, targetRunID, result.Outcome)
				if err != nil {
					s.logger.Warn("follow the reset of the external update target failed; the due scanner retries it",
						slog.String("run_id", key.RunID), slog.Int64("scheduled_event_id", key.ScheduledEventID), slog.Any("err", err))
					return
				}
				if !pending {
					s.completeExternalTask(key)
					return
				}
				if bound != targetRunID {
					// Reset 把同一次接受带进了新 Run：改在新 Run 上等结果。
					targetRunID = bound
					result = protocol.WorkflowUpdateResult{UpdateID: ev.UpdateID, RunID: bound, Stage: protocol.UpdateReachedStageEnums.Accepted}
					continue
				}
				if err := s.recordExternalUpdate(context.Background(), task, initiated, targetRunID, result.Outcome); err != nil {
					s.logger.Warn("record external update result failed; the due scanner retries it",
						slog.String("run_id", key.RunID), slog.Int64("scheduled_event_id", key.ScheduledEventID), slog.Any("err", err))
					return
				}
				s.completeExternalTask(key)
				return
			}
			if _, _, pending, err := s.pendingExternalOperation(task); err == nil && !pending {
				s.completeExternalTask(key)
				return
			}
			// awaitUpdateResult 读目标出错时立即返回：隔一秒再试，不空转。
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}()
}

// recordExternalUpdateFailure 在调用方 Run 的事务里写回 Update-With-Start 的请求失败，条件是这次操作没有被任何 Run 接受
// （execution.RecordExternalUpdateFailure）；已被接受时不写，返回接受它的 Run。
func (s *Server) recordExternalUpdateFailure(ctx context.Context, task *execution.RunTask, initiated history.Event, requestID string, failure *protocol.Failure) (acceptedBy string, err error) {
	ev := initiated.ExternalWorkflowUpdateInitiated
	event := history.NewExternalWorkflowUpdateCompletedEvent(history.ExternalWorkflowUpdateCompletedEvent{
		ExternalID: ev.ExternalID, ScheduledEventID: initiated.ID, WorkflowID: ev.WorkflowID, Outcome: &protocol.UpdateOutcome{Failure: failure},
	})
	err = s.runInTx(ctx, "record_external_workflow_result", func(tx execution.ExecutionTx) error {
		acceptedBy = ""
		run, err := tx.GetRunForUpdate(task.RunID)
		if errors.Is(err, execution.ErrRunNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		treeID, branchID, err := runBranchInfoFromRun(run)
		if err != nil {
			return err
		}
		var inserted bool
		acceptedBy, inserted, err = execution.RecordExternalUpdateFailure(tx, run, treeID, branchID, event, requestID)
		if err != nil || !inserted {
			return err
		}
		return s.ensureWorkflowTask(ctx, tx, run.ID, run)
	})
	return acceptedBy, err
}

func (s *Server) recordExternalUpdate(ctx context.Context, task *execution.RunTask, initiated history.Event, targetRunID string, outcome *protocol.UpdateOutcome) error {
	ev := initiated.ExternalWorkflowUpdateInitiated
	return s.recordExternalResult(ctx, task, history.NewExternalWorkflowUpdateCompletedEvent(history.ExternalWorkflowUpdateCompletedEvent{
		ExternalID: ev.ExternalID, ScheduledEventID: initiated.ID, WorkflowID: ev.WorkflowID, RunID: targetRunID, Outcome: outcome,
	}))
}

// recordExternalResult 在调用方 Run 的事务里写回结果事件并调度 WFT（不取 keyed lock，与子 Run 关闭传播相同）。
func (s *Server) recordExternalResult(ctx context.Context, task *execution.RunTask, event history.Event) error {
	return s.runInTx(ctx, "record_external_workflow_result", func(tx execution.ExecutionTx) error {
		run, err := tx.GetRunForUpdate(task.RunID)
		if errors.Is(err, execution.ErrRunNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		treeID, branchID, err := runBranchInfoFromRun(run)
		if err != nil {
			return err
		}
		inserted, err := execution.RecordExternalResult(tx, run, treeID, branchID, event)
		if err != nil || !inserted {
			return err
		}
		return s.ensureWorkflowTask(ctx, tx, run.ID, run)
	})
}

// externalFailure 把目标侧的错误归类：请求本身不成立（目标不存在、已结束、类型不符、类型没有登记、输入不合法、Update 被
// 拒绝）是永久失败，写回给调用方；其余（存储故障、目标正在关闭、资源耗尽）返回 permanent=false，由调用方重试。
func externalFailure(err error) (*protocol.Failure, bool) {
	failure := &protocol.Failure{Message: err.Error(), NonRetryable: true}
	switch {
	case errors.Is(err, execution.ErrRunNotFound), errors.Is(err, execution.ErrNoCurrentRun):
		failure.Type = protocol.ExternalFailureTypeNotFound
	case errors.Is(err, errExternalTargetClosed):
		failure.Type = protocol.ExternalFailureTypeClosed
	case errors.Is(err, protocol.ErrResourceExhausted):
		return nil, false
	case errors.Is(err, protocol.ErrInvalidRequest), errors.Is(err, protocol.ErrUpdateRejected),
		errors.Is(err, definition.ErrWorkflowConfigNotFound), errors.Is(err, protocol.ErrPayloadTooLarge):
		failure.Type = protocol.ExternalFailureTypeRejected
	default:
		return nil, false
	}
	return failure, true
}
