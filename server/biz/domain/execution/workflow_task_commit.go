package execution

import (
	"fmt"
	"slices"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/sticky"
)

type ChildWorkflowTarget struct {
	RunID             string
	WorkflowType      string
	ConfigVersion     string
	ParentClosePolicy protocol.ParentClosePolicy
}

type WorkflowTaskCommit struct {
	// Run 是调用方在本事务里用 GetRunForUpdate 读到的 Run。Run 的改动与 History 同事务写入：提交成功时 current 版本
	// 提升为 ProgramVersion、UpgradeError 清空；CompleteWorkflow 与 CancelWorkflow 把 Run 置为对应终态。
	Run           *Run
	TreeID        string
	BranchID      string
	CloseEvent    history.Event
	CommandEvents []history.Event
	Commands      []history.Command
	ChildTargets  map[int]ChildWorkflowTarget
	TraceContext  map[string]string
	Now           time.Time
	// ProgramVersion 是本次 Workflow Task 采用的 Program 版本。
	ProgramVersion string
}

// CommitWorkflowTask writes a workflow decision and every resulting mutable
// state in one transaction. Queue delivery and timers start after commit.
//
// Facts that arrive while the task is started wait in the Run's buffer and are
// written after the command events, in the same transaction
// (buffered_events.go). In History written before the buffer existed they sit
// between WorkflowTaskStarted and WorkflowTaskCompleted instead:
// CloseEvent.WorkflowTaskCompleted.SeenThroughEventID is the last event the
// worker saw, and replay puts the later facts into the next decision batch
// (executor.SplitBatches). Either way they were not part of the decision. A
// non-terminal decision commits and leaves them to the next workflow task: the
// flushed activation facts set ActivationPending, and the caller's
// EnsureWorkflowTaskScheduled in the same transaction schedules it. A decision
// that closes the Workflow would drop the ones the Workflow has to handle
// (hasUnhandledActivationFacts; facts such as a retryable Activity attempt
// failure do not count and are written before the terminal event), so it is
// closed as failed with
// unhandled_events and the caller schedules a new task, like Temporal's
// UNHANDLED_COMMAND. The failure marks the Run closing
// (WorkflowExecutionState.WorkflowClosing): while the retried task is started,
// new Signals and Updates are rejected, so the retried close commits.
//
// A Run that already holds a terminal event accepts no further decision: the
// result reports nothing inserted and History stays unchanged.
//
// CompleteWorkflow and CancelWorkflow close the Run in this transaction.
// FailWorkflow has no command event; the caller appends WorkflowFailed in the
// same transaction with AppendWorkflowFailed. ContinueAsNew leaves the Run to
// CommitContinuedRun, which the caller runs in the same transaction.
func CommitWorkflowTask(tx ExecutionTx, commit WorkflowTaskCommit) (WorkflowTaskCompletionResult, error) {
	run := commit.Run
	if run == nil {
		return WorkflowTaskCompletionResult{}, fmt.Errorf("workflow task commit requires the run")
	}
	state, err := tx.GetWorkflowExecutionStateForUpdate(run.ID)
	if err != nil {
		return WorkflowTaskCompletionResult{}, err
	}
	if state.IsTerminal() {
		return WorkflowTaskCompletionResult{}, nil
	}
	scheduledEventID := commit.CloseEvent.FlatScheduledEventID()
	closesWorkflow := slices.ContainsFunc(commit.Commands, func(command history.Command) bool { return command.Type.ClosesWorkflow() })
	unhandled := false
	if closesWorkflow && state.WorkflowTaskOpen(scheduledEventID) {
		if unhandled, err = hasUnhandledActivationFacts(tx, state); err != nil {
			return WorkflowTaskCompletionResult{}, err
		}
	}
	if unhandled {
		_, inserted, err := tx.AppendWorkflowTaskClosed(run.ID, commit.TreeID, commit.BranchID, history.NewWorkflowTaskFailedEvent(history.WorkflowTaskFailedEvent{
			ScheduledEventID: scheduledEventID,
			Cause:            WorkflowTaskFailedCauseUnhandledEvents,
			Reason:           "history changed after the workflow task started",
			TraceContext:     cloneStringMap(commit.TraceContext),
		}))
		return WorkflowTaskCompletionResult{Superseded: inserted}, err
	}
	if err := checkActivityIDs(state, commit.Commands); err != nil {
		return WorkflowTaskCompletionResult{}, err
	}
	resolveCancelTargets(state, commit.Commands, commit.CommandEvents)
	result, err := tx.AppendWorkflowTaskCompleted(run.ID, commit.TreeID, commit.BranchID, commit.CloseEvent, commit.CommandEvents)
	if err != nil || !result.ClosedInserted {
		return result, err
	}
	runChanged := run.adoptProgramVersion(commit.ProgramVersion)
	if slices.ContainsFunc(commit.Commands, func(command history.Command) bool { return command.Type == history.CmdUpsertSearchAttributes }) {
		if err := tx.SyncRunSearchAttributes(run.ID); err != nil {
			return WorkflowTaskCompletionResult{}, err
		}
	}
	now := commit.Now
	actions, err := WorkflowTaskActions(commit.Commands, result)
	if err != nil {
		return WorkflowTaskCompletionResult{}, err
	}
	// 完成、取消与 continue-as-new 的关闭事件已经随命令事件写入，之后不能再追加 ActivityCancelled：同批请求取消的
	// Activity 由关闭 Run 时的清理收掉。FailWorkflow 的关闭事件由调用方随后追加，不在此列。
	closedByCommands := slices.ContainsFunc(commit.Commands, func(command history.Command) bool {
		return command.Type.ClosesWorkflow() && command.Type != history.CmdFailWorkflow
	})
	for _, action := range actions {
		i, command := action.Index, action.Command
		if command.Type == history.CmdFailWorkflow {
			continue
		}
		inserted := action.Event
		if !inserted.Inserted {
			continue
		}
		switch command.Type {
		case history.CmdCompleteWorkflow:
			err = run.MarkTerminal(history.StatusCompleted, command.Output)
			runChanged = true
		case history.CmdCancelWorkflow:
			err = run.MarkTerminal(history.StatusCancelled, nil)
			runChanged = true
		case history.CmdScheduleActivity:
			activity := &ActivityState{
				RunID:                    run.ID,
				ScheduledEventID:         inserted.EventID,
				ActivityID:               command.ActivityID,
				ActivityType:             command.ActivityType,
				TaskQueue:                command.TaskQueue,
				TargetWorkerIdentity:     command.TargetWorkerIdentity,
				Attempt:                  1,
				Stamp:                    1,
				StartedEventID:           EmptyEventID,
				Status:                   ActivityStatusEnums.Scheduled,
				ScheduledTime:            now,
				ScheduleToStartTimeoutMs: command.ScheduleToStartTimeout.Milliseconds(),
				StartToCloseTimeoutMs:    command.StartToCloseTimeout.Milliseconds(),
				ScheduleToCloseTimeoutMs: command.ScheduleToCloseTimeout.Milliseconds(),
				HeartbeatTimeoutMs:       command.HeartbeatTimeout.Milliseconds(),
				RetryPolicy:              activityRetryPolicy(command),
				Input:                    command.Input,
				TraceContext:             cloneStringMap(commit.TraceContext),
				CreatedAt:                now,
				UpdatedAt:                now,
			}
			if err = tx.UpsertActivityState(activity); err == nil {
				// 首个 attempt 的投递意图（attempt 1、stamp 1，立即行）。
				err = upsertActivityTaskIntent(tx, run.Namespace, activity, now)
			}
		case history.CmdScheduleTimer:
			err = tx.UpsertTimerState(&TimerState{
				RunID:            run.ID,
				ScheduledEventID: inserted.EventID,
				TimerID:          command.TimerID,
				Kind:             TimerKindEnums.UserTimer,
				Deadline:         DueTime(now.Add(command.Delay)),
				Status:           TimerStatusEnums.Scheduled,
				TraceContext:     cloneStringMap(commit.TraceContext),
				CreatedAt:        now,
				UpdatedAt:        now,
			})
		case history.CmdRequestCancelActivity:
			if closedByCommands {
				continue
			}
			var cancelled bool
			scheduledEventID := commit.CommandEvents[action.EventIndex].ActivityCancelRequested.ScheduledEventID
			cancelled, err = requestActivityCancellation(tx, commit, scheduledEventID, inserted.EventID)
			if cancelled {
				result.CancelledActivities = append(result.CancelledActivities, scheduledEventID)
			}
		case history.CmdCancelTimer:
			err = cancelTimer(tx, run.ID, commit.CommandEvents[action.EventIndex].TimerCancelled.ScheduledEventID, now)
		case history.CmdRequestCancelChildWorkflow:
			err = requestChildCancellation(tx, run, commit.CommandEvents[action.EventIndex].ChildWorkflowCancelRequested.ScheduledEventID, now)
		case history.CmdStartChildWorkflow:
			target, ok := commit.ChildTargets[i]
			if !ok {
				return WorkflowTaskCompletionResult{}, fmt.Errorf("child workflow target missing for %s", command.ChildID)
			}
			err = tx.UpsertChildWorkflowState(&ChildWorkflowState{
				RunID:                 run.ID,
				ScheduledEventID:      inserted.EventID,
				ChildID:               command.ChildID,
				ChildRunID:            target.RunID,
				WorkflowType:          target.WorkflowType,
				WorkflowConfigVersion: target.ConfigVersion,
				Status:                ChildWorkflowStatusEnums.Initiated,
				ParentClosePolicy:     target.ParentClosePolicy,
				Input:                 command.Input,
				CreatedAt:             now,
				UpdatedAt:             now,
			})
			if err == nil {
				err = enqueueChildIntent(tx, ChildStartIntentKey(run.ID, inserted.EventID), run, now)
			}
		case history.CmdSignalExternalWorkflow, history.CmdUpdateWithStartWorkflow:
			// 外部 Workflow 操作的投递意图（external_workflow.go）：提交后由快路径执行，没有做完时由扫描器执行。
			err = tx.UpsertRunTask(&RunTask{
				RunTaskKey: ExternalIntentKey(run.ID, externalRunTaskKind(command), inserted.EventID),
				Namespace:  run.Namespace, FireAt: now.Add(RunTaskFastPathGrace),
			})
		}
		if err != nil {
			return WorkflowTaskCompletionResult{}, err
		}
	}
	if runChanged {
		if err := tx.UpdateRun(run); err != nil {
			return WorkflowTaskCompletionResult{}, err
		}
	}
	if history.IsTerminalStatus(run.Status) {
		// 完成或取消 Workflow 的命令关闭了 Run：它仍未触发的 timer 与未结束的 Activity 随之关闭（含本批命令新建的）。
		if err := closePendingStates(tx, run.ID); err != nil {
			return WorkflowTaskCompletionResult{}, err
		}
		if err := enqueueRunClosed(tx, run, run.Status, true); err != nil {
			return WorkflowTaskCompletionResult{}, err
		}
	}
	return result, nil
}

// hasUnhandledActivationFacts 报告结束 Run 的决策是否会丢下 Worker 没有看到、需要 Workflow 处理的事实
// （isWorkflowActivationEvent）：缓冲区里有激活事实。只缓冲了不需要 Workflow 处理的事实（可重试 Activity 的 ActivityStarted 与
// attempt 失败或超时、ActivityReset、外部 API 的搜索属性）时不作废：Temporal 的重试 attempt 不产生事件，这类事实在
// Temporal 里不会让结束命令作废；它们在终态事件之前写入 History（存储在追加终态事件前 flush）。缓冲区非空时才读缓冲行。
func hasUnhandledActivationFacts(tx ExecutionTx, state *WorkflowExecutionState) (bool, error) {
	if state.BufferedEventCount == 0 {
		return false, nil
	}
	types, err := tx.ListBufferedEventTypes(state.RunID)
	if err != nil {
		return false, err
	}
	return slices.ContainsFunc(types, isWorkflowActivationEvent), nil
}

// checkActivityIDs 拒绝与仍未关闭的 Activity 重复的 ActivityID（对标 Temporal 的 SCHEDULE_ACTIVITY_DUPLICATE_ID）：
// Run 的 open waits 里的 Activity 与本批排在前面的调度命令都算未关闭，已请求取消、尚未确认的也算。前一个
// Activity 关闭（完成、失败、超时或取消确认）之后同一 ID 可以再用。Worker 决策之后落库的事实只会关闭
// Activity（调度只来自命令），Worker 看到的已关闭 Activity 在 open waits 里也已关闭，所以 Worker 按自己看到的历史
// 复用 ID 时判定与它一致。
func checkActivityIDs(state *WorkflowExecutionState, commands []history.Command) error {
	open := make(map[string]bool)
	for _, wait := range state.OpenWaits {
		if wait.Type == WaitingActivity {
			open[wait.ActivityID] = true
		}
	}
	for _, command := range commands {
		if command.Type != history.CmdScheduleActivity {
			continue
		}
		if open[command.ActivityID] {
			return fmt.Errorf("%w: activity %q (type %s): an activity with this ActivityID is still open in this run",
				ErrScheduleActivityDuplicateID, command.ActivityID, command.ActivityType)
		}
		open[command.ActivityID] = true
	}
	return nil
}

// CommitWorkflowTaskStickySession 在 WFT 完成事务里写 Run 的 sticky 会话（对标 Temporal RespondWorkflowTaskCompleted：带
// StickyAttributes 时 SetStickyTaskQueue，不带时 ClearStickyTaskQueue）。workerIdentity 非空表示完成它的是增量 Worker：
// 会话绑定给它，绑定所依据的是 closedEventID 这个 WorkflowTaskCompleted 与事务内的执行代数；为空时（全量路径）清除已有的
// 绑定。会话与 execution state 同一行，完成事务已持有这把行锁，不另加锁。返回写入后的会话。终态命令的完成不调用它：
// Run 结束后会话不再 Bound。
func CommitWorkflowTaskStickySession(tx ExecutionTx, runID string, closedEventID int64, workerIdentity, workerBuildID string) (sticky.Session, error) {
	session, err := tx.GetStickySessionForUpdate(runID)
	if err != nil {
		return sticky.Session{}, err
	}
	if workerIdentity == "" {
		if session.WorkerIdentity == "" {
			return session, nil
		}
		session = session.Cleared()
	} else {
		state, err := tx.GetWorkflowExecutionStateForUpdate(runID)
		if err != nil {
			return sticky.Session{}, err
		}
		session = session.Assign(state.ExecutionGeneration, closedEventID, workerIdentity, workerBuildID)
	}
	return session, tx.UpdateStickySession(session)
}

// StickyFallback 是 FallBackStickySession 的结果。Cleared 表示清除了会话；FallbackDue 表示清除的原因是 open WFT
// （调度事件 ScheduledEventID）过了 sticky schedule-to-start 期限、要改投普通队列，为 false 时清除的是已经失效（不再
// Bound）的会话。
type StickyFallback struct {
	Cleared          bool
	FallbackDue      bool
	ScheduledEventID int64
}

// StickyFallbackPending 判定 sticky 回落事务是否有事可做（不加锁的预判与行锁下的判定共用）：会话有 Worker，Run 在运行，
// 有 open 且尚未 started 的 WFT，且会话此刻不再 Routable。
func StickyFallbackPending(session sticky.Session, view sticky.WorkflowTaskView, now time.Time) bool {
	return session.WorkerIdentity != "" && view.Running && view.OpenScheduledAt != nil &&
		view.StartedScheduledEventID != view.OpenScheduledEventID && !session.Routable(view, now)
}

// FallBackStickySession 是 sticky schedule-to-start 到期（DueStickyFallback）的事务（对标 Temporal 的 sticky
// schedule-to-start timer task：到期时清 sticky、改在普通队列调度）。在 Run 的 execution state 行锁下按会话谓词判定：
//
//   - 会话没有 Worker、Run 不在运行、没有 open 且尚未 started 的 WFT（已被领取的留给领取它的 Worker 完成，已关闭的不用
//     回落）：不写；
//   - 会话此刻仍 Routable（期限还没到，例如副本间的时钟偏差让 timer 早到）：不写，扫描器下一轮再挂上；
//   - 其余清除会话（sticky.Session.Cleared）：期限已过（FallbackDue）的由调用方在提交后改投普通队列；已失效的（WFT 超时
//     或失败、reset 之后不再 Bound）只清除，它因此离开到期索引。
//
// 领取 WFT 的事务（BeginWorkflowActivation）与 WFT 完成事务（CommitWorkflowTaskStickySession）都取同一把行锁：判定到
// 清除之间会话与 WFT 状态不变，回落与迟到的领取只有先拿到行锁的一方生效。
func FallBackStickySession(tx ExecutionTx, runID string, now time.Time) (StickyFallback, error) {
	session, err := tx.GetStickySessionForUpdate(runID)
	if err != nil || session.WorkerIdentity == "" {
		return StickyFallback{}, err
	}
	state, err := tx.GetWorkflowExecutionStateForUpdate(runID)
	if err != nil {
		return StickyFallback{}, err
	}
	view := state.WorkflowTaskView()
	if !StickyFallbackPending(session, view, now) {
		return StickyFallback{}, nil
	}
	result := StickyFallback{Cleared: true, FallbackDue: session.FallbackDue(view, now), ScheduledEventID: view.OpenScheduledEventID}
	return result, tx.UpdateStickySession(session.Cleared())
}
