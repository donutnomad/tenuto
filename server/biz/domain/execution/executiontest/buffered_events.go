package executiontest

import (
	"errors"
	"testing"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// BufferedEventsContract 断言 Run 缓冲区（execution 的 buffered events）的存储语义：准入打开时 WFT started 期间的事实进
// 缓冲区、不出现在 History；WFT 关闭的同一次追加按到达顺序 flush；去重跨 History 与缓冲区；事务回滚丢弃缓冲写入；
// 终态之前必须先关闭 started 的 WFT。准入关闭时（版本 N 的生产行为）事实照常直接写入 History。
// 它改进程级的准入开关，调用它的测试不能并行。
func BufferedEventsContract(t *testing.T, newManager func(t *testing.T) execution.ExecutionManager) {
	signal := func(requestID string) history.Event {
		event := history.NewWorkflowSignaledEvent("tick", map[string]any{"n": requestID})
		event.WorkflowSignaled.RequestID = requestID
		return event
	}
	// startedRun 建一个 WFT 已 started 的 Run：WorkflowStarted(1)、WorkflowTaskScheduled(2)、WorkflowTaskStarted(3)。
	startedRun := func(t *testing.T, manager execution.ExecutionManager, runID string) {
		t.Helper()
		createContractRun(t, manager, runID)
		for _, event := range []history.Event{
			history.NewWorkflowStartedEvent(nil, runID, "", "wf-"+runID, "flow", 0),
			history.NewWorkflowTaskScheduledEvent(0),
			history.NewWorkflowTaskStartedEvent(2, "worker-1", "", 0),
		} {
			if _, _, err := execution.AppendEvent(manager, runID, runID, runID, event); err != nil {
				t.Fatal(err)
			}
		}
	}
	types := func(t *testing.T, manager execution.ExecutionManager, runID string) []history.EventType {
		t.Helper()
		events, err := manager.GetEvents(runID)
		if err != nil {
			t.Fatal(err)
		}
		out := make([]history.EventType, 0, len(events))
		for i, event := range events {
			if event.ID != int64(i+1) {
				t.Fatalf("history of %s has event %d at position %d: %+v", runID, event.ID, i+1, events)
			}
			out = append(out, event.EventType())
		}
		return out
	}
	bufferedCount := func(t *testing.T, manager execution.ExecutionManager, runID string) int64 {
		t.Helper()
		state, err := manager.GetWorkflowExecutionState(runID)
		if err != nil {
			t.Fatal(err)
		}
		return state.BufferedEventCount
	}
	equalTypes := func(got []history.EventType, want ...history.EventType) bool {
		if len(got) != len(want) {
			return false
		}
		for i := range got {
			if got[i] != want[i] {
				return false
			}
		}
		return true
	}
	start := []history.EventType{history.EventWorkflowStarted, history.EventWorkflowTaskScheduled, history.EventWorkflowTaskStarted}

	t.Run("AdmissionOffWritesHistory", func(t *testing.T) {
		defer execution.SetBufferAdmissionForTest(false)()
		manager := newManager(t)
		startedRun(t, manager, "run-buf-off")
		id, err := manager.Append("run-buf-off", "run-buf-off", "run-buf-off", signal(""))
		if err != nil || id != 4 {
			t.Fatalf("signal with admission off = (%d, %v), want event 4", id, err)
		}
		if got := bufferedCount(t, manager, "run-buf-off"); got != 0 {
			t.Fatalf("buffered events with admission off = %d", got)
		}
	})

	t.Run("FlushedAfterCommandEventsOnCompletion", func(t *testing.T) {
		defer execution.SetBufferAdmissionForTest(true)()
		manager := newManager(t)
		const runID = "run-buf-complete"
		startedRun(t, manager, runID)
		id, _, err := manager.AppendIdempotent(runID, runID, runID, signal("req-1"))
		if err != nil || id != execution.BufferedEventID {
			t.Fatalf("signal while the workflow task is started = (%d, %v), want BufferedEventID", id, err)
		}
		if got := types(t, manager, runID); !equalTypes(got, start...) {
			t.Fatalf("history with a buffered signal = %v, want it unchanged", got)
		}
		state, err := manager.GetWorkflowExecutionState(runID)
		if err != nil || state.BufferedEventCount != 1 || state.BufferedSizeBytes <= 0 {
			t.Fatalf("state = %+v, err = %v, want one buffered event with its size", state, err)
		}
		// 非事务的去重读取覆盖缓冲区：事件在，ID 为 0。
		key, _ := history.DedupeKey(signal("req-1"))
		if got, found, err := manager.GetEventIDByDedupeKey(runID, runID, key); err != nil || !found || got != 0 {
			t.Fatalf("dedupe lookup of the buffered signal = (%d, %v, %v), want (0, true)", got, found, err)
		}
		if events, err := manager.GetEventsByDedupeKeys(runID, []string{key}); err != nil || len(events) != 1 || events[0].WorkflowSignaled == nil || events[0].ID != 0 {
			t.Fatalf("events by dedupe key = %+v, err = %v, want the buffered signal with ID 0", events, err)
		}

		var result execution.WorkflowTaskCompletionResult
		inTx(t, manager, func(tx execution.ExecutionTx) error {
			var err error
			result, err = tx.AppendWorkflowTaskCompleted(runID, runID, runID, history.NewWorkflowTaskCompletedEvent(2, "worker-1"),
				[]history.Event{history.NewTimerScheduledEvent("t", nil, 1000)})
			return err
		})
		if !result.ClosedInserted || result.ClosedEventID != 4 {
			t.Fatalf("completion = %+v", result)
		}
		want := append(append([]history.EventType{}, start...), history.EventWorkflowTaskCompleted, history.EventTimerScheduled, history.EventWorkflowSignaled)
		if got := types(t, manager, runID); !equalTypes(got, want...) {
			t.Fatalf("history after the completion = %v, want %v", got, want)
		}
		state, err = manager.GetWorkflowExecutionState(runID)
		if err != nil || state.BufferedEventCount != 0 || state.BufferedSizeBytes != 0 || !state.NeedsWorkflowTask() {
			t.Fatalf("state after the flush = %+v, err = %v, want an empty buffer and a pending activation", state, err)
		}
		if got, found, err := manager.GetEventIDByDedupeKey(runID, runID, key); err != nil || !found || got != 6 {
			t.Fatalf("dedupe lookup after the flush = (%d, %v, %v), want event 6", got, found, err)
		}
	})

	t.Run("DedupeSpansHistoryAndBuffer", func(t *testing.T) {
		defer execution.SetBufferAdmissionForTest(true)()
		manager := newManager(t)
		const runID = "run-buf-dedupe"
		startedRun(t, manager, runID)
		for i, wantInserted := range []bool{true, false} {
			if id, inserted, err := manager.AppendIdempotent(runID, runID, runID, signal("req-1")); err != nil || id != execution.BufferedEventID || inserted != wantInserted {
				t.Fatalf("append %d of the buffered signal = (%d, %v, %v), want (BufferedEventID, %v)", i, id, inserted, err, wantInserted)
			}
		}
		if got := bufferedCount(t, manager, runID); got != 1 {
			t.Fatalf("buffered events after a resend = %d, want 1", got)
		}
		key, _ := history.DedupeKey(signal("req-1"))
		inTx(t, manager, func(tx execution.ExecutionTx) error {
			if id, found, err := tx.GetEventIDByDedupeKey(runID, runID, key); err != nil || !found || id != execution.BufferedEventID {
				t.Errorf("dedupe lookup in the tx = (%d, %v, %v), want BufferedEventID", id, found, err)
			}
			return nil
		})
		if _, _, err := manager.AppendWorkflowTaskClosed(runID, runID, runID, history.NewWorkflowTaskTimedOutEvent(2, "timeout")); err != nil {
			t.Fatal(err)
		}
		if id, inserted, err := manager.AppendIdempotent(runID, runID, runID, signal("req-1")); err != nil || inserted || id != 5 {
			t.Fatalf("resend after the flush = (%d, %v, %v), want the flushed event 5", id, inserted, err)
		}
		want := append(append([]history.EventType{}, start...), history.EventWorkflowTaskTimedOut, history.EventWorkflowSignaled)
		if got := types(t, manager, runID); !equalTypes(got, want...) {
			t.Fatalf("history = %v, want %v", got, want)
		}
	})

	t.Run("RollbackDiscardsBufferWritesAndFlush", func(t *testing.T) {
		defer execution.SetBufferAdmissionForTest(true)()
		manager := newManager(t)
		const runID = "run-buf-rollback"
		startedRun(t, manager, runID)
		errRollback := errors.New("rollback")
		if err := manager.RunInTx(func(tx execution.ExecutionTx) error {
			if _, err := tx.Append(runID, runID, runID, signal("")); err != nil {
				return err
			}
			return errRollback
		}); !errors.Is(err, errRollback) {
			t.Fatalf("rolled back tx: err = %v", err)
		}
		if got := bufferedCount(t, manager, runID); got != 0 {
			t.Fatalf("buffered events after a rollback = %d, want 0", got)
		}
		if _, err := manager.Append(runID, runID, runID, signal("")); err != nil {
			t.Fatal(err)
		}
		// 关闭事件与 flush 同一事务：回滚之后缓冲区与 History 都不变。
		failed := history.NewWorkflowTaskFailedEvent(history.WorkflowTaskFailedEvent{ScheduledEventID: 2, Cause: "workflow_panic"})
		if err := manager.RunInTx(func(tx execution.ExecutionTx) error {
			if _, _, err := tx.AppendWorkflowTaskClosed(runID, runID, runID, failed); err != nil {
				return err
			}
			return errRollback
		}); !errors.Is(err, errRollback) {
			t.Fatalf("rolled back close: err = %v", err)
		}
		if got := bufferedCount(t, manager, runID); got != 1 || !equalTypes(types(t, manager, runID), start...) {
			t.Fatalf("after a rolled back close: buffered = %d, history = %v", got, types(t, manager, runID))
		}
		if _, _, err := manager.AppendWorkflowTaskClosed(runID, runID, runID, failed); err != nil {
			t.Fatal(err)
		}
		want := append(append([]history.EventType{}, start...), history.EventWorkflowTaskFailed, history.EventWorkflowSignaled)
		if got := types(t, manager, runID); !equalTypes(got, want...) || bufferedCount(t, manager, runID) != 0 {
			t.Fatalf("history after the close = %v, want %v and an empty buffer", got, want)
		}
	})

	t.Run("RunCloseForceClosesTheStartedWorkflowTask", func(t *testing.T) {
		for _, admission := range []bool{false, true} {
			restore := execution.SetBufferAdmissionForTest(admission)
			manager := newManager(t)
			runID := "run-buf-terminate"
			if admission {
				runID += "-buffered"
			}
			startedRun(t, manager, runID)
			if _, err := manager.Append(runID, runID, runID, signal("")); err != nil {
				t.Fatal(err)
			}
			// 存储拒绝在 started 的 WFT 之后直接写终态。
			if _, err := manager.Append(runID, runID, runID, history.NewWorkflowTerminatedEvent("raw")); !errors.Is(err, execution.ErrStartedWorkflowTaskOpen) {
				t.Fatalf("terminal event over a started workflow task: err = %v, want ErrStartedWorkflowTaskOpen", err)
			}
			run, err := manager.Get(runID)
			if err != nil {
				t.Fatal(err)
			}
			inTx(t, manager, func(tx execution.ExecutionTx) error {
				_, err := execution.Terminate(tx, run, runID, runID, "operator")
				return err
			})
			events, err := manager.GetEvents(runID)
			if err != nil {
				t.Fatal(err)
			}
			got := types(t, manager, runID)
			var want []history.EventType
			if admission {
				want = append(append(want, start...), history.EventWorkflowTaskFailed, history.EventWorkflowSignaled, history.EventWorkflowTerminated)
			} else {
				want = append(append(want, start...), history.EventWorkflowSignaled, history.EventWorkflowTaskFailed, history.EventWorkflowTerminated)
			}
			var failed *history.WorkflowTaskFailedEvent
			for _, event := range events {
				if event.WorkflowTaskFailed != nil {
					failed = event.WorkflowTaskFailed
				}
			}
			if !equalTypes(got, want...) || failed.Cause != execution.WorkflowTaskFailedCauseForceClose || failed.StartedEventID != 3 {
				t.Fatalf("admission %v: history = %v (%+v), want %v with force_close", admission, got, events, want)
			}
			restore()
		}
	})

	t.Run("ActivityStartedIsWiredWithinTheBuffer", func(t *testing.T) {
		defer execution.SetBufferAdmissionForTest(true)()
		manager := newManager(t)
		const runID = "run-buf-activity"
		createContractRun(t, manager, runID)
		for _, event := range []history.Event{
			history.NewWorkflowStartedEvent(nil, runID, "", "wf-"+runID, "flow", 0),
			history.NewActivityScheduledEvent(history.ActivityScheduledEvent{ActivityID: "a", ActivityType: "T"}),
			history.NewWorkflowTaskScheduledEvent(0),
			history.NewWorkflowTaskStartedEvent(3, "worker-1", "", 0),
		} {
			if _, _, err := execution.AppendEvent(manager, runID, runID, runID, event); err != nil {
				t.Fatal(err)
			}
		}
		startedID, _, err := manager.AppendIdempotent(runID, runID, runID, history.NewActivityStartedEvent(history.ActivityStartedEvent{ActivityID: "a", ScheduledEventID: 2, Attempt: 1, Stamp: 1}))
		if err != nil || startedID != execution.BufferedEventID {
			t.Fatalf("buffered ActivityStarted = (%d, %v)", startedID, err)
		}
		if _, _, err := manager.AppendIdempotent(runID, runID, runID, history.NewActivityCompletedEvent(history.ActivityCompletedEvent{ActivityID: "a", ScheduledEventID: 2, StartedEventID: startedID, Attempt: 1})); err != nil {
			t.Fatal(err)
		}
		if _, _, err := manager.AppendWorkflowTaskClosed(runID, runID, runID, history.NewWorkflowTaskFailedEvent(history.WorkflowTaskFailedEvent{ScheduledEventID: 3, Cause: "workflow_panic"})); err != nil {
			t.Fatal(err)
		}
		events, err := manager.GetEvents(runID)
		if err != nil {
			t.Fatal(err)
		}
		if len(events) != 7 || events[5].ActivityStarted == nil || events[6].ActivityCompleted == nil || events[6].ActivityCompleted.StartedEventID != events[5].ID {
			t.Fatalf("flushed activity events = %+v, want ActivityCompleted wired to the flushed ActivityStarted", events)
		}
	})

	t.Run("BufferedCancellationRequestMarksCancelRequested", func(t *testing.T) {
		defer execution.SetBufferAdmissionForTest(true)()
		manager := newManager(t)
		const runID = "run-buf-cancel"
		startedRun(t, manager, runID)
		if id, err := manager.Append(runID, runID, runID, history.NewWorkflowCancellationRequestedEvent("stop")); err != nil || id != execution.BufferedEventID {
			t.Fatalf("cancellation request = (%d, %v), want buffered", id, err)
		}
		state, err := manager.GetWorkflowExecutionState(runID)
		if err != nil || !state.CancelRequested || state.BufferedEventCount != 1 {
			t.Fatalf("state = %+v, err = %v, want CancelRequested with the request buffered", state, err)
		}
	})

	// D5：结束 Run 的决策只在缓冲里有激活事实时作废；缓冲里只有可重试 Activity 的 attempt 失败时照常提交，attempt
	// 失败在终态事件之前写入 History。
	t.Run("TerminalDecisionSupersededOnlyByBufferedActivationFacts", func(t *testing.T) {
		defer execution.SetBufferAdmissionForTest(true)()
		attemptFailed := history.NewActivityAttemptFailedEvent(history.ActivityAttemptFailedEvent{ScheduledEventID: 9, Attempt: 1, Stamp: 1, Error: "boom", Failure: &protocol.Failure{Message: "boom"}})
		for _, tc := range []struct {
			runID          string
			facts          []history.Event
			wantTypes      []history.EventType
			wantSuperseded bool
		}{
			{"run-buf-d5-attempt", []history.Event{attemptFailed}, []history.EventType{history.EventActivityAttemptFailed}, false},
			{"run-buf-d5-signal", []history.Event{attemptFailed, signal("")}, []history.EventType{history.EventActivityAttemptFailed, history.EventWorkflowSignaled}, true},
		} {
			manager := newManager(t)
			startedRun(t, manager, tc.runID)
			for _, fact := range tc.facts {
				if _, err := manager.Append(tc.runID, tc.runID, tc.runID, fact); err != nil {
					t.Fatal(err)
				}
			}
			var result execution.WorkflowTaskCompletionResult
			inTx(t, manager, func(tx execution.ExecutionTx) error {
				got, err := tx.ListBufferedEventTypes(tc.runID)
				if err != nil {
					return err
				}
				if !equalTypes(got, tc.wantTypes...) {
					t.Errorf("%s: buffered types = %v, want %v", tc.runID, got, tc.wantTypes)
				}
				run, err := tx.GetRunForUpdate(tc.runID)
				if err != nil {
					return err
				}
				closeEvent := history.NewWorkflowTaskCompletedEvent(2, "worker-1")
				closeEvent.WorkflowTaskCompleted.SeenThroughEventID = 3
				result, err = execution.CommitWorkflowTask(tx, execution.WorkflowTaskCommit{
					Run: run, TreeID: tc.runID, BranchID: tc.runID, CloseEvent: closeEvent,
					CommandEvents: []history.Event{history.NewWorkflowCompletedEvent(nil)},
					Commands:      []history.Command{{Type: history.CmdCompleteWorkflow}},
				})
				return err
			})
			want := append(append([]history.EventType{}, start...), history.EventWorkflowTaskCompleted, history.EventActivityAttemptFailed, history.EventWorkflowCompleted)
			if tc.wantSuperseded {
				want = append(append(append([]history.EventType{}, start...), history.EventWorkflowTaskFailed), tc.wantTypes...)
			}
			if got := types(t, manager, tc.runID); result.Superseded != tc.wantSuperseded || !equalTypes(got, want...) {
				t.Fatalf("%s: superseded = %v, history = %v, want superseded %v and %v", tc.runID, result.Superseded, got, tc.wantSuperseded, want)
			}
		}
	})

	// Timer 在 WFT started 期间触发、TimerFired 进缓冲区：这个 WFT 的命令取消了它时 flush 丢弃这条 TimerFired（对标
	// Temporal），也不为它调度 WFT；WFT 没有取消它（失败关闭）时照常写入。
	t.Run("BufferedTimerFiredOfCancelledTimerIsDropped", func(t *testing.T) {
		defer execution.SetBufferAdmissionForTest(true)()
		for _, cancel := range []bool{true, false} {
			manager := newManager(t)
			runID := "run-buf-timer-kept"
			if cancel {
				runID = "run-buf-timer-cancelled"
			}
			createContractRun(t, manager, runID)
			for _, event := range []history.Event{
				history.NewWorkflowStartedEvent(nil, runID, "", "wf-"+runID, "flow", 0),
				history.NewTimerScheduledEvent("t", nil, 1000),
				history.NewWorkflowTaskScheduledEvent(0),
				history.NewWorkflowTaskStartedEvent(3, "worker-1", "", 0),
			} {
				if _, _, err := execution.AppendEvent(manager, runID, runID, runID, event); err != nil {
					t.Fatal(err)
				}
			}
			if id, _, err := manager.AppendIdempotent(runID, runID, runID, history.NewTimerFiredEvent("t", 2)); err != nil || id != execution.BufferedEventID {
				t.Fatalf("buffered TimerFired = (%d, %v)", id, err)
			}
			base := []history.EventType{history.EventWorkflowStarted, history.EventTimerScheduled, history.EventWorkflowTaskScheduled, history.EventWorkflowTaskStarted}
			var want []history.EventType
			if cancel {
				inTx(t, manager, func(tx execution.ExecutionTx) error {
					_, err := tx.AppendWorkflowTaskCompleted(runID, runID, runID, history.NewWorkflowTaskCompletedEvent(3, "worker-1"),
						[]history.Event{history.NewTimerCancelledEvent("t", 2)})
					return err
				})
				want = append(append(want, base...), history.EventWorkflowTaskCompleted, history.EventTimerCancelled)
			} else {
				if _, _, err := manager.AppendWorkflowTaskClosed(runID, runID, runID, history.NewWorkflowTaskFailedEvent(history.WorkflowTaskFailedEvent{ScheduledEventID: 3, Cause: "workflow_panic"})); err != nil {
					t.Fatal(err)
				}
				want = append(append(want, base...), history.EventWorkflowTaskFailed, history.EventTimerFired)
			}
			if got := types(t, manager, runID); !equalTypes(got, want...) {
				t.Fatalf("cancel %v: history = %v, want %v", cancel, got, want)
			}
			state, err := manager.GetWorkflowExecutionState(runID)
			if err != nil || state.BufferedEventCount != 0 || (cancel && state.WorkflowTask.ActivationPending) {
				t.Fatalf("cancel %v: state = %+v, err = %v, want an empty buffer and no pending activation for the dropped fire", cancel, state, err)
			}
		}
	})

	t.Run("ListEventsAfterSeesCommittedAndOwnWrites", func(t *testing.T) {
		defer execution.SetBufferAdmissionForTest(false)()
		manager := newManager(t)
		const runID = "run-list-after"
		startedRun(t, manager, runID)
		inTx(t, manager, func(tx execution.ExecutionTx) error {
			if _, err := tx.Append(runID, runID, runID, signal("")); err != nil {
				return err
			}
			events, err := tx.ListEventsAfter(runID, runID, 2)
			if err != nil {
				return err
			}
			if len(events) != 2 || events[0].ID != 3 || events[0].WorkflowTaskStarted == nil || events[1].ID != 4 || events[1].WorkflowSignaled == nil {
				t.Errorf("events after 2 = %+v, want the committed WorkflowTaskStarted and this tx's signal", events)
			}
			if none, err := tx.ListEventsAfter(runID, runID, 4); err != nil || len(none) != 0 {
				t.Errorf("events after the last = %+v, err = %v", none, err)
			}
			return nil
		})
	})
}
