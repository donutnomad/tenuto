package execution_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/internal/executor"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// 准入矩阵：事件类型 × Run 的 WFT 状态 × 准入开关 → History、缓冲或拒绝。
func TestAdmitFactMatrix(t *testing.T) {
	states := map[string]*execution.WorkflowExecutionState{
		"NoOpenWorkflowTask": {RunID: "r", Status: history.StatusRunning},
		"Scheduled":          {RunID: "r", Status: history.StatusRunning, OpenWorkflowTaskEventID: 5},
		"Started": {RunID: "r", Status: history.StatusRunning, OpenWorkflowTaskEventID: 5,
			WorkflowTask: execution.WorkflowTaskProjection{StartedScheduledEventID: 5, StartedEventID: 6}},
		// 上一个 WFT 已 started 过、现在调度的是下一个：仍算 scheduled。
		"ScheduledAfterEarlierStart": {RunID: "r", Status: history.StatusRunning, OpenWorkflowTaskEventID: 9,
			WorkflowTask: execution.WorkflowTaskProjection{StartedScheduledEventID: 5, StartedEventID: 6}},
		"Blocked":  {RunID: "r", Status: history.StatusRunning, Blocked: execution.BlockedInfo{Blocked: true, ConsecutiveFailures: 1}},
		"Terminal": {RunID: "r", Status: history.StatusCompleted},
	}
	events := map[string]history.Event{
		"Signal":        history.NewWorkflowSignaledEvent("s", nil),
		"TimerFired":    history.NewTimerFiredEvent("t", 3),
		"TimerCommand":  history.NewTimerScheduledEvent("t", nil, 1000),
		"WorkflowTask":  history.NewWorkflowTaskCompletedEvent(5, "w"),
		"TerminalEvent": history.NewWorkflowTerminatedEvent("stop"),
	}
	for _, admission := range []bool{false, true} {
		restore := execution.SetBufferAdmissionForTest(admission)
		for stateName, state := range states {
			for eventName, event := range events {
				got, err := execution.AdmitFact(state, event)
				switch {
				case stateName == "Terminal":
					if !errors.Is(err, execution.ErrRunClosed) {
						t.Errorf("admission %v, %s, %s: err = %v, want ErrRunClosed", admission, stateName, eventName, err)
					}
				case stateName == "Started" && eventName == "TerminalEvent":
					if !errors.Is(err, execution.ErrStartedWorkflowTaskOpen) {
						t.Errorf("admission %v, %s, %s: err = %v, want ErrStartedWorkflowTaskOpen", admission, stateName, eventName, err)
					}
				default:
					want := execution.FactToHistory
					if admission && stateName == "Started" && (eventName == "Signal" || eventName == "TimerFired") {
						want = execution.FactToBuffer
					}
					if err != nil || got != want {
						t.Errorf("admission %v, %s, %s = (%v, %v), want %v", admission, stateName, eventName, got, err, want)
					}
				}
			}
		}
		restore()
	}
}

// flush 分配连续 ID，并把以 BufferedEventID 作 StartedEventID 的结果事件接到同一批里最近的 ActivityStarted。
func TestWireBufferedEvents(t *testing.T) {
	started := func(scheduled int64, attempt int) history.Event {
		return history.NewActivityStartedEvent(history.ActivityStartedEvent{ScheduledEventID: scheduled, Attempt: attempt, Stamp: int64(attempt)})
	}
	completed := history.NewActivityCompletedEvent(history.ActivityCompletedEvent{ScheduledEventID: 7, StartedEventID: execution.BufferedEventID, Attempt: 2})
	failedB := history.NewActivityFailedEvent(history.ActivityFailedEvent{ScheduledEventID: 8, StartedEventID: execution.BufferedEventID})
	// History 里已有的 ActivityStarted（真实 ID）不改。
	timedOut := history.NewActivityTimedOutEvent(history.ActivityTimedOutEvent{ScheduledEventID: 9, StartedEventID: 4})
	in := []history.Event{
		started(7, 1),
		history.NewActivityAttemptFailedEvent(history.ActivityAttemptFailedEvent{ScheduledEventID: 7, Attempt: 1, Stamp: 1}),
		started(8, 1),
		history.NewWorkflowSignaledEvent("s", nil),
		started(7, 2),
		completed,
		failedB,
		timedOut,
	}
	out := execution.WireBufferedEvents(in, 20)
	for i, event := range out {
		if event.ID != int64(20+i) {
			t.Fatalf("event %d has ID %d, want %d", i, event.ID, 20+i)
		}
	}
	if got := out[5].ActivityCompleted.StartedEventID; got != 24 {
		t.Fatalf("ActivityCompleted.StartedEventID = %d, want the second attempt's ActivityStarted 24", got)
	}
	if got := out[6].ActivityFailed.StartedEventID; got != 22 {
		t.Fatalf("ActivityFailed.StartedEventID = %d, want 22", got)
	}
	if got := out[7].ActivityTimedOut.StartedEventID; got != 4 {
		t.Fatalf("ActivityTimedOut.StartedEventID = %d, want the recorded 4", got)
	}
	if in[5].ActivityCompleted.StartedEventID != execution.BufferedEventID || in[0].ID != 0 {
		t.Fatal("WireBufferedEvents changed its input")
	}
}

// 兜底核对：没有 started WFT 时缓冲区非空，测试里报错，生产（FlushStrandedBufferedEventsForTest）要求 flush。
func TestCheckBufferedEventsFlushed(t *testing.T) {
	started := &execution.WorkflowExecutionState{RunID: "r", OpenWorkflowTaskEventID: 5, BufferedEventCount: 2,
		WorkflowTask: execution.WorkflowTaskProjection{StartedScheduledEventID: 5}}
	if flush, err := execution.CheckBufferedEventsFlushed(started); flush || err != nil {
		t.Fatalf("started workflow task with a buffer = (%v, %v), want ok", flush, err)
	}
	if flush, err := execution.CheckBufferedEventsFlushed(&execution.WorkflowExecutionState{RunID: "r"}); flush || err != nil {
		t.Fatalf("empty buffer = (%v, %v), want ok", flush, err)
	}
	stranded := &execution.WorkflowExecutionState{RunID: "r", BufferedEventCount: 1}
	if _, err := execution.CheckBufferedEventsFlushed(stranded); !errors.Is(err, execution.ErrBufferedEventsStranded) {
		t.Fatalf("stranded buffer in a test binary: err = %v, want ErrBufferedEventsStranded", err)
	}
	restore := execution.FlushStrandedBufferedEventsForTest()
	defer restore()
	if flush, err := execution.CheckBufferedEventsFlushed(stranded); !flush || err != nil {
		t.Fatalf("stranded buffer in production = (%v, %v), want flush", flush, err)
	}
}

// bufferedRun 建一个 WFT 已 started 的 Run（WorkflowStarted 1、WorkflowTaskScheduled 2、WorkflowTaskStarted 3），打开准入。
func bufferedRun(t *testing.T, store *memory.ExecutionManager, runID string) {
	t.Helper()
	t.Cleanup(execution.SetBufferAdmissionForTest(true))
	seedStartedWorkflowTask(t, store, runID)
}

func historyTypes(t *testing.T, store *memory.ExecutionManager, runID string) []history.EventType {
	t.Helper()
	events, err := store.GetEvents(runID)
	if err != nil {
		t.Fatal(err)
	}
	types := make([]history.EventType, len(events))
	for i, event := range events {
		types[i] = event.EventType()
	}
	return types
}

func signalRun(t *testing.T, store *memory.ExecutionManager, runID string) int64 {
	t.Helper()
	id, err := store.Append(runID, runID, runID, history.NewWorkflowSignaledEvent("s", nil))
	if err != nil {
		t.Fatal(err)
	}
	return id
}

var startedPrefix = []history.EventType{history.EventWorkflowStarted, history.EventWorkflowTaskScheduled, history.EventWorkflowTaskStarted}

func withPrefix(types ...history.EventType) []history.EventType {
	return append(slices.Clone(startedPrefix), types...)
}

// 每条 WFT 关闭路径都在关闭事件之后 flush，WorkflowTaskStarted 与关闭事件相邻（设计 A §2.2 的顺序表）。
func TestBufferedEventsFlushOrderOnEveryClose(t *testing.T) {
	failure := func(cause string) history.Event {
		return history.NewWorkflowTaskFailedEvent(history.WorkflowTaskFailedEvent{ScheduledEventID: 2, Cause: cause})
	}
	cases := []struct {
		name  string
		close func(t *testing.T, store *memory.ExecutionManager, run *execution.Run) error
		want  []history.EventType
	}{
		{"CompletedNonTerminal", func(t *testing.T, store *memory.ExecutionManager, run *execution.Run) error {
			return store.RunInTx(func(tx execution.ExecutionTx) error {
				_, err := execution.CommitWorkflowTask(tx, execution.WorkflowTaskCommit{
					Run: run, TreeID: run.ID, BranchID: run.ID,
					CloseEvent:    history.NewWorkflowTaskCompletedEvent(2, "worker-1"),
					CommandEvents: []history.Event{history.NewTimerScheduledEvent("t", nil, 1000)},
					Commands:      []history.Command{{Type: history.CmdScheduleTimer, TimerID: "t", Delay: time.Second}},
					Now:           time.Now(),
				})
				if err != nil {
					return err
				}
				_, err = execution.EnsureWorkflowTaskScheduled(tx, run.ID, execution.ScheduleWorkflowTaskOptions{Now: time.Now()})
				return err
			})
		}, withPrefix(history.EventWorkflowTaskCompleted, history.EventTimerScheduled, history.EventWorkflowSignaled, history.EventWorkflowTaskScheduled)},
		{"CompletedTerminalIsSuperseded", func(t *testing.T, store *memory.ExecutionManager, run *execution.Run) error {
			return store.RunInTx(func(tx execution.ExecutionTx) error {
				result, err := execution.CommitWorkflowTask(tx, execution.WorkflowTaskCommit{
					Run: run, TreeID: run.ID, BranchID: run.ID,
					CloseEvent:    history.NewWorkflowTaskCompletedEvent(2, "worker-1"),
					CommandEvents: []history.Event{history.NewWorkflowCompletedEvent(nil)},
					Commands:      []history.Command{{Type: history.CmdCompleteWorkflow}},
					Now:           time.Now(),
				})
				if err == nil && !result.Superseded {
					t.Errorf("terminal decision over a non-empty buffer = %+v, want superseded", result)
				}
				return err
			})
		}, withPrefix(history.EventWorkflowTaskFailed, history.EventWorkflowSignaled)},
		{"Failed", func(t *testing.T, store *memory.ExecutionManager, run *execution.Run) error {
			return store.RunInTx(func(tx execution.ExecutionTx) error {
				_, _, err := execution.RecordWorkflowTaskFailure(tx, run, run.ID, run.ID, failure(history.WorkflowTaskFailedCauseWorkflowPanic), 0, 0)
				return err
			})
		}, withPrefix(history.EventWorkflowTaskFailed, history.EventWorkflowSignaled)},
		{"TimedOut", func(t *testing.T, store *memory.ExecutionManager, run *execution.Run) error {
			_, _, err := store.AppendWorkflowTaskClosed(run.ID, run.ID, run.ID, history.NewWorkflowTaskTimedOutEvent(2, "timeout"))
			return err
		}, withPrefix(history.EventWorkflowTaskTimedOut, history.EventWorkflowSignaled)},
		{"RunResumed", func(t *testing.T, store *memory.ExecutionManager, run *execution.Run) error {
			_, _, err := store.AppendWorkflowTaskClosed(run.ID, run.ID, run.ID, failure(execution.WorkflowTaskFailedCauseRunResumed))
			return err
		}, withPrefix(history.EventWorkflowTaskFailed, history.EventWorkflowSignaled)},
		{"Terminate", func(t *testing.T, store *memory.ExecutionManager, run *execution.Run) error {
			return store.RunInTx(func(tx execution.ExecutionTx) error {
				_, err := execution.Terminate(tx, run, run.ID, run.ID, "operator")
				return err
			})
		}, withPrefix(history.EventWorkflowTaskFailed, history.EventWorkflowSignaled, history.EventWorkflowTerminated)},
		{"ServerFailure", func(t *testing.T, store *memory.ExecutionManager, run *execution.Run) error {
			return store.RunInTx(func(tx execution.ExecutionTx) error {
				_, err := execution.AppendWorkflowFailed(tx, run, run.ID, run.ID, history.NewWorkflowFailedEvent("workflow run timeout", "run"))
				return err
			})
		}, withPrefix(history.EventWorkflowTaskFailed, history.EventWorkflowSignaled, history.EventWorkflowFailed)},
		{"HistoryLimitClose", func(t *testing.T, store *memory.ExecutionManager, run *execution.Run) error {
			return store.RunInTx(func(tx execution.ExecutionTx) error {
				_, err := execution.CloseWorkflowTaskAtHistoryLimit(tx, run, run.ID, run.ID, history.NewWorkflowTaskCompletedEvent(2, "worker-1"), "limit", "HistoryLimitExceeded")
				return err
			})
		}, withPrefix(history.EventWorkflowTaskCompleted, history.EventWorkflowSignaled, history.EventWorkflowFailed)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newStoreWithRun(t, "run-1")
			bufferedRun(t, store, "run-1")
			if id := signalRun(t, store, "run-1"); id != execution.BufferedEventID {
				t.Fatalf("signal while started = %d, want BufferedEventID", id)
			}
			if err := tc.close(t, store, mustGetRun(t, store, "run-1")); err != nil {
				t.Fatal(err)
			}
			if got := historyTypes(t, store, "run-1"); !slices.Equal(got, tc.want) {
				t.Fatalf("history = %v, want %v", got, tc.want)
			}
			state, err := store.GetWorkflowExecutionState("run-1")
			if err != nil || state.BufferedEventCount != 0 {
				t.Fatalf("state = %+v, err = %v, want an empty buffer", state, err)
			}
		})
	}
}

// unhandled 判据是「缓冲里有激活事实」（D5，偏离 Temporal 的「任何缓冲事件」）：只缓冲了不需要 Workflow 处理的事实
// （可重试 Activity 的 attempt 失败）时终态决策照常提交，attempt 失败在终态事件之前写入 History；缓冲里有 Signal 时作废。
// 准入关闭时同一事实写在 History 里，按旧判据（Worker 没看到的激活事实）判定，结果相同。
func TestTerminalDecisionSupersededOnlyByBufferedActivationFacts(t *testing.T) {
	attemptFailed := history.NewActivityAttemptFailedEvent(history.ActivityAttemptFailedEvent{
		ScheduledEventID: 9, Attempt: 1, Stamp: 1, Error: "boom", Failure: &protocol.Failure{Message: "boom"}})
	signal := history.NewWorkflowSignaledEvent("tick", nil)
	cases := []struct {
		name           string
		facts          []history.Event
		wantSuperseded bool
	}{
		{"AttemptFailureOnly", []history.Event{attemptFailed}, false},
		{"Signal", []history.Event{attemptFailed, signal}, true},
	}
	for _, admission := range []bool{false, true} {
		for _, tc := range cases {
			restore := execution.SetBufferAdmissionForTest(admission)
			store := newStoreWithRun(t, "run-1")
			seedStartedWorkflowTask(t, store, "run-1")
			for _, fact := range tc.facts {
				if _, _, err := store.AppendIdempotent("run-1", "run-1", "run-1", fact); err != nil {
					t.Fatal(err)
				}
			}
			closeEvent := history.NewWorkflowTaskCompletedEvent(2, "worker-1")
			closeEvent.WorkflowTaskCompleted.SeenThroughEventID = 3
			var result execution.WorkflowTaskCompletionResult
			if err := store.RunInTx(func(tx execution.ExecutionTx) error {
				var err error
				result, err = execution.CommitWorkflowTask(tx, execution.WorkflowTaskCommit{
					Run: mustGetRun(t, store, "run-1"), TreeID: "run-1", BranchID: "run-1",
					CloseEvent:    closeEvent,
					CommandEvents: []history.Event{history.NewWorkflowCompletedEvent(nil)},
					Commands:      []history.Command{{Type: history.CmdCompleteWorkflow}},
				})
				return err
			}); err != nil {
				t.Fatal(err)
			}
			if result.Superseded != tc.wantSuperseded {
				t.Fatalf("admission %v, %s: result = %+v, want superseded %v", admission, tc.name, result, tc.wantSuperseded)
			}
			types := historyTypes(t, store, "run-1")
			last := types[len(types)-1]
			if tc.wantSuperseded && last == history.EventWorkflowCompleted || !tc.wantSuperseded && last != history.EventWorkflowCompleted {
				t.Fatalf("admission %v, %s: history = %v", admission, tc.name, types)
			}
			if !tc.wantSuperseded && !slices.Contains(types, history.EventActivityAttemptFailed) {
				t.Fatalf("admission %v, %s: history = %v, want the attempt failure before the terminal event", admission, tc.name, types)
			}
			restore()
		}
	}
}

// MaxAttempts=1 的 Activity 在 WFT started 期间开始：ActivityStarted 进缓冲区，state 先记 BufferedEventID；flush 时写进
// History 并回写真实 ID（对标 Temporal updatePendingEventIDs）。之后 Reset 到更晚的边界时它按已开始处理（以
// ResetWorkflowError 失败），不会重新派发、执行第二次。
func TestSingleAttemptActivityStartedWhileBufferedGetsItsRealStartedEventID(t *testing.T) {
	store := newStoreWithRun(t, "run-1")
	t.Cleanup(execution.SetBufferAdmissionForTest(true))
	for _, event := range []history.Event{
		history.NewWorkflowStartedEvent(nil, "run-1", "", "workflow", "Workflow", 0),
		history.NewActivityScheduledEvent(history.ActivityScheduledEvent{ActivityID: "charge", ActivityType: "charge"}),
		history.NewWorkflowTaskScheduledEvent(0),
		history.NewWorkflowTaskStartedEvent(3, "worker-1", "", 0),
	} {
		if _, err := store.Append("run-1", "run-1", "run-1", event); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.UpsertActivityState(&execution.ActivityState{
		RunID: "run-1", ScheduledEventID: 2, ActivityID: "charge", ActivityType: "charge",
		Attempt: 1, Stamp: 1, Status: execution.ActivityStatusEnums.Scheduled,
		RetryPolicy: &history.RetryPolicy{MaxAttempts: 1},
	}); err != nil {
		t.Fatal(err)
	}
	transition := execution.ActivityTransition{RunID: "run-1", TreeID: "run-1", BranchID: "run-1", ScheduledEventID: 2, Attempt: 1, Stamp: 1, Now: time.Now()}
	if err := store.RunInTx(func(tx execution.ExecutionTx) error {
		_, err := execution.StartActivity(tx, transition, "w", "b", "req")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	state, ok, err := store.GetActivityState("run-1", 2)
	if err != nil || !ok || state.StartedEventID != execution.BufferedEventID {
		t.Fatalf("activity state = %+v, err = %v, want the buffered placeholder", state, err)
	}
	if got := historyTypes(t, store, "run-1"); len(got) != 4 {
		t.Fatalf("history while the workflow task is started = %v, want it unchanged", got)
	}
	if _, _, err := store.AppendWorkflowTaskClosed("run-1", "run-1", "run-1", history.NewWorkflowTaskTimedOutEvent(3, "timeout")); err != nil {
		t.Fatal(err)
	}
	events, err := store.GetEvents("run-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 6 || events[5].ActivityStarted == nil {
		t.Fatalf("history = %+v, want the flushed ActivityStarted", events)
	}
	state, _, err = store.GetActivityState("run-1", 2)
	if err != nil || state.StartedEventID != events[5].ID {
		t.Fatalf("activity StartedEventID = %d, err = %v, want the flushed event %d", state.StartedEventID, err, events[5].ID)
	}
	// Reset 到 ActivityStarted 之后的 WFT 边界：Activity 已开始，不重新派发。
	for _, event := range []history.Event{history.NewWorkflowTaskScheduledEvent(0), history.NewWorkflowTaskStartedEvent(7, "worker-1", "", 0)} {
		if _, err := store.Append("run-1", "run-1", "run-1", event); err != nil {
			t.Fatal(err)
		}
	}
	if events, err = store.GetEvents("run-1"); err != nil {
		t.Fatal(err)
	}
	activities, err := store.ListActivityStates("run-1")
	if err != nil {
		t.Fatal(err)
	}
	pending := execution.PlanResetPendingWork(execution.ResetPendingInput{Events: events, Cutoff: 8, BaseActivities: activities, NewRunID: "run-2", Reason: "fix", Now: time.Now()})
	if len(pending.Activities) != 0 || len(pending.Events) != 1 || pending.Events[0].ActivityFailed == nil {
		t.Fatalf("reset pending work = %+v, want the started activity failed, not redispatched", pending)
	}
	// 完成时 StartedEventID 指向 History 里的 ActivityStarted。
	if err := store.RunInTx(func(tx execution.ExecutionTx) error {
		_, err := execution.CompleteActivity(tx, transition, map[string]any{"ok": true})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if events, err = store.GetEvents("run-1"); err != nil {
		t.Fatal(err)
	}
	if last := events[len(events)-1]; last.ActivityCompleted != nil {
		t.Fatalf("completion while the workflow task is started went to history: %+v", last)
	}
	if _, _, err := store.AppendWorkflowTaskClosed("run-1", "run-1", "run-1", history.NewWorkflowTaskTimedOutEvent(7, "timeout")); err != nil {
		t.Fatal(err)
	}
	if events, err = store.GetEvents("run-1"); err != nil {
		t.Fatal(err)
	}
	if last := events[len(events)-1]; last.ActivityCompleted == nil || last.ActivityCompleted.StartedEventID != events[5].ID {
		t.Fatalf("history ends with %+v, want ActivityCompleted wired to ActivityStarted %d", last, events[5].ID)
	}
}

// 有重试的 Activity 在 WFT started 期间开始仍是 transient：ActivityStarted 在结束时与结果一起回填进缓冲区，flush 时接线。
func TestRetryableActivityStartedWhileBufferedStaysTransient(t *testing.T) {
	store := newStoreWithRun(t, "run-1")
	t.Cleanup(execution.SetBufferAdmissionForTest(true))
	for _, event := range []history.Event{
		history.NewWorkflowStartedEvent(nil, "run-1", "", "workflow", "Workflow", 0),
		history.NewActivityScheduledEvent(history.ActivityScheduledEvent{ActivityID: "charge", ActivityType: "charge"}),
		history.NewWorkflowTaskScheduledEvent(0),
		history.NewWorkflowTaskStartedEvent(3, "worker-1", "", 0),
	} {
		if _, err := store.Append("run-1", "run-1", "run-1", event); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.UpsertActivityState(&execution.ActivityState{
		RunID: "run-1", ScheduledEventID: 2, ActivityID: "charge", ActivityType: "charge",
		Attempt: 1, Stamp: 1, Status: execution.ActivityStatusEnums.Scheduled,
	}); err != nil {
		t.Fatal(err)
	}
	transition := execution.ActivityTransition{RunID: "run-1", TreeID: "run-1", BranchID: "run-1", ScheduledEventID: 2, Attempt: 1, Stamp: 1, Now: time.Now()}
	for _, step := range []func(tx execution.ExecutionTx) error{
		func(tx execution.ExecutionTx) error {
			_, err := execution.StartActivity(tx, transition, "w", "b", "req")
			return err
		},
		func(tx execution.ExecutionTx) error {
			_, err := execution.CompleteActivity(tx, transition, nil)
			return err
		},
	} {
		if err := store.RunInTx(step); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := store.AppendWorkflowTaskClosed("run-1", "run-1", "run-1", history.NewWorkflowTaskTimedOutEvent(3, "timeout")); err != nil {
		t.Fatal(err)
	}
	events, err := store.GetEvents("run-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 7 || events[5].ActivityStarted == nil || events[6].ActivityCompleted == nil || events[6].ActivityCompleted.StartedEventID != events[5].ID {
		t.Fatalf("history = %+v, want the backfilled ActivityStarted wired to ActivityCompleted", events)
	}
}

// 准入关闭的版本（N+1 回滚到 N）遇到非空的缓冲区时继续缓冲：事实顺序不颠倒，去重只看缓冲区一处。
func TestNonEmptyBufferKeepsBufferingWithAdmissionOff(t *testing.T) {
	store := newStoreWithRun(t, "run-1")
	bufferedRun(t, store, "run-1")
	signalRun(t, store, "run-1")
	restore := execution.SetBufferAdmissionForTest(false)
	defer restore()
	if id := signalRun(t, store, "run-1"); id != execution.BufferedEventID {
		t.Fatalf("signal with admission off over a non-empty buffer = %d, want BufferedEventID", id)
	}
	if _, _, err := store.AppendWorkflowTaskClosed("run-1", "run-1", "run-1", history.NewWorkflowTaskTimedOutEvent(2, "timeout")); err != nil {
		t.Fatal(err)
	}
	if got := historyTypes(t, store, "run-1"); !slices.Equal(got, withPrefix(history.EventWorkflowTaskTimedOut, history.EventWorkflowSignaled, history.EventWorkflowSignaled)) {
		t.Fatalf("history = %v", got)
	}
	// 缓冲区清空之后准入关闭恢复为直接写 History。
	if _, err := store.Append("run-1", "run-1", "run-1", history.NewWorkflowTaskScheduledEvent(0)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Append("run-1", "run-1", "run-1", history.NewWorkflowTaskStartedEvent(7, "worker-1", "", 0)); err != nil {
		t.Fatal(err)
	}
	if id := signalRun(t, store, "run-1"); id != 9 {
		t.Fatalf("signal with admission off over an empty buffer = %d, want event 9", id)
	}
}

// 取消请求进缓冲区时立即置位 CancelRequested：重复的取消请求（SDK 重试、子 Run 取消补发）据此不再追加。
func TestBufferedCancellationRequestMarksCancelRequested(t *testing.T) {
	store := newStoreWithRun(t, "run-1")
	bufferedRun(t, store, "run-1")
	if id, err := store.Append("run-1", "run-1", "run-1", history.NewWorkflowCancellationRequestedEvent("stop")); err != nil || id != execution.BufferedEventID {
		t.Fatalf("cancellation request = (%d, %v), want buffered", id, err)
	}
	state, err := store.GetWorkflowExecutionState("run-1")
	if err != nil || !state.CancelRequested {
		t.Fatalf("state = %+v, err = %v, want CancelRequested while the request is buffered", state, err)
	}
	cancelled, err := execution.NewRuntime(store).CheckCancellation("run-1")
	if err != nil || !cancelled {
		t.Fatalf("CheckCancellation = (%v, %v), want true", cancelled, err)
	}
	if !slices.Equal(historyTypes(t, store, "run-1"), startedPrefix) {
		t.Fatalf("history = %v, want the request still buffered", historyTypes(t, store, "run-1"))
	}
}

// 去重跨 History 与缓冲区：带 requestID 的 Signal 在缓冲中重发不再写入、应答 0；flush 之后重发应答真实 ID。
// Update 在缓冲中按 GetEventsByDedupeKeys 查到 Accepted。
func TestInteractionsDedupeAcrossTheBuffer(t *testing.T) {
	store := newStoreWithRun(t, "run-1")
	bufferedRun(t, store, "run-1")
	record := func(requestID string) int64 {
		t.Helper()
		var id int64
		if err := store.RunInTx(func(tx execution.ExecutionTx) error {
			var err error
			id, err = execution.RecordSignal(tx, mustGetRun(t, store, "run-1"), "run-1", "run-1", "s", requestID, nil)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return id
	}
	if first, again := record("req-1"), record("req-1"); first != 0 || again != 0 {
		t.Fatalf("buffered signal and its resend = (%d, %d), want (0, 0)", first, again)
	}
	if err := store.RunInTx(func(tx execution.ExecutionTx) error {
		_, err := execution.AcceptUpdate(tx, mustGetRun(t, store, "run-1"), "run-1", "run-1", "u", "update-1", nil)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	accepted, err := store.GetEventsByDedupeKeys("run-1", execution.UpdateDedupeKeys("update-1"))
	if err != nil {
		t.Fatal(err)
	}
	if record, ok := execution.UpdateRecordFromEvents("update-1", accepted); !ok || record.AcceptedEventID != 0 || record.CompletedEventID != 0 {
		t.Fatalf("update record while buffered = %+v (%v), want accepted with event ID 0", record, ok)
	}
	if _, _, err := store.AppendWorkflowTaskClosed("run-1", "run-1", "run-1", history.NewWorkflowTaskTimedOutEvent(2, "timeout")); err != nil {
		t.Fatal(err)
	}
	if got := record("req-1"); got != 5 {
		t.Fatalf("resend after the flush = %d, want the flushed event 5", got)
	}
	if got := historyTypes(t, store, "run-1"); !slices.Equal(got, withPrefix(history.EventWorkflowTaskTimedOut, history.EventWorkflowSignaled, history.EventWorkflowUpdateAccepted)) {
		t.Fatalf("history = %v", got)
	}
}

// History 硬上限：缓冲事件在准入时按「已提交 + 已缓冲 + 本条」计入；超限的事实被拒绝，flush 与服务端关闭不因已缓冲的
// 事件超限。
func TestBufferedEventsCountTowardTheHistoryLimit(t *testing.T) {
	limits := history.HistoryLimits{WarningEvents: 4, WarningBytes: 1 << 19, HardEvents: 8, HardBytes: 1 << 20, ReservedCloseEvents: 2, ReservedCloseBytes: 1 << 10}
	store, err := memory.NewExecutionManagerWithHistoryLimits(limits)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.RunInTx(func(tx execution.ExecutionTx) error {
		return tx.CreateRun(execution.NewRun(execution.NewRunOptions{ID: "run-1", WorkflowID: "workflow", WorkflowType: "workflow", WorkflowConfigVersion: "v1"}))
	}); err != nil {
		t.Fatal(err)
	}
	bufferedRun(t, store, "run-1")
	// 已提交 3 条，非关闭事件的上限是 8-2=6：再缓冲 3 条，第 4 条超限。
	for range 3 {
		signalRun(t, store, "run-1")
	}
	var limitErr *history.HistoryLimitExceededError
	if _, err := store.Append("run-1", "run-1", "run-1", history.NewWorkflowSignaledEvent("s", nil)); !errors.As(err, &limitErr) {
		t.Fatalf("signal over the limit: err = %v, want HistoryLimitExceededError", err)
	}
	if err := store.RunInTx(func(tx execution.ExecutionTx) error {
		_, err := execution.Terminate(tx, mustGetRun(t, store, "run-1"), "run-1", "run-1", "limit")
		return err
	}); err != nil {
		t.Fatalf("terminate with a full buffer: %v", err)
	}
	if got := historyTypes(t, store, "run-1"); len(got) != 8 || got[3] != history.EventWorkflowTaskFailed || got[7] != history.EventWorkflowTerminated {
		t.Fatalf("history = %v, want force_close, three signals and the terminal event", got)
	}
}

// 过渡期混合布局：升级前 started 的 WFT 已有写在 History 里的事实（旧布局），之后的事实进缓冲区。非终态完成后，
// SplitBatches 把旧事实与 flush 的事实都放进下一批，顺序与 History 一致。
func TestTransitionalLayoutSplitsBothKindsOfLateFacts(t *testing.T) {
	store := newStoreWithRun(t, "run-1")
	seedStartedWorkflowTask(t, store, "run-1")
	restore := execution.SetBufferAdmissionForTest(false)
	old := signalRun(t, store, "run-1")
	restore()
	t.Cleanup(execution.SetBufferAdmissionForTest(true))
	signalRun(t, store, "run-1")
	closeEvent := history.NewWorkflowTaskCompletedEvent(2, "worker-1")
	closeEvent.WorkflowTaskCompleted.SeenThroughEventID = 3
	if err := store.RunInTx(func(tx execution.ExecutionTx) error {
		_, err := execution.CommitWorkflowTask(tx, execution.WorkflowTaskCommit{
			Run: mustGetRun(t, store, "run-1"), TreeID: "run-1", BranchID: "run-1",
			CloseEvent:    closeEvent,
			CommandEvents: []history.Event{history.NewTimerScheduledEvent("t", nil, 1000)},
			Commands:      []history.Command{{Type: history.CmdScheduleTimer, TimerID: "t", Delay: time.Second}},
			Now:           time.Now(),
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	events, err := store.GetEvents("run-1")
	if err != nil {
		t.Fatal(err)
	}
	want := withPrefix(history.EventWorkflowSignaled, history.EventWorkflowTaskCompleted, history.EventTimerScheduled, history.EventWorkflowSignaled)
	if got := historyTypes(t, store, "run-1"); !slices.Equal(got, want) {
		t.Fatalf("history = %v, want %v", got, want)
	}
	batches := executor.SplitBatches(events)
	if len(batches) != 2 || len(batches[1]) != 2 || batches[1][0].ID != old || batches[1][1].ID != 7 {
		t.Fatalf("batches = %+v, want the old-layout signal %d then the flushed signal 7 in the next batch", batches, old)
	}
	state, err := store.GetWorkflowExecutionState("run-1")
	if err != nil || !state.NeedsWorkflowTask() {
		t.Fatalf("state = %+v, err = %v, want the late facts pending", state, err)
	}
}

// Reset 搬运在事务外读 History 之后才落库的 Signal（design-decoupling 第 7 节第一条）：准入关闭时它写在 base History 的
// 读取位置之后，准入打开时它在缓冲区里、由终止 base 的 WorkflowTaskFailed(force_close) flush。两种情况新 Run 都恰好
// 收到一次。
func TestResetReappliesSignalsThatLandAfterTheRead(t *testing.T) {
	for _, admission := range []bool{false, true} {
		restore := execution.SetBufferAdmissionForTest(admission)
		store := newStoreWithRun(t, "run-base")
		for _, event := range []history.Event{
			history.NewWorkflowStartedEvent(nil, "run-base", "", "workflow", "Workflow", 0),
			history.NewWorkflowTaskScheduledEvent(0),
			history.NewWorkflowTaskStartedEvent(2, "worker-1", "", 0),
			history.NewWorkflowTaskCompletedEvent(2, "worker-1"),
			history.NewWorkflowSignaledEvent("early", nil),
			history.NewWorkflowTaskScheduledEvent(0),
			history.NewWorkflowTaskStartedEvent(6, "worker-1", "", 0),
		} {
			if _, _, err := execution.AppendEvent(store, "run-base", "run-base", "run-base", event); err != nil {
				t.Fatal(err)
			}
		}
		base := mustGetRun(t, store, "run-base")
		events, err := store.GetEvents(base.ID)
		if err != nil {
			t.Fatal(err)
		}
		point, err := execution.PlanReset(events, execution.ResetWorkflowRequest{ResetType: execution.ResetTypeEnums.FirstWorkflowTask})
		if err != nil {
			t.Fatal(err)
		}
		// 事务外读取之后到达的 Signal。
		if _, err := store.Append(base.ID, base.ID, base.ID, history.NewWorkflowSignaledEvent("late", nil)); err != nil {
			t.Fatal(err)
		}
		forked, err := store.ForkBranch(execution.ForkBranchRequest{SourceRunID: base.ID, ForkNodeID: point.NodeID, NewRunID: "run-new", NewBranchID: "run-new"})
		if err != nil {
			t.Fatal(err)
		}
		now := time.Now()
		next := execution.NewResetRun(base, "run-new", base.ID, forked.BranchToken, now)
		if err := store.RunInTx(func(tx execution.ExecutionTx) error {
			return execution.CommitResetRun(tx, execution.ResetRunCommit{
				NewRun: next, BaseRunID: base.ID, TreeID: base.ID, BranchID: "run-new",
				FailedEvent: history.NewWorkflowTaskFailedEvent(history.WorkflowTaskFailedEvent{
					ScheduledEventID: point.ScheduledEventID, StartedEventID: point.NodeID, Cause: execution.WorkflowTaskFailedCauseResetWorkflow,
				}),
				ReapplyEvents: execution.ResetReapplyEvents(events, point.NodeID, nil),
				Reapply:       execution.ResetReapplyScope{SeenThroughEventID: events[len(events)-1].ID, ResetNodeID: point.NodeID},
				Terminate:     []execution.ResetTermination{{RunID: base.ID, TreeID: base.ID, BranchID: base.ID}},
				Now:           now,
			})
		}); err != nil {
			t.Fatal(err)
		}
		resetEvents, err := store.GetEvents("run-new")
		if err != nil {
			t.Fatal(err)
		}
		var signals []string
		for _, event := range resetEvents {
			if event.WorkflowSignaled != nil {
				signals = append(signals, event.WorkflowSignaled.Name)
			}
		}
		if !slices.Equal(signals, []string{"early", "late"}) {
			t.Fatalf("admission %v: reset run signals = %v, want [early late]", admission, signals)
		}
		baseTypes := historyTypes(t, store, base.ID)
		if baseTypes[len(baseTypes)-1] != history.EventWorkflowTerminated || !slices.Contains(baseTypes, history.EventWorkflowTaskFailed) {
			t.Fatalf("admission %v: base history = %v, want force_close then WorkflowTerminated", admission, baseTypes)
		}
		restore()
	}
}

// base 在事务外读取 History 之后收到 Signal、随后自己结束（不在 Terminate 列表里）：Reset 仍补读读取位置之后的事件，
// Signal 搬到新 Run。
func TestResetReappliesSignalsOfABaseThatClosedAfterTheRead(t *testing.T) {
	store := newStoreWithRun(t, "run-base")
	for _, event := range []history.Event{
		history.NewWorkflowStartedEvent(nil, "run-base", "", "workflow", "Workflow", 0),
		history.NewWorkflowTaskScheduledEvent(0),
		history.NewWorkflowTaskStartedEvent(2, "worker-1", "", 0),
		history.NewWorkflowTaskCompletedEvent(2, "worker-1"),
	} {
		if _, _, err := execution.AppendEvent(store, "run-base", "run-base", "run-base", event); err != nil {
			t.Fatal(err)
		}
	}
	base := mustGetRun(t, store, "run-base")
	events, err := store.GetEvents(base.ID)
	if err != nil {
		t.Fatal(err)
	}
	point, err := execution.PlanReset(events, execution.ResetWorkflowRequest{ResetType: execution.ResetTypeEnums.FirstWorkflowTask})
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range []history.Event{history.NewWorkflowSignaledEvent("late", nil), history.NewWorkflowCompletedEvent(nil)} {
		if _, err := store.Append(base.ID, base.ID, base.ID, event); err != nil {
			t.Fatal(err)
		}
	}
	forked, err := store.ForkBranch(execution.ForkBranchRequest{SourceRunID: base.ID, ForkNodeID: point.NodeID, NewRunID: "run-new", NewBranchID: "run-new"})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if err := store.RunInTx(func(tx execution.ExecutionTx) error {
		return execution.CommitResetRun(tx, execution.ResetRunCommit{
			NewRun: execution.NewResetRun(base, "run-new", base.ID, forked.BranchToken, now), BaseRunID: base.ID, TreeID: base.ID, BranchID: "run-new",
			FailedEvent: history.NewWorkflowTaskFailedEvent(history.WorkflowTaskFailedEvent{
				ScheduledEventID: point.ScheduledEventID, StartedEventID: point.NodeID, Cause: execution.WorkflowTaskFailedCauseResetWorkflow,
			}),
			ReapplyEvents: execution.ResetReapplyEvents(events, point.NodeID, nil),
			Reapply:       execution.ResetReapplyScope{SeenThroughEventID: events[len(events)-1].ID, ResetNodeID: point.NodeID},
			Now:           now,
		})
	}); err != nil {
		t.Fatal(err)
	}
	resetEvents, err := store.GetEvents("run-new")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(resetEvents, func(e history.Event) bool { return e.WorkflowSignaled != nil && e.WorkflowSignaled.Name == "late" }) {
		t.Fatalf("reset run history = %+v, want the late signal reapplied", resetEvents)
	}
}
