package engine

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/program/programtest"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/clock"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/infra/memory"
	"github.com/donutnomad/tenuto/server/infra/systemclock"
)

// registerNoopType 登记一个空程序的 Workflow 类型。
func registerNoopType(t *testing.T, srv *Server, workflowType string) {
	t.Helper()
	if _, err := srv.Definitions().RegisterWorkflowInNamespace(protocol.DefaultNamespace, &program.WorkflowConfig{Type: workflowType, Program: programtest.Noop()}); err != nil {
		t.Fatal(err)
	}
}

// completeOpenWorkflowTask 用 commands 完成 runID 当前 open 的 WFT。
func completeWFTWithCommands(t *testing.T, srv *Server, mgr execution.ExecutionManager, runID string, commands ...history.Command) {
	t.Helper()
	wftID := openWorkflowTaskForTest(t, mgr, runID)
	if err := srv.HandleWorkflowTaskCompleted(srv.WorkflowTaskContext(context.Background(), runID, wftID), runID, wftID, commands, ""); err != nil {
		t.Fatal(err)
	}
}

func signalExternalCommand(externalID, workflowID, runID, signalName string) history.Command {
	return history.Command{Type: history.CmdSignalExternalWorkflow, ExternalID: externalID, TargetWorkflowID: workflowID,
		TargetRunID: runID, Name: signalName, Input: map[string]any{"from": externalID}}
}

func updateWithStartCommand(externalID, workflowID, workflowType, updateName, updateID string) history.Command {
	return history.Command{Type: history.CmdUpdateWithStartWorkflow, ExternalID: externalID, TargetWorkflowID: workflowID,
		WorkflowType: workflowType, Name: updateName, UpdateID: updateID, Input: map[string]any{"seed": 1},
		UpdateArgs: updateArgs(map[string]any{"n": 1})}
}

// externalResult 等 runID 的 History 出现一条 typ 的结果事件并返回它；结果事件恰好一条。
func externalResult(t *testing.T, mgr execution.EventStore, runID string, typ history.EventType) history.Event {
	t.Helper()
	waitForEngineEventCount(t, mgr, runID, typ, 1, 30*time.Second)
	events, err := mgr.GetEvents(runID)
	if err != nil {
		t.Fatal(err)
	}
	if got := countEngineEvents(events, typ); got != 1 {
		t.Fatalf("run %s: want exactly one %s, got %d", runID, typ, got)
	}
	for _, event := range events {
		if event.EventType() == typ {
			return event
		}
	}
	panic("unreachable")
}

// pendingUpdateIDs 是 runID 上已接受、尚未完成的 Update ID。
func pendingUpdateIDs(t *testing.T, mgr execution.EventStore, runID string) []string {
	t.Helper()
	events, err := mgr.GetEvents(runID)
	if err != nil {
		t.Fatal(err)
	}
	completed := map[string]bool{}
	for _, event := range events {
		if event.WorkflowUpdateCompleted != nil {
			completed[event.WorkflowUpdateCompleted.UpdateID] = true
		}
	}
	var ids []string
	for _, event := range events {
		if ev := event.WorkflowUpdateAccepted; ev != nil && !completed[ev.UpdateID] {
			ids = append(ids, ev.UpdateID)
		}
	}
	return ids
}

// waitAcceptedUpdate 等 workflowID 的 current Run 上接受 updateID，返回 Run ID。
func waitAcceptedUpdate(t *testing.T, mgr *memory.ExecutionManager, workflowID, updateID string) string {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if runID, err := mgr.GetCurrentRunID(protocol.DefaultNamespace, workflowID); err == nil {
			for _, id := range pendingUpdateIDs(t, mgr, runID) {
				if id == updateID {
					return runID
				}
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("workflow %s never accepted update %s", workflowID, updateID)
	return ""
}

// completeTargetUpdate 在目标 Run 上完成 updateID。
func completeTargetUpdate(t *testing.T, srv *Server, mgr execution.ExecutionManager, runID, updateName, updateID string, outcome *protocol.UpdateOutcome) {
	t.Helper()
	completeWFTWithCommands(t, srv, mgr, runID, history.Command{
		Type: history.CmdCompleteWorkflowUpdate, Name: updateName, UpdateID: updateID, UpdateOutcome: outcome,
	})
}

func updateSuccessValue(t *testing.T, event history.Event) map[string]any {
	t.Helper()
	outcome := event.ExternalWorkflowUpdateCompleted.Outcome
	if outcome == nil || outcome.Success == nil {
		t.Fatalf("update outcome is not a success: %+v", outcome)
	}
	var out map[string]any
	if err := json.Unmarshal(outcome.Success.Data, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

// SignalExternalWorkflow 投递到运行中的目标：目标收到一条 Signal，调用方得到 ExternalWorkflowSignaled 并调度 WFT；扫描器重做
// 动作不重复投递。
func TestSignalExternalWorkflowDelivers(t *testing.T) {
	t.Parallel()
	srv, mgr := newServerForTest(t)
	targetRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-signal-target", Program: programtest.Noop()})
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-signal-caller", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, callerRunID, signalExternalCommand("#ext1", "ext-signal-target", "", "go"))

	result := externalResult(t, mgr, callerRunID, history.EventExternalWorkflowSignaled)
	if got := result.ExternalWorkflowSignaled; got.ExternalID != "#ext1" || got.RunID != targetRunID {
		t.Fatalf("signaled event = %+v", got)
	}
	waitForEngineEventCount(t, mgr, targetRunID, history.EventWorkflowSignaled, 1, 30*time.Second)
	if openWorkflowTaskForTest(t, mgr, callerRunID) == 0 {
		t.Fatal("caller has no workflow task after the result")
	}
	// 再做一次动作（扫描器、另一个副本）：目标与调用方都不多出事件。
	key := execution.ExternalIntentKey(callerRunID, execution.RunTaskExternalSignal, result.ExternalWorkflowSignaled.ScheduledEventID)
	if _, err := srv.runExternalTask(context.Background(), &execution.RunTask{RunTaskKey: key, Namespace: protocol.DefaultNamespace}); err != nil {
		t.Fatal(err)
	}
	targetEvents, _ := mgr.GetEvents(targetRunID)
	if got := countEngineEvents(targetEvents, history.EventWorkflowSignaled); got != 1 {
		t.Fatalf("target signals = %d, want 1", got)
	}
	externalResult(t, mgr, callerRunID, history.EventExternalWorkflowSignaled)
}

// 目标不存在、目标已结束：调用方得到 SignalExternalWorkflowFailed，Failure.Type 区分两种情况。
func TestSignalExternalWorkflowTargetMissingOrClosed(t *testing.T) {
	t.Parallel()
	srv, mgr := newServerForTest(t)
	closedRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-signal-closed", Program: programtest.Noop()})
	if err := srv.completeWorkflow(closedRunID, nil); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, workflowID, runID, wantType string
	}{
		{"missing workflow", "ext-signal-nobody", "", protocol.ExternalFailureTypeNotFound},
		{"missing run", "ext-signal-closed", "no-such-run", protocol.ExternalFailureTypeNotFound},
		{"closed current run", "ext-signal-closed", "", protocol.ExternalFailureTypeClosed},
		{"closed run by id", "ext-signal-closed", closedRunID, protocol.ExternalFailureTypeClosed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-signal-caller-" + tc.name, Program: programtest.Noop()})
			completeWFTWithCommands(t, srv, mgr, callerRunID, signalExternalCommand("#ext1", tc.workflowID, tc.runID, "go"))
			failed := externalResult(t, mgr, callerRunID, history.EventSignalExternalWorkflowFailed).SignalExternalWorkflowFailed
			if failed.Failure == nil || failed.Failure.Type != tc.wantType || !failed.Failure.NonRetryable {
				t.Fatalf("failure = %+v, want type %s", failed.Failure, tc.wantType)
			}
		})
	}
}

// 命令属性不合法（目标为空）：这次 WFT 失败，cause 为 bad_external_workflow_attributes，不写 Initiated。
func TestSignalExternalWorkflowBadAttributes(t *testing.T) {
	t.Parallel()
	srv, mgr := newServerForTest(t)
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-signal-bad", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, callerRunID, signalExternalCommand("#ext1", "", "", "go"))
	events, _ := mgr.GetEvents(callerRunID)
	if countEngineEvents(events, history.EventSignalExternalWorkflowInitiated) != 0 {
		t.Fatal("bad command was recorded")
	}
	var cause string
	for _, event := range events {
		if event.WorkflowTaskFailed != nil {
			cause = event.WorkflowTaskFailed.Cause
		}
	}
	if cause != execution.WorkflowTaskFailedCauseBadExternalWorkflowAttributes {
		t.Fatalf("workflow task failure cause = %q", cause)
	}
}

// 不认识的命令类型（例如更新的 SDK 发出的新命令落到旧 Server）：这次 WFT 以 bad_command_type 失败、按退避重试，
// 同批的其他命令也不落库，Run 仍在运行。修复前提交在 WorkflowTaskActions 处报错回滚，不记录原因，WFT 等超时重做。
func TestUnknownCommandTypeFailsWorkflowTask(t *testing.T) {
	t.Parallel()
	srv, mgr := newServerForTest(t)
	runID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "unknown-command", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, runID,
		history.Command{Type: history.CmdScheduleTimer, TimerID: "t1", Delay: time.Hour},
		history.Command{Type: "SomeFutureCommand"})
	events, _ := mgr.GetEvents(runID)
	if countEngineEvents(events, history.EventTimerScheduled) != 0 || countEngineEvents(events, history.EventWorkflowTaskCompleted) != 0 {
		t.Fatal("workflow task with an unknown command was committed")
	}
	var cause string
	for _, event := range events {
		if event.WorkflowTaskFailed != nil {
			cause = event.WorkflowTaskFailed.Cause
		}
	}
	if cause != execution.WorkflowTaskFailedCauseBadCommandType {
		t.Fatalf("workflow task failure cause = %q", cause)
	}
	run, err := mgr.Get(runID)
	if err != nil || run.Status != history.StatusRunning {
		t.Fatalf("run = %+v, %v; want running", run, err)
	}
}

// UpdateWithStartWorkflow 启动新 Run 并接受 Update；handler 完成后调用方得到结果。
func TestUpdateWithStartWorkflowStartsNewRun(t *testing.T) {
	t.Parallel()
	srv, mgr := newServerForTest(t)
	registerNoopType(t, srv, "ext-entity")
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-uws-caller", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, callerRunID, updateWithStartCommand("#ext1", "entity-1", "ext-entity", "acquire", ""))

	updateID := execution.ExternalUpdateID(callerRunID, "#ext1")
	targetRunID := waitAcceptedUpdate(t, mgr, "entity-1", updateID)
	started, _ := countStartedEvents(t, srv, targetRunID)
	if started != 1 {
		t.Fatalf("target started events = %d", started)
	}
	completeTargetUpdate(t, srv, mgr, targetRunID, "acquire", updateID, updateSuccessOutcome(t, map[string]any{"slot": 7}))

	event := externalResult(t, mgr, callerRunID, history.EventExternalWorkflowUpdateCompleted)
	if got := event.ExternalWorkflowUpdateCompleted.RunID; got != targetRunID {
		t.Fatalf("result run = %s, want %s", got, targetRunID)
	}
	if out := updateSuccessValue(t, event); out["slot"] != float64(7) {
		t.Fatalf("result = %v", out)
	}
}

// 目标已在运行：UpdateWithStartWorkflow 复用这个 Run，不再启动。
func TestUpdateWithStartWorkflowReusesRunningRun(t *testing.T) {
	t.Parallel()
	srv, mgr := newServerForTest(t)
	targetRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-entity-running", Program: programtest.Noop()})
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-uws-caller-2", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, callerRunID,
		updateWithStartCommand("#ext1", "ext-entity-running", "ext-entity-running", "acquire", "fixed-id"))

	if got := waitAcceptedUpdate(t, mgr, "ext-entity-running", "fixed-id"); got != targetRunID {
		t.Fatalf("update accepted on run %s, want running run %s", got, targetRunID)
	}
	if started, _ := countStartedEvents(t, srv, targetRunID); started != 1 {
		t.Fatalf("target started events = %d", started)
	}
	completeTargetUpdate(t, srv, mgr, targetRunID, "acquire", "fixed-id", updateSuccessOutcome(t, map[string]any{"ok": true}))
	externalResult(t, mgr, callerRunID, history.EventExternalWorkflowUpdateCompleted)
}

// 多个调用方用同一个 UpdateID：目标只接受一次 Update，完成后每个调用方都得到同一个结果。
func TestUpdateWithStartWorkflowSharedUpdateManyCallers(t *testing.T) {
	t.Parallel()
	srv, mgr := newServerForTest(t)
	registerNoopType(t, srv, "ext-entity-shared")
	callers := make([]string, 3)
	for i := range callers {
		callers[i] = startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-uws-shared-caller-" + string(rune('a'+i)), Program: programtest.Noop()})
		completeWFTWithCommands(t, srv, mgr, callers[i], updateWithStartCommand("#ext1", "entity-shared", "ext-entity-shared", "acquire", "shared"))
	}
	targetRunID := waitAcceptedUpdate(t, mgr, "entity-shared", "shared")
	// 等三个调用方的动作都到达目标（同一个 UpdateID 去重，只接受一次）。
	time.Sleep(50 * time.Millisecond)
	_, accepted := countStartedEvents(t, srv, targetRunID)
	if accepted != 1 {
		t.Fatalf("target accepted %d updates, want 1", accepted)
	}
	completeTargetUpdate(t, srv, mgr, targetRunID, "acquire", "shared", updateSuccessOutcome(t, map[string]any{"winner": "shared"}))
	for _, caller := range callers {
		event := externalResult(t, mgr, caller, history.EventExternalWorkflowUpdateCompleted)
		if out := updateSuccessValue(t, event); out["winner"] != "shared" {
			t.Fatalf("caller %s result = %v", caller, out)
		}
	}
}

// handler 失败：调用方得到带 Failure 的结果；validator 拒绝（目标类型不符）同样写回失败。
func TestUpdateWithStartWorkflowFailures(t *testing.T) {
	t.Parallel()
	srv, mgr := newServerForTest(t)
	registerNoopType(t, srv, "ext-entity-fail")
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-uws-fail-caller", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, callerRunID,
		updateWithStartCommand("#ext1", "entity-fail", "ext-entity-fail", "acquire", "fail-id"),
		updateWithStartCommand("#ext2", "entity-fail", "other-type", "acquire", "mismatch-id"),
		updateWithStartCommand("#ext3", "entity-unregistered", "no-such-type", "acquire", "unregistered-id"))
	targetRunID := waitAcceptedUpdate(t, mgr, "entity-fail", "fail-id")
	completeTargetUpdate(t, srv, mgr, targetRunID, "acquire", "fail-id", &protocol.UpdateOutcome{
		Failure: &protocol.Failure{Message: "no slot", Type: "NoSlot", NonRetryable: true},
	})
	waitForEngineEventCount(t, mgr, callerRunID, history.EventExternalWorkflowUpdateCompleted, 3, 30*time.Second)
	events, _ := mgr.GetEvents(callerRunID)
	failures := map[string]string{}
	for _, event := range events {
		if ev := event.ExternalWorkflowUpdateCompleted; ev != nil {
			if ev.Outcome == nil || ev.Outcome.Failure == nil {
				t.Fatalf("%s: outcome %+v is not a failure", ev.ExternalID, ev.Outcome)
			}
			failures[ev.ExternalID] = ev.Outcome.Failure.Type
		}
	}
	want := map[string]string{"#ext1": "NoSlot", "#ext2": protocol.ExternalFailureTypeRejected, "#ext3": protocol.ExternalFailureTypeRejected}
	for id, typ := range want {
		if failures[id] != typ {
			t.Fatalf("failures = %v, want %v", failures, want)
		}
	}
}

// Server 重启：等待 goroutine 随旧 Server 退出；新 Server 的扫描器在行到期时恢复等待，Update 完成后结果仍写回调用方。
func TestUpdateWithStartWorkflowResultAfterServerRestart(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	mgr := memory.NewExecutionManager()
	srv, clk := newFakeClockServer(mgr, newTestTaskQueue(), newTestTaskQueue())
	entity := &program.WorkflowConfig{Type: "ext-entity-restart", Program: programtest.Noop()}
	caller := &program.WorkflowConfig{Type: "ext-uws-restart-caller", Program: programtest.Noop()}
	registerNoopType(t, srv, entity.Type)
	callerRunID := startReconcileTestRun(t, srv, caller)
	completeWFTWithCommands(t, srv, mgr, callerRunID, updateWithStartCommand("#ext1", "entity-restart", entity.Type, "acquire", "restart-id"))
	targetRunID := waitAcceptedUpdate(t, mgr, "entity-restart", "restart-id")
	srv.Stop()

	restarted := assembleServerWithClock(mgr, newTestTaskQueue(), newTestTaskQueue(), clk)
	t.Cleanup(restarted.Stop)
	completeTargetUpdate(t, restarted, mgr, targetRunID, "acquire", "restart-id", updateSuccessOutcome(t, map[string]any{"slot": 1}))
	events, _ := mgr.GetEvents(callerRunID)
	if countEngineEvents(events, history.EventExternalWorkflowUpdateCompleted) != 0 {
		t.Fatal("result written before the restarted server picked the intent up")
	}
	clk.Advance(2 * time.Minute)
	if _, err := restarted.ScanDue(ctx); err != nil {
		t.Fatal(err)
	}
	event := externalResult(t, mgr, callerRunID, history.EventExternalWorkflowUpdateCompleted)
	if out := updateSuccessValue(t, event); out["slot"] != float64(1) {
		t.Fatalf("result = %v", out)
	}
	tasks, err := mgr.ListDueRunTasks(clk.Now().Add(time.Hour), 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, task := range tasks {
		if execution.IsExternalRunTask(task.Kind) {
			t.Fatalf("external intent %+v left behind", task.RunTaskKey)
		}
	}
}

// 调用方结束后才完成的 Update：结果不再写回，行被删除，目标不受影响。
func TestUpdateWithStartWorkflowCallerClosedFirst(t *testing.T) {
	t.Parallel()
	srv, mgr := newServerForTest(t)
	registerNoopType(t, srv, "ext-entity-orphan")
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-uws-orphan-caller", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, callerRunID, updateWithStartCommand("#ext1", "entity-orphan", "ext-entity-orphan", "acquire", "orphan-id"))
	targetRunID := waitAcceptedUpdate(t, mgr, "entity-orphan", "orphan-id")
	if err := srv.completeWorkflow(callerRunID, nil); err != nil {
		t.Fatal(err)
	}
	completeTargetUpdate(t, srv, mgr, targetRunID, "acquire", "orphan-id", updateSuccessOutcome(t, map[string]any{"ok": true}))
	time.Sleep(50 * time.Millisecond)
	events, _ := mgr.GetEvents(callerRunID)
	if countEngineEvents(events, history.EventExternalWorkflowUpdateCompleted) != 0 {
		t.Fatal("result written to a closed caller")
	}
	if status, _ := srv.GetRunStatus(targetRunID); status != history.StatusRunning {
		t.Fatalf("target status = %s", status)
	}
}

// reset 到外部操作尚未完成的位置被拒绝：新 Run 没有投递意图，结果不会写回。
func TestResetRejectsPendingExternalOperation(t *testing.T) {
	t.Parallel()
	events := []history.Event{
		{ID: 5, SignalExternalWorkflowInitiated: &history.SignalExternalWorkflowInitiatedEvent{ExternalID: "#ext1", WorkflowID: "w", SignalName: "s"}},
		{ID: 8, ExternalWorkflowSignaled: &history.ExternalWorkflowSignaledEvent{ExternalID: "#ext1", ScheduledEventID: 5}},
	}
	if err := execution.CheckPendingExternalOperations(events, 6); err == nil {
		t.Fatal("reset inside a pending external signal was accepted")
	}
	if err := execution.CheckPendingExternalOperations(events, 9); err != nil {
		t.Fatalf("reset after the result: %v", err)
	}
}

// Handler 完成前目标 Run 结束：调用方得到 AcceptedUpdateCompletedWorkflow。
func TestUpdateWithStartWorkflowTargetClosedBeforeCompletion(t *testing.T) {
	t.Parallel()
	srv, mgr := newServerForTest(t)
	registerNoopType(t, srv, "ext-entity-closing")
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-uws-closing-caller", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, callerRunID, updateWithStartCommand("#ext1", "entity-closing", "ext-entity-closing", "acquire", "closing-id"))
	targetRunID := waitAcceptedUpdate(t, mgr, "entity-closing", "closing-id")
	if err := srv.TerminateWorkflow(context.Background(), protocol.DefaultNamespace, "entity-closing", targetRunID, "test"); err != nil {
		t.Fatal(err)
	}
	outcome := externalResult(t, mgr, callerRunID, history.EventExternalWorkflowUpdateCompleted).ExternalWorkflowUpdateCompleted.Outcome
	if outcome == nil || outcome.Failure == nil || outcome.Failure.Type != "AcceptedUpdateCompletedWorkflow" {
		t.Fatalf("outcome = %+v", outcome)
	}
}

// waitExternalTargetBound 等调用方 Run 上唯一一次外部 Workflow 操作在 execution state 里绑定 targetRunID。
func waitExternalTargetBound(t *testing.T, mgr execution.ExecutionManager, callerRunID, targetRunID string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		state, err := mgr.GetWorkflowExecutionState(callerRunID)
		if err != nil {
			t.Fatal(err)
		}
		for id, wait := range state.OpenWaits {
			if (wait.Type == execution.WaitingExternalSignal || wait.Type == execution.WaitingExternalUpdate) &&
				execution.ExternalTargetRunID(state, id) == targetRunID {
				return
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("caller %s never bound its external operation to run %s", callerRunID, targetRunID)
}

// Update 在 run1 上被接受后等待 goroutine 丢失（Server 重启），run1 结束、另一个调用方的 Update-With-Start 启动了 run2：
// 扫描器只在 run1 上取结果，调用方得到 AcceptedUpdateCompletedWorkflow，run2 上不会再接受、再执行这个 Update。
func TestUpdateWithStartWorkflowRecoveryStaysOnAcceptingRun(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	mgr := memory.NewExecutionManager()
	srv, clk := newFakeClockServer(mgr, newTestTaskQueue(), newTestTaskQueue())
	const entityType, entityID = "ext-entity-rerun", "entity-rerun"
	registerNoopType(t, srv, entityType)
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-uws-rerun-caller", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, callerRunID, updateWithStartCommand("#ext1", entityID, entityType, "acquire", "caller-id"))
	run1 := waitAcceptedUpdate(t, mgr, entityID, "caller-id")
	waitExternalTargetBound(t, mgr, callerRunID, run1)
	srv.Stop()

	restarted := assembleServerWithClock(mgr, newTestTaskQueue(), newTestTaskQueue(), clk)
	t.Cleanup(restarted.Stop)
	if err := restarted.TerminateWorkflow(ctx, protocol.DefaultNamespace, entityID, run1, "test"); err != nil {
		t.Fatal(err)
	}
	run2, _, err := restarted.UpdateWithStart(ctx, protocol.DefaultNamespace, entityType, entityID, nil,
		"acquire", "client-id", updateArgs(map[string]any{"n": 2}), protocol.UpdateWaitStageEnums.Accepted)
	if err != nil || run2 == run1 {
		t.Fatalf("client update-with-start run=%s err=%v, want a new run", run2, err)
	}
	clk.Advance(2 * time.Minute)
	if _, err := restarted.ScanDue(ctx); err != nil {
		t.Fatal(err)
	}
	result := externalResult(t, mgr, callerRunID, history.EventExternalWorkflowUpdateCompleted).ExternalWorkflowUpdateCompleted
	if result.RunID != run1 || result.Outcome == nil || result.Outcome.Failure == nil || result.Outcome.Failure.Type != "AcceptedUpdateCompletedWorkflow" {
		t.Fatalf("result = %+v outcome=%+v, want AcceptedUpdateCompletedWorkflow from %s", result, result.Outcome, run1)
	}
	if ids := pendingUpdateIDs(t, mgr, run2); len(ids) != 1 || ids[0] != "client-id" {
		t.Fatalf("run2 pending updates = %v, want only client-id", ids)
	}
}

// Signal 已写入 run1、调用方写回结果失败，之后 run1 结束、run2 成为 current：重试认出 run1 已记下这个 Signal，调用方得到
// ExternalWorkflowSignaled（RunID 为 run1），不报 ExternalWorkflowClosed，也不再投给 run2。
func TestSignalExternalWorkflowRetryAfterTargetClosed(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	mgr := &failingEventManager{ExecutionManager: memory.NewExecutionManager()}
	srv, clk := newFakeClockServer(mgr, newTestTaskQueue(), newTestTaskQueue())
	t.Cleanup(srv.Stop)
	target := &program.WorkflowConfig{Type: "ext-signal-retry-target", Program: programtest.Noop()}
	run1 := startReconcileTestRun(t, srv, target)
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-signal-retry-caller", Program: programtest.Noop()})

	mgr.failOn(history.EventExternalWorkflowSignaled)
	completeWFTWithCommands(t, srv, mgr, callerRunID, signalExternalCommand("#ext1", target.Type, "", "go"))
	waitForEngineEventCount(t, mgr, run1, history.EventWorkflowSignaled, 1, 30*time.Second)
	waitExternalTargetBound(t, mgr, callerRunID, run1)
	if err := srv.completeWorkflow(run1, nil); err != nil {
		t.Fatal(err)
	}
	run2 := startReconcileTestRun(t, srv, target)
	if run2 == run1 {
		t.Fatal("no new current run")
	}
	events, _ := mgr.GetEvents(callerRunID)
	if countEngineEvents(events, history.EventExternalWorkflowSignaled) != 0 {
		t.Fatal("result written while its append was failing")
	}
	mgr.failOn("")

	clk.Advance(time.Minute)
	if _, err := srv.ScanDue(ctx); err != nil {
		t.Fatal(err)
	}
	if got := externalResult(t, mgr, callerRunID, history.EventExternalWorkflowSignaled).ExternalWorkflowSignaled; got.RunID != run1 {
		t.Fatalf("signaled event = %+v, want run %s", got, run1)
	}
	events, _ = mgr.GetEvents(callerRunID)
	if countEngineEvents(events, history.EventSignalExternalWorkflowFailed) != 0 {
		t.Fatal("delivered signal reported as failed")
	}
	run2Events, _ := mgr.GetEvents(run2)
	if got := countEngineEvents(run2Events, history.EventWorkflowSignaled); got != 0 {
		t.Fatalf("run2 signals = %d, want 0", got)
	}
}

// bindRaceManager 在调用方的外部操作读过 Initiated 事件之后的第一个事务（绑定目标 Run 的事务）之前执行一次 hook，模拟
// 目标 Run 在解析与投递之间结束。
type bindRaceManager struct {
	execution.ExecutionManager
	callerRunID atomic.Value // string
	seen, armed atomic.Bool
	hook        func()
}

func (m *bindRaceManager) GetEventsRange(runID string, after, through int64) ([]history.Event, error) {
	if caller, _ := m.callerRunID.Load().(string); caller == runID {
		m.seen.Store(true)
	}
	return m.ExecutionManager.GetEventsRange(runID, after, through)
}

func (m *bindRaceManager) RunInTx(fn func(tx execution.ExecutionTx) error) error {
	if m.seen.Load() && m.armed.CompareAndSwap(true, false) {
		m.hook()
	}
	return m.ExecutionManager.RunInTx(fn)
}

// signalAtBindRace 让调用方向 target 发一个 Signal（runID 为空时按 Workflow ID 寻址），在绑定事务之前执行 hook；返回调用方。
func signalAtBindRace(t *testing.T, srv *Server, mgr *bindRaceManager, target *program.WorkflowConfig, runID string, hook func()) string {
	t.Helper()
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: target.Type + "-caller", Program: programtest.Noop()})
	mgr.hook = hook
	mgr.callerRunID.Store(callerRunID)
	mgr.armed.Store(true)
	completeWFTWithCommands(t, srv, mgr, callerRunID, signalExternalCommand("#ext1", target.Type, runID, "go"))
	return callerRunID
}

// 按 Workflow ID 寻址的 Signal 解析到 run1 之后、投递之前 run1 结束、run2 启动：重新解析并绑定 run2，投给 run2，调用方
// 得到 ExternalWorkflowSignaled（RunID 为 run2）。
func TestSignalExternalWorkflowRebindsWhenTargetClosesBeforeDelivery(t *testing.T) {
	t.Parallel()
	mgr := &bindRaceManager{ExecutionManager: memory.NewExecutionManager()}
	srv, _ := newFakeClockServer(mgr, newTestTaskQueue(), newTestTaskQueue())
	t.Cleanup(srv.Stop)
	target := &program.WorkflowConfig{Type: "ext-signal-rebind-target", Program: programtest.Noop()}
	run1 := startReconcileTestRun(t, srv, target)
	var run2 atomic.Value
	callerRunID := signalAtBindRace(t, srv, mgr, target, "", func() {
		if err := srv.completeWorkflow(run1, nil); err != nil {
			t.Error(err)
		}
		run2.Store(startReconcileTestRun(t, srv, target))
	})

	got := externalResult(t, mgr, callerRunID, history.EventExternalWorkflowSignaled).ExternalWorkflowSignaled
	run2ID, _ := run2.Load().(string)
	if run2ID == "" || run2ID == run1 || got.RunID != run2ID {
		t.Fatalf("signaled event = %+v, want run2 %q (run1 %s)", got, run2ID, run1)
	}
	waitForEngineEventCount(t, mgr, run2ID, history.EventWorkflowSignaled, 1, 30*time.Second)
	events, _ := mgr.GetEvents(callerRunID)
	if countEngineEvents(events, history.EventSignalExternalWorkflowFailed) != 0 {
		t.Fatal("signal reported as failed although run2 is running")
	}
	run1Events, _ := mgr.GetEvents(run1)
	if got := countEngineEvents(run1Events, history.EventWorkflowSignaled); got != 0 {
		t.Fatalf("run1 signals = %d, want 0", got)
	}
}

// 指定 Run ID 的 Signal 在投递之前目标 Run 结束：调用方得到 ExternalWorkflowClosed。
func TestSignalExternalWorkflowExplicitRunClosesBeforeDelivery(t *testing.T) {
	t.Parallel()
	mgr := &bindRaceManager{ExecutionManager: memory.NewExecutionManager()}
	srv, _ := newFakeClockServer(mgr, newTestTaskQueue(), newTestTaskQueue())
	t.Cleanup(srv.Stop)
	target := &program.WorkflowConfig{Type: "ext-signal-explicit-target", Program: programtest.Noop()}
	run1 := startReconcileTestRun(t, srv, target)
	callerRunID := signalAtBindRace(t, srv, mgr, target, run1, func() {
		if err := srv.completeWorkflow(run1, nil); err != nil {
			t.Error(err)
		}
	})

	failed := externalResult(t, mgr, callerRunID, history.EventSignalExternalWorkflowFailed).SignalExternalWorkflowFailed
	if failed.Failure == nil || failed.Failure.Type != protocol.ExternalFailureTypeClosed || failed.RunID != run1 {
		t.Fatalf("failed event = %+v failure=%+v, want %s on %s", failed, failed.Failure, protocol.ExternalFailureTypeClosed, run1)
	}
}

// 两个执行者：快路径把 Signal 投给 run1 并绑定、写回结果失败；扫描器在快路径绑定之前读到没有绑定的快照，run1 结束、
// run2 启动之后才执行。扫描器的绑定按它读到的旧值比较失败，改认 run1 上已投递：两个 Run 合计一条 Signal，调用方得到
// ExternalWorkflowSignaled（RunID 为 run1）。
func TestSignalExternalWorkflowConcurrentExecutorsDeliverOnce(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	mgr := &failingEventManager{ExecutionManager: memory.NewExecutionManager()}
	srv, _ := newFakeClockServer(mgr, newTestTaskQueue(), newTestTaskQueue())
	t.Cleanup(srv.Stop)
	target := &program.WorkflowConfig{Type: "ext-signal-concurrent-target", Program: programtest.Noop()}
	run1 := startReconcileTestRun(t, srv, target)
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-signal-concurrent-caller", Program: programtest.Noop()})

	mgr.failOn(history.EventExternalWorkflowSignaled)
	completeWFTWithCommands(t, srv, mgr, callerRunID, signalExternalCommand("#ext1", target.Type, "", "go"))
	waitForEngineEventCount(t, mgr, run1, history.EventWorkflowSignaled, 1, 30*time.Second)
	waitExternalTargetBound(t, mgr, callerRunID, run1)
	if err := srv.completeWorkflow(run1, nil); err != nil {
		t.Fatal(err)
	}
	run2 := startReconcileTestRun(t, srv, target)
	mgr.failOn("")

	events, _ := mgr.GetEvents(callerRunID)
	var initiated history.Event
	for _, event := range events {
		if event.SignalExternalWorkflowInitiated != nil {
			initiated = event
		}
	}
	task := &execution.RunTask{RunTaskKey: execution.ExternalIntentKey(callerRunID, execution.RunTaskExternalSignal, initiated.ID), Namespace: protocol.DefaultNamespace}
	// 扫描器的快照早于快路径的绑定：它看到的绑定为空。
	if err := srv.signalExternal(ctx, task, initiated, ""); err != nil {
		t.Fatal(err)
	}
	if got := externalResult(t, mgr, callerRunID, history.EventExternalWorkflowSignaled).ExternalWorkflowSignaled; got.RunID != run1 {
		t.Fatalf("signaled event = %+v, want run %s", got, run1)
	}
	run2Events, _ := mgr.GetEvents(run2)
	if got := countEngineEvents(run2Events, history.EventWorkflowSignaled); got != 0 {
		t.Fatalf("run2 signals = %d, want 0 (already delivered to run1)", got)
	}
}

// Update 已在 run1 上被接受，run1 结束、客户端启动 run2 之后，又有执行者对 Workflow ID 执行 Update-With-Start：
//   - stale snapshot：另一个执行者的快照早于绑定（看到的绑定为空）；
//   - unbound：调用方 state 上没有绑定（接受后、绑定提交前进程退出，绑定事务出错）。
//
// 执行者按操作记录找到 run1：run2 不接受、不执行它，绑定不改成 run2，调用方得到 run1 的 AcceptedUpdateCompletedWorkflow。
func TestUpdateWithStartWorkflowExecutesOnceAcrossRuns(t *testing.T) {
	t.Parallel()
	for _, staleSnapshot := range []bool{true, false} {
		name := map[bool]string{true: "stale snapshot", false: "unbound"}[staleSnapshot]
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			store := memory.NewExecutionManager()
			mgr := &failingEventManager{ExecutionManager: store}
			srv := assembleServer(mgr, newTestTaskQueue(), newTestTaskQueue())
			t.Cleanup(srv.Stop)
			const entityType, entityID = "ext-entity-once", "entity-once"
			registerNoopType(t, srv, entityType)
			callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-uws-once-caller", Program: programtest.Noop()})
			completeWFTWithCommands(t, srv, mgr, callerRunID, updateWithStartCommand("#ext1", entityID, entityType, "acquire", "caller-id"))
			run1 := waitAcceptedUpdate(t, store, entityID, "caller-id")
			waitExternalTargetBound(t, mgr, callerRunID, run1)
			// 结果写不进去：绑定一直留在调用方 state 上，可以在执行者之后检查。
			mgr.failOn(history.EventExternalWorkflowUpdateCompleted)
			if err := srv.TerminateWorkflow(ctx, protocol.DefaultNamespace, entityID, run1, "test"); err != nil {
				t.Fatal(err)
			}
			run2, _, err := srv.UpdateWithStart(ctx, protocol.DefaultNamespace, entityType, entityID, nil,
				"acquire", "client-id", updateArgs(map[string]any{"n": 2}), protocol.UpdateWaitStageEnums.Accepted)
			if err != nil || run2 == run1 {
				t.Fatalf("client update-with-start run=%s err=%v, want a new run", run2, err)
			}

			events, _ := mgr.GetEvents(callerRunID)
			var initiated history.Event
			for _, event := range events {
				if event.ExternalWorkflowUpdateInitiated != nil {
					initiated = event
				}
			}
			task := &execution.RunTask{RunTaskKey: execution.ExternalIntentKey(callerRunID, execution.RunTaskExternalUpdate, initiated.ID), Namespace: protocol.DefaultNamespace}
			if staleSnapshot {
				_, _ = srv.updateExternal(ctx, task, initiated, "") // 写回结果失败（failOn）
			} else {
				if err := mgr.RunInTx(func(tx execution.ExecutionTx) error {
					return tx.SetExternalTargetRunID(callerRunID, initiated.ID, "")
				}); err != nil {
					t.Fatal(err)
				}
				_, _ = srv.runExternalTask(ctx, task)
			}
			state, err := mgr.GetWorkflowExecutionState(callerRunID)
			if err != nil {
				t.Fatal(err)
			}
			// run1 上的 Update 已完成（终止时）：没有绑定的执行者直接写回结果（这里写回失败），不再绑定。
			if got := execution.ExternalTargetRunID(state, initiated.ID); got == run2 {
				t.Fatalf("binding = %q, want the accepting run %s", got, run1)
			}
			run2Events, _ := mgr.GetEvents(run2)
			if got := countEngineEvents(run2Events, history.EventWorkflowUpdateAccepted); got != 1 {
				t.Fatalf("run2 accepted updates = %d (pending %v), want only client-id", got, pendingUpdateIDs(t, mgr, run2))
			}

			mgr.failOn("")
			if _, err := srv.runExternalTask(ctx, task); err != nil {
				t.Fatal(err)
			}
			result := externalResult(t, mgr, callerRunID, history.EventExternalWorkflowUpdateCompleted).ExternalWorkflowUpdateCompleted
			if result.RunID != run1 || result.Outcome == nil || result.Outcome.Failure == nil || result.Outcome.Failure.Type != "AcceptedUpdateCompletedWorkflow" {
				t.Fatalf("result = %+v outcome=%+v, want AcceptedUpdateCompletedWorkflow from %s", result, result.Outcome, run1)
			}
		})
	}
}

// updateRaceManager 在执行者按 UpdateID 查过目标之后的第一个事务之前执行一次 hook，模拟执行者在查询与写入之间停顿。
type updateRaceManager struct {
	execution.ExecutionManager
	updateKey   string
	seen, armed atomic.Bool
	hook        func()
}

func (m *updateRaceManager) GetEventsByDedupeKeys(runID string, keys []string) ([]history.Event, error) {
	if m.armed.Load() && len(keys) > 0 && keys[0] == m.updateKey {
		m.seen.Store(true)
	}
	return m.ExecutionManager.GetEventsByDedupeKeys(runID, keys)
}

func (m *updateRaceManager) RunInTx(fn func(tx execution.ExecutionTx) error) error {
	if m.seen.Load() && m.armed.CompareAndSwap(true, false) {
		m.hook()
	}
	return m.ExecutionManager.RunInTx(fn)
}

// 执行者点读过操作记录、写入之前停顿：另一个副本上的执行者在这期间让 run1 接受这次 Update 并记下，run1 结束、run2 启动。
// 停顿的执行者在 run2 上接受时撞上记录、事务回滚，改在 run1 上取结果：Update 合计只被接受一次，调用方得到 run1 的结果。
func TestUpdateWithStartWorkflowPausedExecutorExecutesOnce(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := memory.NewExecutionManager()
	mgr := &updateRaceManager{ExecutionManager: store, updateKey: execution.UpdateDedupeKeys("caller-id")[0]}
	srv := assembleServer(mgr, newTestTaskQueue(), newTestTaskQueue())
	t.Cleanup(srv.Stop)
	other := assembleServer(store, newTestTaskQueue(), newTestTaskQueue()) // 另一个副本：自己的进程内锁
	t.Cleanup(other.Stop)
	const entityType, entityID = "ext-entity-paused", "entity-paused"
	registerNoopType(t, srv, entityType)
	registerNoopType(t, other, entityType)
	run1, _, err := srv.UpdateWithStart(ctx, protocol.DefaultNamespace, entityType, entityID, nil,
		"warmup", "warmup-id", updateArgs(map[string]any{"n": 0}), protocol.UpdateWaitStageEnums.Accepted)
	if err != nil {
		t.Fatal(err)
	}
	var run2 atomic.Value
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-uws-paused-caller", Program: programtest.Noop()})
	mgr.hook = func() {
		// 另一个副本上的执行者执行同一次操作：在 run1 上接受并绑定。
		events, _ := store.GetEvents(callerRunID)
		var initiated history.Event
		for _, event := range events {
			if event.ExternalWorkflowUpdateInitiated != nil {
				initiated = event
			}
		}
		task := &execution.RunTask{RunTaskKey: execution.ExternalIntentKey(callerRunID, execution.RunTaskExternalUpdate, initiated.ID), Namespace: protocol.DefaultNamespace}
		if _, err := other.updateExternal(ctx, task, initiated, ""); err != nil {
			t.Error(err)
		}
		if err := other.TerminateWorkflow(ctx, protocol.DefaultNamespace, entityID, run1, "test"); err != nil {
			t.Error(err)
		}
		id, _, err := other.UpdateWithStart(ctx, protocol.DefaultNamespace, entityType, entityID, nil,
			"acquire", "client-id", updateArgs(map[string]any{"n": 2}), protocol.UpdateWaitStageEnums.Accepted)
		if err != nil {
			t.Error(err)
		}
		run2.Store(id)
	}
	mgr.armed.Store(true)
	completeWFTWithCommands(t, srv, mgr, callerRunID, updateWithStartCommand("#ext1", entityID, entityType, "acquire", "caller-id"))

	result := externalResult(t, mgr, callerRunID, history.EventExternalWorkflowUpdateCompleted).ExternalWorkflowUpdateCompleted
	// 另一个副本的等待 goroutine 可能在 hook 返回之前写回结果（run1 终止时）：等 hook 做完再检查 run2。
	deadline := time.Now().Add(30 * time.Second)
	for run2.Load() == nil && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	run2ID, _ := run2.Load().(string)
	if run2ID == "" || run2ID == run1 {
		t.Fatalf("hook did not start run2 (run2=%q)", run2ID)
	}
	if result.RunID != run1 || result.Outcome == nil || result.Outcome.Failure == nil || result.Outcome.Failure.Type != "AcceptedUpdateCompletedWorkflow" {
		t.Fatalf("result = %+v outcome=%+v, want AcceptedUpdateCompletedWorkflow from %s", result, result.Outcome, run1)
	}
	run2Events, _ := mgr.GetEvents(run2ID)
	if got := countEngineEvents(run2Events, history.EventWorkflowUpdateAccepted); got != 1 {
		t.Fatalf("run2 accepted updates = %d (pending %v), want only client-id", got, pendingUpdateIDs(t, mgr, run2ID))
	}
}

// initiatedExternalEvent 返回调用方 History 里唯一的外部操作 Initiated 事件与它的投递意图。
func initiatedExternalEvent(t *testing.T, mgr execution.EventStore, callerRunID string) (history.Event, *execution.RunTask) {
	t.Helper()
	events, err := mgr.GetEvents(callerRunID)
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		kind := execution.RunTaskExternalSignal
		switch {
		case event.ExternalWorkflowUpdateInitiated != nil:
			kind = execution.RunTaskExternalUpdate
		case event.SignalExternalWorkflowInitiated == nil:
			continue
		}
		return event, &execution.RunTask{RunTaskKey: execution.ExternalIntentKey(callerRunID, kind, event.ID), Namespace: protocol.DefaultNamespace}
	}
	t.Fatalf("caller %s has no external operation", callerRunID)
	return history.Event{}, nil
}

// offsetClock 是偏移可调的墙上时钟，模拟副本间的时钟偏差。
type offsetClock struct {
	base   systemclock.Clock
	offset atomic.Int64
}

func (c *offsetClock) Now() time.Time { return c.base.Now().Add(time.Duration(c.offset.Load())) }
func (c *offsetClock) AfterFunc(d time.Duration, f func()) clock.Timer {
	return c.base.AfterFunc(d, f)
}

// 副本间时钟偏差：w 在快 10 秒的副本上创建、很快结束，x1 之后在时钟正常的副本上创建（创建时间早于 w）。Update 在 x1 上
// 被接受、绑定被清空后 x1 结束、x2 成为 current：重试按操作记录找到 x1，x2 不接受这次 Update。不依赖 Run 的创建时间。
func TestUpdateWithStartWorkflowSkewedClocksExecuteOnce(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := memory.NewExecutionManager()
	clk := &offsetClock{}
	store.WithClock(clk)
	mgr := &failingEventManager{ExecutionManager: store}
	srv := assembleServerWithClock(mgr, newTestTaskQueue(), newTestTaskQueue(), clk)
	t.Cleanup(srv.Stop)
	const entityType, entityID = "ext-entity-skew", "entity-skew"
	registerNoopType(t, srv, entityType)

	clk.offset.Store(int64(10 * time.Second))
	w, _, err := srv.UpdateWithStart(ctx, protocol.DefaultNamespace, entityType, entityID, nil, "warm", "w-id", updateArgs(map[string]any{"n": 0}), protocol.UpdateWaitStageEnums.Accepted)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.TerminateWorkflow(ctx, protocol.DefaultNamespace, entityID, w, "short"); err != nil {
		t.Fatal(err)
	}
	clk.offset.Store(0)
	x1, _, err := srv.UpdateWithStart(ctx, protocol.DefaultNamespace, entityType, entityID, nil, "warm", "x1-id", updateArgs(map[string]any{"n": 0}), protocol.UpdateWaitStageEnums.Accepted)
	if err != nil || x1 == w {
		t.Fatalf("x1=%s err=%v", x1, err)
	}
	clk.offset.Store(int64(5 * time.Minute))
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-uws-skew-caller", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, callerRunID, updateWithStartCommand("#ext1", entityID, entityType, "acquire", "caller-id"))
	if got := waitAcceptedUpdate(t, store, entityID, "caller-id"); got != x1 {
		t.Fatalf("accepted on %s, want x1 %s", got, x1)
	}
	waitExternalTargetBound(t, mgr, callerRunID, x1)
	mgr.failOn(history.EventExternalWorkflowUpdateCompleted)
	if err := srv.TerminateWorkflow(ctx, protocol.DefaultNamespace, entityID, x1, "test"); err != nil {
		t.Fatal(err)
	}
	x2, _, err := srv.UpdateWithStart(ctx, protocol.DefaultNamespace, entityType, entityID, nil, "acquire", "client-id", updateArgs(map[string]any{"n": 2}), protocol.UpdateWaitStageEnums.Accepted)
	if err != nil {
		t.Fatal(err)
	}
	initiated, task := initiatedExternalEvent(t, mgr, callerRunID)
	if err := mgr.RunInTx(func(tx execution.ExecutionTx) error { return tx.SetExternalTargetRunID(callerRunID, initiated.ID, "") }); err != nil {
		t.Fatal(err)
	}
	_, _ = srv.runExternalTask(ctx, task) // 写回结果失败（failOn），只看 x2
	x2Events, _ := mgr.GetEvents(x2)
	if got := countEngineEvents(x2Events, history.EventWorkflowUpdateAccepted); got != 1 {
		t.Fatalf("x2 accepted updates = %d (pending %v), want only client-id", got, pendingUpdateIDs(t, mgr, x2))
	}
}

// Signal 已投递、写回结果失败之后，带着过期快照的执行者执行：
//   - unbound snapshot：快照里没有绑定，快路径已绑定 run1 并投递，run1 结束、没有新 Run；
//   - rebound：快照里绑定的是 run1，快路径在 run1 投递前结束后改绑 run2 并投递在 run2，run2 随后结束。
//
// 过期的执行者写回失败之前在调用方 state 的锁内核对绑定，发现已变，先在新绑定的 Run 上去重：调用方得到
// ExternalWorkflowSignaled（RunID 为实际收到 Signal 的 Run），不是 ExternalWorkflowClosed。
func TestSignalExternalWorkflowStaleExecutorAfterDelivery(t *testing.T) {
	t.Parallel()
	for _, rebound := range []bool{false, true} {
		name := map[bool]string{false: "unbound snapshot", true: "rebound"}[rebound]
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			failing := &failingEventManager{ExecutionManager: memory.NewExecutionManager()}
			mgr := &bindRaceManager{ExecutionManager: failing}
			srv, _ := newFakeClockServer(mgr, newTestTaskQueue(), newTestTaskQueue())
			t.Cleanup(srv.Stop)
			target := &program.WorkflowConfig{Type: "ext-signal-stale-" + map[bool]string{false: "a", true: "b"}[rebound], Program: programtest.Noop()}
			run1 := startReconcileTestRun(t, srv, target)
			failing.failOn(history.EventExternalWorkflowSignaled)
			delivered, snapshot := run1, ""
			var callerRunID string
			if rebound {
				var run2 atomic.Value
				callerRunID = signalAtBindRace(t, srv, mgr, target, "", func() {
					if err := srv.completeWorkflow(run1, nil); err != nil {
						t.Error(err)
					}
					run2.Store(startReconcileTestRun(t, srv, target))
				})
				deadline := time.Now().Add(30 * time.Second)
				for run2.Load() == nil && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				delivered, snapshot = run2.Load().(string), run1
			} else {
				callerRunID = startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: target.Type + "-caller", Program: programtest.Noop()})
				completeWFTWithCommands(t, srv, mgr, callerRunID, signalExternalCommand("#ext1", target.Type, "", "go"))
			}
			waitForEngineEventCount(t, mgr, delivered, history.EventWorkflowSignaled, 1, 30*time.Second)
			waitExternalTargetBound(t, mgr, callerRunID, delivered)
			if err := srv.completeWorkflow(delivered, nil); err != nil {
				t.Fatal(err)
			}
			failing.failOn("")

			initiated, task := initiatedExternalEvent(t, mgr, callerRunID)
			if err := srv.signalExternal(ctx, task, initiated, snapshot); err != nil {
				t.Fatal(err)
			}
			events, _ := mgr.GetEvents(callerRunID)
			if countEngineEvents(events, history.EventSignalExternalWorkflowFailed) != 0 {
				t.Fatal("delivered signal reported as failed")
			}
			if got := externalResult(t, mgr, callerRunID, history.EventExternalWorkflowSignaled).ExternalWorkflowSignaled; got.RunID != delivered {
				t.Fatalf("signaled event = %+v, want run %s", got, delivered)
			}
		})
	}
}

// lookupRaceManager 在执行者按 UpdateID 锁外读过记录之后、解析 current 之前执行 onCurrent（只一次）；armed 之后的第一次
// 操作记录点读之后执行 onPointRead（只一次）。模拟 current 在锁外读取与锁内判定之间换了 Run。
type lookupRaceManager struct {
	execution.ExecutionManager
	updateKey              string
	armed, read, seen, hit atomic.Bool
	onPointRead, onCurrent func()
}

func (m *lookupRaceManager) GetExternalUpdateRunID(requestID string) (string, bool, error) {
	runID, found, err := m.ExecutionManager.GetExternalUpdateRunID(requestID)
	if m.armed.Load() && m.read.CompareAndSwap(false, true) && m.onPointRead != nil {
		m.onPointRead()
	}
	return runID, found, err
}

func (m *lookupRaceManager) GetEventsByDedupeKeys(runID string, keys []string) ([]history.Event, error) {
	if m.armed.Load() && len(keys) > 0 && keys[0] == m.updateKey {
		m.seen.Store(true)
	}
	return m.ExecutionManager.GetEventsByDedupeKeys(runID, keys)
}

func (m *lookupRaceManager) GetCurrentRunID(namespace, workflowID string) (string, error) {
	if m.seen.Load() && m.hit.CompareAndSwap(false, true) {
		m.onCurrent()
	}
	return m.ExecutionManager.GetCurrentRunID(namespace, workflowID)
}

// newLookupRaceServers 返回带 lookupRaceManager 的 Server 与共用存储的另一个副本，两边都登记 entityType。
func newLookupRaceServers(t *testing.T, updateID, entityType string) (*Server, *Server, *lookupRaceManager, *memory.ExecutionManager) {
	t.Helper()
	store := memory.NewExecutionManager()
	mgr := &lookupRaceManager{ExecutionManager: store, updateKey: execution.UpdateDedupeKeys(updateID)[0]}
	srv := assembleServer(mgr, newTestTaskQueue(), newTestTaskQueue())
	t.Cleanup(srv.Stop)
	other := assembleServer(store, newTestTaskQueue(), newTestTaskQueue())
	t.Cleanup(other.Stop)
	registerNoopType(t, srv, entityType)
	registerNoopType(t, other, entityType)
	return srv, other, mgr, store
}

// 执行者 B 点读操作记录之后，另一个副本上的执行者 A 让 run1 接受这次 Update 并记下（随后崩溃、没有绑定）；B 锁外读到
// run1 上的记录之后，run1 终止，客户端启动又终止 run2。B 的 current 是已结束的 run2：run1 上的记录不能当作 run2 的，
// B 启动新 Run 接受时撞上记录、回滚，调用方得到 run1 的结果。
func TestUpdateWithStartWorkflowRecordReadOnReplacedRun(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const entityType, entityID = "ext-entity-hx", "entity-hx"
	srv, other, mgr, store := newLookupRaceServers(t, "caller-id", entityType)
	run1, _, err := srv.UpdateWithStart(ctx, protocol.DefaultNamespace, entityType, entityID, nil,
		"warmup", "warmup-id", updateArgs(map[string]any{"n": 0}), protocol.UpdateWaitStageEnums.Accepted)
	if err != nil {
		t.Fatal(err)
	}
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-uws-hx-caller", Program: programtest.Noop()})
	mgr.onPointRead = func() {
		initiated, _ := initiatedExternalEvent(t, store, callerRunID)
		ev := initiated.ExternalWorkflowUpdateInitiated
		got, _, err := other.updateWithStart(ctx, protocol.DefaultNamespace, ev.WorkflowType, ev.WorkflowID, ev.Input,
			ev.UpdateName, ev.UpdateID, ev.Args, protocol.UpdateWaitStageEnums.Accepted, execution.ExternalRequestID(callerRunID, initiated.ID))
		if err != nil || got != run1 {
			t.Errorf("other executor accepted on %s (err %v), want run1 %s", got, err, run1)
		}
	}
	mgr.onCurrent = func() {
		if err := other.TerminateWorkflow(ctx, protocol.DefaultNamespace, entityID, run1, "test"); err != nil {
			t.Error(err)
		}
		run2, _, err := other.UpdateWithStart(ctx, protocol.DefaultNamespace, entityType, entityID, nil,
			"other", "client-id", updateArgs(map[string]any{"n": 2}), protocol.UpdateWaitStageEnums.Accepted)
		if err != nil {
			t.Error(err)
		}
		if err := other.TerminateWorkflow(ctx, protocol.DefaultNamespace, entityID, run2, "test"); err != nil {
			t.Error(err)
		}
	}
	mgr.armed.Store(true)
	completeWFTWithCommands(t, srv, mgr, callerRunID, updateWithStartCommand("#ext1", entityID, entityType, "acquire", "caller-id"))
	result := externalResult(t, mgr, callerRunID, history.EventExternalWorkflowUpdateCompleted).ExternalWorkflowUpdateCompleted
	if !mgr.hit.Load() {
		t.Fatal("current was not replaced between the lookup and the transaction")
	}
	if result.RunID != run1 || result.Outcome == nil || result.Outcome.Failure == nil || result.Outcome.Failure.Type != "AcceptedUpdateCompletedWorkflow" {
		t.Fatalf("result = %+v outcome=%+v, want AcceptedUpdateCompletedWorkflow from the accepting run %s", result, result.Outcome, run1)
	}
}

// UpdateID 由用户指定、与客户端之前在 run1 上的 Update 相同；执行者锁外读到 run1 上的记录之后 run1 终止、run2 启动并
// 运行。run1 的记录不算 run2 的：run2 接受这个 Update（UpdateID 按 Run 去重），操作记录与绑定都指向 run2，调用方等到的
// 是 run2 上的结果（不会因为 run2 没有这个 Update 而一直等到 run2 结束）。
func TestUpdateWithStartWorkflowSharedUpdateIDOnReplacedRun(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const entityType, entityID = "ext-entity-hang", "entity-hang"
	srv, other, mgr, store := newLookupRaceServers(t, "shared-id", entityType)
	run1, _, err := srv.UpdateWithStart(ctx, protocol.DefaultNamespace, entityType, entityID, nil,
		"acquire", "shared-id", updateArgs(map[string]any{"n": 0}), protocol.UpdateWaitStageEnums.Accepted)
	if err != nil {
		t.Fatal(err)
	}
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-uws-hang-caller", Program: programtest.Noop()})
	var run2 atomic.Value
	mgr.onCurrent = func() {
		if err := other.TerminateWorkflow(ctx, protocol.DefaultNamespace, entityID, run1, "test"); err != nil {
			t.Error(err)
		}
		id, _, err := other.UpdateWithStart(ctx, protocol.DefaultNamespace, entityType, entityID, nil,
			"other", "client-id", updateArgs(map[string]any{"n": 2}), protocol.UpdateWaitStageEnums.Accepted)
		if err != nil {
			t.Error(err)
		}
		run2.Store(id)
	}
	mgr.armed.Store(true)
	completeWFTWithCommands(t, srv, mgr, callerRunID, updateWithStartCommand("#ext1", entityID, entityType, "acquire", "shared-id"))
	initiated, _ := initiatedExternalEvent(t, store, callerRunID)
	deadline := time.Now().Add(30 * time.Second)
	var accepted []string
	for time.Now().Before(deadline) {
		if id, _ := run2.Load().(string); id != "" {
			if accepted = pendingUpdateIDs(t, store, id); len(accepted) == 2 {
				break
			}
		}
		time.Sleep(time.Millisecond)
	}
	r2, _ := run2.Load().(string)
	if len(accepted) != 2 || accepted[1] != "shared-id" {
		t.Fatalf("run2 pending updates = %v, want client-id and shared-id", accepted)
	}
	if recorded, found, _ := store.GetExternalUpdateRunID(execution.ExternalRequestID(callerRunID, initiated.ID)); !found || recorded != r2 {
		t.Fatalf("operation record = (%q, %v), want run2 %s", recorded, found, r2)
	}
	completeTargetUpdate(t, srv, store, r2, "acquire", "shared-id", updateSuccessOutcome(t, map[string]any{"ok": true}))
	if got := externalResult(t, mgr, callerRunID, history.EventExternalWorkflowUpdateCompleted).ExternalWorkflowUpdateCompleted; got.RunID != r2 {
		t.Fatalf("result = %+v, want run2 %s", got, r2)
	}
}

// 客户端的 Update-With-Start：锁外读到 run1 上的同一个 UpdateID 之后 run1 终止、run2 启动并运行。run2 接受这个 Update，
// 应答的 Run 是 run2、AcceptedEventID 是 run2 上的事件，不把 run1 的记录当成 run2 的。
func TestUpdateWithStartClientRecordReadOnReplacedRun(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const entityType, entityID = "uws-entity-replaced", "entity-replaced"
	srv, other, mgr, store := newLookupRaceServers(t, "shared-id", entityType)
	run1, _, err := srv.UpdateWithStart(ctx, protocol.DefaultNamespace, entityType, entityID, nil,
		"acquire", "shared-id", updateArgs(map[string]any{"n": 0}), protocol.UpdateWaitStageEnums.Accepted)
	if err != nil {
		t.Fatal(err)
	}
	var run2 string
	mgr.onCurrent = func() {
		if err := other.TerminateWorkflow(ctx, protocol.DefaultNamespace, entityID, run1, "test"); err != nil {
			t.Error(err)
		}
		if run2, _, err = other.UpdateWithStart(ctx, protocol.DefaultNamespace, entityType, entityID, nil,
			"other", "client-id", updateArgs(map[string]any{"n": 2}), protocol.UpdateWaitStageEnums.Accepted); err != nil {
			t.Error(err)
		}
	}
	mgr.armed.Store(true)
	runID, result, err := srv.UpdateWithStart(ctx, protocol.DefaultNamespace, entityType, entityID, nil,
		"acquire", "shared-id", updateArgs(map[string]any{"n": 1}), protocol.UpdateWaitStageEnums.Accepted)
	if err != nil {
		t.Fatal(err)
	}
	if !mgr.hit.Load() || run2 == "" {
		t.Fatal("current was not replaced between the lookup and the transaction")
	}
	if runID != run2 || result.RunID != run2 || result.AcceptedEventID == 0 {
		t.Fatalf("update-with-start = run %s result %+v, want accepted on run2 %s", runID, result, run2)
	}
	if ids := pendingUpdateIDs(t, store, run2); len(ids) != 2 || ids[1] != "shared-id" {
		t.Fatalf("run2 pending updates = %v, want client-id and shared-id", ids)
	}
}

// 目标 run1 接受并绑定外部 Update 之后被 Reset：Reset 把 WorkflowUpdateAccepted 搬到 run2，Handler 在 run2 上执行。
// 调用方跟随 Reset 改绑 run2，得到 run2 上 Handler 的结果，不是 run1 结束带来的 AcceptedUpdateCompletedWorkflow。
func TestUpdateWithStartWorkflowFollowsTargetReset(t *testing.T) {
	t.Parallel()
	srv, mgr := newServerForTest(t)
	run1 := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-reset-entity", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, run1) // reset 点
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-reset-caller", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, callerRunID, updateWithStartCommand("#ext1", "ext-reset-entity", "ext-reset-entity", "acquire", "rid"))
	if got := waitAcceptedUpdate(t, mgr, "ext-reset-entity", "rid"); got != run1 {
		t.Fatalf("update accepted on %s, want %s", got, run1)
	}
	waitExternalTargetBound(t, mgr, callerRunID, run1)
	run2, err := srv.ResetWorkflow(context.Background(), execution.ResetWorkflowRequest{Namespace: protocol.DefaultNamespace, RunID: run1,
		Reason: "redo", ResetType: execution.ResetTypeEnums.LastWorkflowTask})
	if err != nil {
		t.Fatal(err)
	}
	if pending := pendingUpdateIDs(t, mgr, run2); len(pending) != 1 || pending[0] != "rid" {
		t.Fatalf("reset run pending updates = %v", pending)
	}
	waitExternalTargetBound(t, mgr, callerRunID, run2)
	completeTargetUpdate(t, srv, mgr, run2, "acquire", "rid", updateSuccessOutcome(t, map[string]any{"slot": 1}))

	event := externalResult(t, mgr, callerRunID, history.EventExternalWorkflowUpdateCompleted)
	if got := event.ExternalWorkflowUpdateCompleted.RunID; got != run2 {
		t.Fatalf("result run = %s, want reset run %s", got, run2)
	}
	if out := updateSuccessValue(t, event); out["slot"] != float64(1) {
		t.Fatalf("result = %v", out)
	}
}

// 实体在空闲时结束（idle-then-end）：实体的 WFT 已 started、决定结束 Run 时，另一个 Workflow 的 UpdateWithStartWorkflow
// 在 run1 上被接受（进缓冲区）。带终态命令的完成以 unhandled_events 作废，重做的 WFT 看到这个 Update 并执行 Handler，
// 调用方得到 run1 上的结果；Update 不丢、不悬挂。
func TestUpdateWithStartWorkflowAcceptedWhileEntityEnds(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, mgr := newServerForTest(t)
	run1 := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-idle-entity", Program: programtest.Noop()})
	wftID := openWorkflowTaskForTest(t, mgr, run1)
	startWorkflowTaskForTest(t, mgr, run1, wftID)

	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-idle-caller", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, callerRunID, updateWithStartCommand("#ext1", "ext-idle-entity", "ext-idle-entity", "acquire", "late"))
	waitExternalTargetBound(t, mgr, callerRunID, run1)

	// 实体这次决策没看到 Update（pending == 0），返回结束 Run。
	if err := srv.HandleWorkflowTaskCompleted(srv.WorkflowTaskContext(ctx, run1, wftID), run1, wftID,
		[]history.Command{{Type: history.CmdCompleteWorkflow}}, "worker-1"); err != nil {
		t.Fatal(err)
	}
	events, _ := mgr.GetEvents(run1)
	if countEngineEvents(events, history.EventWorkflowCompleted) != 0 {
		t.Fatal("entity completed with an unhandled update")
	}
	var cause string
	for _, event := range events {
		if event.WorkflowTaskFailed != nil && event.WorkflowTaskFailed.ScheduledEventID == wftID {
			cause = event.WorkflowTaskFailed.Cause
		}
	}
	if cause != execution.WorkflowTaskFailedCauseUnhandledEvents {
		t.Fatalf("workflow task failure cause = %q, want %q", cause, execution.WorkflowTaskFailedCauseUnhandledEvents)
	}
	if pending := pendingUpdateIDs(t, mgr, run1); len(pending) != 1 || pending[0] != "late" {
		t.Fatalf("pending updates = %v", pending)
	}

	// 重做的 WFT 执行 Handler 后结束 Run。
	next := openWorkflowTaskForTest(t, mgr, run1)
	if err := srv.HandleWorkflowTaskCompleted(srv.WorkflowTaskContext(ctx, run1, next), run1, next, []history.Command{
		{Type: history.CmdCompleteWorkflowUpdate, Name: "acquire", UpdateID: "late", UpdateOutcome: updateSuccessOutcome(t, map[string]any{"slot": 3})},
		{Type: history.CmdCompleteWorkflow},
	}, "worker-1"); err != nil {
		t.Fatal(err)
	}
	event := externalResult(t, mgr, callerRunID, history.EventExternalWorkflowUpdateCompleted)
	if got := event.ExternalWorkflowUpdateCompleted.RunID; got != run1 {
		t.Fatalf("result run = %s, want %s", got, run1)
	}
	if out := updateSuccessValue(t, event); out["slot"] != float64(3) {
		t.Fatalf("result = %v", out)
	}
	if run, err := mgr.Get(run1); err != nil || run.Status != history.StatusCompleted {
		t.Fatalf("entity run = %+v, %v; want completed", run, err)
	}
}

func resetRunForExternalTest(t *testing.T, srv *Server, runID string, exclude ...string) string {
	t.Helper()
	newRunID, err := srv.ResetWorkflow(context.Background(), execution.ResetWorkflowRequest{Namespace: protocol.DefaultNamespace, RunID: runID,
		Reason: "redo", ResetType: execution.ResetTypeEnums.LastWorkflowTask, ReapplyExcludeTypes: exclude})
	if err != nil {
		t.Fatal(err)
	}
	return newRunID
}

// 同一个 base 被 Reset 两次：run1 → run2（调用方跟随到 run2），再 Reset run1 → run3（终止 run2，ResetRunID 只记在
// run1 上）。调用方从被 Reset 终止的 run2 跟随到 current Run run3，得到 run3 上 Handler 的结果。
func TestUpdateWithStartWorkflowFollowsSecondResetOfBase(t *testing.T) {
	t.Parallel()
	srv, mgr := newServerForTest(t)
	run1 := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-reset2-entity", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, run1)
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-reset2-caller", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, callerRunID, updateWithStartCommand("#ext1", "ext-reset2-entity", "ext-reset2-entity", "acquire", "rid"))
	waitAcceptedUpdate(t, mgr, "ext-reset2-entity", "rid")
	waitExternalTargetBound(t, mgr, callerRunID, run1)
	run2 := resetRunForExternalTest(t, srv, run1)
	waitExternalTargetBound(t, mgr, callerRunID, run2)
	run3 := resetRunForExternalTest(t, srv, run1)
	waitExternalTargetBound(t, mgr, callerRunID, run3)
	completeTargetUpdate(t, srv, mgr, run3, "acquire", "rid", updateSuccessOutcome(t, map[string]any{"slot": 3}))

	event := externalResult(t, mgr, callerRunID, history.EventExternalWorkflowUpdateCompleted)
	if got := event.ExternalWorkflowUpdateCompleted.RunID; got != run3 {
		t.Fatalf("result run = %s, want %s (run2 %s)", got, run3, run2)
	}
	if out := updateSuccessValue(t, event); out["slot"] != float64(3) {
		t.Fatalf("result = %v", out)
	}
}

// Reset 排除 update、重置点在 WorkflowUpdateAccepted 之前：新 Run 没有这个 Update，调用方得到 run1 结束带来的
// AcceptedUpdateCompletedWorkflow。重置点在接受之后时 Update 在保留的 History 里，新 Run 照样执行它，见
// TestUpdateWithStartWorkflowResetAfterAcceptKeepsUpdate。
func TestUpdateWithStartWorkflowResetExcludingUpdates(t *testing.T) {
	t.Parallel()
	srv, mgr := newServerForTest(t)
	run1 := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-reset-ex-entity", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, run1)
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-reset-ex-caller", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, callerRunID, updateWithStartCommand("#ext1", "ext-reset-ex-entity", "ext-reset-ex-entity", "acquire", "rid"))
	waitAcceptedUpdate(t, mgr, "ext-reset-ex-entity", "rid")
	waitExternalTargetBound(t, mgr, callerRunID, run1)
	resetRunForExternalTest(t, srv, run1, "update")

	result := externalResult(t, mgr, callerRunID, history.EventExternalWorkflowUpdateCompleted).ExternalWorkflowUpdateCompleted
	if result.RunID != run1 || result.Outcome == nil || result.Outcome.Failure == nil || result.Outcome.Failure.Type != protocol.UpdateFailureTypeWorkflowClosed {
		t.Fatalf("result = %+v", result)
	}
}

// 重置点在 WorkflowUpdateAccepted 之后：排除 update 只排除重置点之后的 Update，已接受的 Update 在保留的 History 里，
// 新 Run 照样执行它，调用方跟随到新 Run。
func TestUpdateWithStartWorkflowResetAfterAcceptKeepsUpdate(t *testing.T) {
	t.Parallel()
	srv, mgr := newServerForTest(t)
	run1 := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-reset-keep-entity", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, run1)
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-reset-keep-caller", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, callerRunID, updateWithStartCommand("#ext1", "ext-reset-keep-entity", "ext-reset-keep-entity", "acquire", "rid"))
	waitAcceptedUpdate(t, mgr, "ext-reset-keep-entity", "rid")
	waitExternalTargetBound(t, mgr, callerRunID, run1)
	completeWFTWithCommands(t, srv, mgr, run1) // 看到 Update 的 WFT 完成，Handler 没有完成：重置点在接受之后
	run2 := resetRunForExternalTest(t, srv, run1, "update")
	waitExternalTargetBound(t, mgr, callerRunID, run2)
	completeTargetUpdate(t, srv, mgr, run2, "acquire", "rid", updateSuccessOutcome(t, map[string]any{"slot": 2}))
	if got := externalResult(t, mgr, callerRunID, history.EventExternalWorkflowUpdateCompleted).ExternalWorkflowUpdateCompleted.RunID; got != run2 {
		t.Fatalf("result run = %s, want %s", got, run2)
	}
}

// 用户以 reason "reset" 终止接受 Update 的 run1（不是 Reset），之后 run2 用同一个 UpdateID 接受并完成 Update：调用方
// 不跟随到 run2，得到 run1 结束带来的 AcceptedUpdateCompletedWorkflow。
func TestUpdateWithStartWorkflowUserTerminateReasonResetDoesNotFollow(t *testing.T) {
	t.Parallel()
	srv, mgr := newServerForTest(t)
	run1 := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-term-entity", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, run1)
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-term-caller", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, callerRunID, updateWithStartCommand("#ext1", "ext-term-entity", "ext-term-entity", "acquire", "shared"))
	waitAcceptedUpdate(t, mgr, "ext-term-entity", "shared")
	waitExternalTargetBound(t, mgr, callerRunID, run1)
	// 等待 goroutine 退出（停机），之后由扫描器的那次执行观察 run1 的结束。
	srv.StopLongPolls()
	time.Sleep(100 * time.Millisecond)
	if err := srv.TerminateWorkflow(context.Background(), protocol.DefaultNamespace, "ext-term-entity", run1, execution.ResetTerminationReason); err != nil {
		t.Fatal(err)
	}
	run2 := startRunWithAcceptedUpdate(t, srv, "ext-term-entity", "shared")
	completeTargetUpdate(t, srv, mgr, run2, "acquire", "shared", updateSuccessOutcome(t, map[string]any{"slot": 2}))

	tasks, err := srv.mgr.ListDueRunTasks(time.Now().Add(24*time.Hour), 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, task := range tasks {
		if task.RunID == callerRunID && task.Kind == execution.RunTaskExternalUpdate {
			if _, err := srv.runExternalTask(context.Background(), task); err != nil {
				t.Fatal(err)
			}
		}
	}
	result := externalResult(t, mgr, callerRunID, history.EventExternalWorkflowUpdateCompleted).ExternalWorkflowUpdateCompleted
	if result.RunID != run1 || result.Outcome == nil || result.Outcome.Failure == nil || result.Outcome.Failure.Type != protocol.UpdateFailureTypeWorkflowClosed {
		t.Fatalf("result = %+v (run1 %s, run2 %s)", result, run1, run2)
	}
}

// 同一个 base 两次 Reset 终止了 run2（取代它的是 run3）。run3 完成 Update 并结束、run4 用同一个 UpdateID 接受新的 Update
// 之后才观察 run2：只跟随到 Reset 记下的 run3，不跟随到 current Run run4。
func TestResetUpdateRunFollowsRecordedRunOnly(t *testing.T) {
	t.Parallel()
	srv, mgr := newServerForTest(t)
	run1 := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-late-entity", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, run1)
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "ext-late-caller", Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, callerRunID, updateWithStartCommand("#ext1", "ext-late-entity", "ext-late-entity", "acquire", "rid"))
	waitAcceptedUpdate(t, mgr, "ext-late-entity", "rid")
	run2 := resetRunForExternalTest(t, srv, run1)
	run3 := resetRunForExternalTest(t, srv, run1)
	if next, err := srv.resetUpdateRun(run2, "rid"); err != nil || next != run3 {
		t.Fatalf("follow(run2) = %q, %v; want %s", next, err, run3)
	}
	completeTargetUpdate(t, srv, mgr, run3, "acquire", "rid", updateSuccessOutcome(t, map[string]any{"slot": 3}))
	if err := srv.TerminateWorkflow(context.Background(), protocol.DefaultNamespace, "ext-late-entity", run3, "done"); err != nil {
		t.Fatal(err)
	}
	run4 := startRunWithAcceptedUpdate(t, srv, "ext-late-entity", "rid")
	if next, err := srv.resetUpdateRun(run2, "rid"); err != nil || next != run3 {
		t.Fatalf("follow(run2) = %q, %v; want recorded run %s, not current run %s", next, err, run3, run4)
	}
}

// startRunWithAcceptedUpdate 为 workflowID（类型同名）启动一个新 Run，并在它上面接受 updateID。
func startRunWithAcceptedUpdate(t *testing.T, srv *Server, workflowID, updateID string) string {
	t.Helper()
	run, err := srv.StartWorkflow(context.Background(), protocol.DefaultNamespace, workflowID, workflowID, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := srv.UpdateWorkflow(context.Background(), protocol.DefaultNamespace, workflowID, "", "acquire", updateID, protocol.UpdateWaitStageEnums.Accepted, nil); err != nil {
		t.Fatal(err)
	}
	return run.ID
}

// bufferedExternalOperation 让 callerRunID 有一个 started 的 WFT（之后写回的结果进缓冲区），返回 WFT 与这次外部操作的
// Initiated 事件、投递意图。
func bufferedExternalOperation(t *testing.T, srv *Server, mgr execution.ExecutionManager, callerRunID, callerWorkflowID string, kind execution.RunTaskKind) (int64, history.Event, *execution.RunTask) {
	t.Helper()
	if _, err := srv.SignalWorkflow(context.Background(), protocol.DefaultNamespace, callerWorkflowID, "", "poke", "", nil); err != nil {
		t.Fatal(err)
	}
	wftID := openWorkflowTaskForTest(t, mgr, callerRunID)
	startWorkflowTaskForTest(t, mgr, callerRunID, wftID)
	events, err := mgr.GetEvents(callerRunID)
	if err != nil {
		t.Fatal(err)
	}
	var initiated history.Event
	for _, event := range events {
		if event.SignalExternalWorkflowInitiated != nil || event.ExternalWorkflowUpdateInitiated != nil {
			initiated = event
		}
	}
	task := &execution.RunTask{RunTaskKey: execution.ExternalIntentKey(callerRunID, kind, initiated.ID), Namespace: protocol.DefaultNamespace}
	return wftID, initiated, task
}

// Error Case: 调用方 WFT started 期间写回的 SignalExternalWorkflowFailed 进缓冲区；之后目标 Workflow ID 有了运行中的 Run，
// 晚到的执行者（读快照早于失败的扫描器，以及读到最新 state 的另一个副本）都不再投递：结果写进缓冲区的事务已关闭这次操作。
func TestSignalExternalWorkflowBufferedFailureClosesOperation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	mgr := newFailingEventManager()
	srv, _ := newFakeClockServer(mgr, newTestTaskQueue(), newTestTaskQueue())
	t.Cleanup(srv.Stop)
	target := &program.WorkflowConfig{Type: "buffered-signal-target", Program: programtest.Noop()}
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "buffered-signal-caller", Program: programtest.Noop()})

	// 快路径写不进结果，留给下面的执行者。
	mgr.failOn(history.EventSignalExternalWorkflowFailed)
	completeWFTWithCommands(t, srv, mgr, callerRunID, signalExternalCommand("#ext1", target.Type, "", "go"))
	time.Sleep(200 * time.Millisecond)
	mgr.failOn("")
	wftID, initiated, task := bufferedExternalOperation(t, srv, mgr, callerRunID, "buffered-signal-caller", execution.RunTaskExternalSignal)

	// 执行者 A：目标没有 Run，失败进缓冲区。
	if err := srv.signalExternal(ctx, task, initiated, ""); err != nil {
		t.Fatal(err)
	}
	if state, err := mgr.GetWorkflowExecutionState(callerRunID); err != nil || execution.ExternalOperationPending(state, initiated.ID) {
		t.Fatalf("operation still pending after its buffered failure (err=%v)", err)
	}
	targetRunID := startReconcileTestRun(t, srv, target)
	// 执行者 B：读快照早于 A 的写回（bound 为空）。执行者 C：完整执行一次。
	if err := srv.signalExternal(ctx, task, initiated, ""); err != nil {
		t.Fatal(err)
	}
	if done, err := srv.runExternalTask(ctx, task); err != nil || !done {
		t.Fatalf("fresh executor done=%v err=%v", done, err)
	}
	if err := srv.HandleWorkflowTaskCompleted(srv.WorkflowTaskContext(ctx, callerRunID, wftID), callerRunID, wftID, nil, "worker-1"); err != nil {
		t.Fatal(err)
	}

	callerEvents, _ := mgr.GetEvents(callerRunID)
	if failed, signaled := countEngineEvents(callerEvents, history.EventSignalExternalWorkflowFailed), countEngineEvents(callerEvents, history.EventExternalWorkflowSignaled); failed != 1 || signaled != 0 {
		t.Fatalf("caller has %d SignalExternalWorkflowFailed and %d ExternalWorkflowSignaled, want 1 and 0", failed, signaled)
	}
	targetEvents, _ := mgr.GetEvents(targetRunID)
	if delivered := countEngineEvents(targetEvents, history.EventWorkflowSignaled); delivered != 0 {
		t.Fatalf("caller was told the signal failed but target run %s received it %d time(s)", targetRunID, delivered)
	}
}

// Error Case: Update-With-Start 的请求失败（目标类型尚未登记）在调用方 WFT started 期间写进缓冲区；类型登记之后，晚到的
// 执行者不启动目标、不让它接受这次 Update：读到最新 state 的执行者看到操作已结束，读快照早于失败的执行者在接受它的事务里
// 撞上失败时写下的操作记录而回滚。
func TestUpdateWithStartWorkflowBufferedFailureClosesOperation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	mgr := newFailingEventManager()
	srv, _ := newFakeClockServer(mgr, newTestTaskQueue(), newTestTaskQueue())
	t.Cleanup(srv.Stop)
	callerRunID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "buffered-uws-caller", Program: programtest.Noop()})

	mgr.failOn(history.EventExternalWorkflowUpdateCompleted)
	completeWFTWithCommands(t, srv, mgr, callerRunID, updateWithStartCommand("#ext1", "buffered-entity", "buffered-entity-type", "acquire", ""))
	time.Sleep(200 * time.Millisecond)
	mgr.failOn("")
	wftID, initiated, task := bufferedExternalOperation(t, srv, mgr, callerRunID, "buffered-uws-caller", execution.RunTaskExternalUpdate)

	if done, err := srv.runExternalTask(ctx, task); err != nil || !done {
		t.Fatalf("executor A done=%v err=%v", done, err)
	}
	registerNoopType(t, srv, "buffered-entity-type")
	// 读快照早于 A 的写回的执行者，与读到最新 state 的执行者。
	if done, err := srv.updateExternal(ctx, task, initiated, ""); err != nil || !done {
		t.Fatalf("stale executor done=%v err=%v", done, err)
	}
	if done, err := srv.runExternalTask(ctx, task); err != nil || !done {
		t.Fatalf("fresh executor done=%v err=%v", done, err)
	}
	if err := srv.HandleWorkflowTaskCompleted(srv.WorkflowTaskContext(ctx, callerRunID, wftID), callerRunID, wftID, nil, "worker-1"); err != nil {
		t.Fatal(err)
	}

	result := externalResult(t, mgr, callerRunID, history.EventExternalWorkflowUpdateCompleted).ExternalWorkflowUpdateCompleted
	if result.Outcome == nil || result.Outcome.Failure == nil || result.Outcome.Failure.Type != protocol.ExternalFailureTypeRejected {
		t.Fatalf("caller outcome = %+v, want ExternalWorkflowRequestRejected", result.Outcome)
	}
	if targetRunID, err := mgr.GetCurrentRunID(protocol.DefaultNamespace, "buffered-entity"); err == nil {
		t.Fatalf("caller got the rejection but target run %s started (accepted %v)", targetRunID, pendingUpdateIDs(t, mgr, targetRunID))
	}
}
