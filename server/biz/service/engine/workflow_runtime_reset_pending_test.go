package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// ============================================
// Workflow Reset：分叉点上未结束的 Activity 与 Timer
// ============================================
// 测试策略（假时钟驱动）：
// - Happy Path: 未开始的 Activity 在新 Run 里以 Attempt 1 重新派发，Schedule-To-Close 从 reset 时刻起算，能完成。
// - Happy Path: 已开始的 Activity 在新 Run 里收到不可重试的 ResetWorkflowError，带上旧 Run 的最后一次心跳。
// - Happy Path: Timer 按原 deadline 触发，reset 时已过期的立即触发。
// - Error Case: 旧 Run 上仍在执行的 attempt 迟到的完成被拒绝，旧 Run History 不变。
// ============================================

// closeSecondWorkflowTask 再完成一个不带命令的 Workflow Task，last_workflow_task 的分叉点落在已调度的 Activity/Timer 之后。
func closeSecondWorkflowTask(t *testing.T, server *Server, mgr execution.ExecutionManager, runID string) {
	t.Helper()
	wftID := appendOpenWorkflowTaskForTest(t, mgr, runID)
	if err := server.HandleWorkflowTaskCompleted(server.WorkflowTaskContext(context.Background(), runID, wftID), runID, wftID, nil, ""); err != nil {
		t.Fatal(err)
	}
}

func resetLastWorkflowTask(t *testing.T, server *Server, runID string) string {
	t.Helper()
	newRunID, err := server.ResetWorkflow(context.Background(), execution.ResetWorkflowRequest{
		RunID: runID, Reason: "bad deploy", ResetType: execution.ResetTypeEnums.LastWorkflowTask,
	})
	if err != nil {
		t.Fatalf("ResetWorkflow: %v", err)
	}
	return newRunID
}

// requireOldAttemptRejected 断言旧 Run 上的 attempt 迟到的完成不进入任何 History：走引擎入口时被丢弃，
// 绕过入口直接在事务里提交时被终态 fence 以 ErrRunClosed 拒绝。
func requireOldAttemptRejected(t *testing.T, server *Server, mgr execution.ExecutionManager, oldRunID string, task protocol.Task) {
	t.Helper()
	before := len(mustEvents(t, mgr, oldRunID))
	_ = server.HandleActivityCompleted(context.Background(), oldRunID, task.ScheduledEventID, task.Attempt, task.Stamp, map[string]any{"late": true})
	// 被替换的 Run 关闭时，它未结束的 Activity 随之转 run_closed：迟到的完成按过期的 attempt 丢弃，不写事件。
	if state, ok, err := mgr.GetActivityState(oldRunID, task.ScheduledEventID); err != nil || !ok || state.Status != execution.ActivityStatusEnums.RunClosed {
		t.Fatalf("activity of the replaced run = %+v (found %v, err %v), want run_closed", state, ok, err)
	}
	var completed bool
	err := mgr.RunInTx(func(tx execution.ExecutionTx) error {
		var err error
		completed, err = execution.CompleteActivity(tx, execution.ActivityTransition{
			RunID: oldRunID, TreeID: oldRunID, BranchID: oldRunID,
			ScheduledEventID: task.ScheduledEventID, Attempt: task.Attempt, Stamp: task.Stamp, Now: server.clock.Now(),
		}, map[string]any{"late": true})
		return err
	})
	if err != nil || completed {
		t.Fatalf("late completion on the replaced run: completed = %v, err = %v; want a stale attempt", completed, err)
	}
	if after := mustEvents(t, mgr, oldRunID); len(after) != before || countEngineEvents(after, history.EventActivityCompleted) != 0 {
		t.Fatalf("replaced run history changed by a late completion: %+v", after)
	}
}

func TestResetRedispatchesUnstartedActivity(t *testing.T) {
	t.Parallel()
	server, mgr, activityTasks, clk := newTimeoutServer(t)
	runID, _ := scheduleTimedCommand(t, server, mgr, "reset-pending-unstarted", history.Command{
		Type: history.CmdScheduleActivity, ActivityID: "charge", ActivityType: "slow",
		ScheduleToCloseTimeout: time.Minute, StartToCloseTimeout: time.Minute, RetryPolicy: retryPolicy(3, time.Second),
	})
	oldTask := waitForQueuedActivity(t, activityTasks, func(task protocol.Task) bool { return task.RunID == runID })
	// 旧 Run 上的 Worker 已领取并开始执行（transient start），分叉点上这个 Activity 仍是未开始。
	if _, err := server.HandleActivityStartedWithMetadata(oldTask, time.Minute, 0); err != nil {
		t.Fatal(err)
	}
	closeSecondWorkflowTask(t, server, mgr, runID)

	clk.Advance(40 * time.Second)
	resetAt := clk.Now()
	newRunID := resetLastWorkflowTask(t, server, runID)

	state, ok, err := server.GetActivityState(newRunID, oldTask.ScheduledEventID)
	if err != nil || !ok {
		t.Fatalf("new run activity state: ok=%v err=%v", ok, err)
	}
	if state.Attempt != 1 || state.Stamp != 1 || !state.IsScheduled() || !state.ScheduledTime.Equal(resetAt) {
		t.Fatalf("new run activity state = %+v, want attempt 1 scheduled at the reset", state)
	}
	// ScheduleToClose 从 reset 起算，写进到期列由扫描者触发。
	requireDueItem(t, mgr, execution.DueItem{Kind: execution.DueActivityTimeout, RunID: newRunID, ScheduledEventID: oldTask.ScheduledEventID, Deadline: resetAt.Add(time.Minute)})
	newTask := waitForQueuedActivity(t, activityTasks, func(task protocol.Task) bool { return task.RunID == newRunID })
	if newTask.Attempt != 1 || newTask.ActivityID != "charge" || !newTask.ScheduledTime.Equal(resetAt) {
		t.Fatalf("redispatched task = %+v", newTask)
	}

	// 原调度时刻起的一分钟已过（reset 后 20s），新 Run 的 Activity 仍未超时。
	clk.Advance(59 * time.Second)
	requireEventCount(t, mgr, newRunID, history.EventActivityFailed, 0)

	requireOldAttemptRejected(t, server, mgr, runID, oldTask)

	if _, err := server.HandleActivityStartedWithMetadata(newTask, time.Minute, 0); err != nil {
		t.Fatal(err)
	}
	if err := server.HandleActivityCompleted(context.Background(), newRunID, newTask.ScheduledEventID, newTask.Attempt, newTask.Stamp, map[string]any{"ok": true}); err != nil {
		t.Fatal(err)
	}
	requireEventCount(t, mgr, newRunID, history.EventActivityCompleted, 1)
	if state, _, _ := server.GetActivityState(newRunID, newTask.ScheduledEventID); state.Status != execution.ActivityStatusEnums.Completed {
		t.Fatalf("new run activity status = %s, want completed", state.Status)
	}
}

func TestResetUnstartedActivityScheduleToCloseRestartsAtReset(t *testing.T) {
	t.Parallel()
	server, mgr, activityTasks, clk := newTimeoutServer(t)
	runID, _ := scheduleTimedCommand(t, server, mgr, "reset-pending-s2c", history.Command{
		Type: history.CmdScheduleActivity, ActivityID: "charge", ActivityType: "slow",
		ScheduleToCloseTimeout: time.Minute, RetryPolicy: retryPolicy(3, time.Second),
	})
	waitForQueuedActivity(t, activityTasks, func(task protocol.Task) bool { return task.RunID == runID })
	closeSecondWorkflowTask(t, server, mgr, runID)
	clk.Advance(40 * time.Second)
	newRunID := resetLastWorkflowTask(t, server, runID)

	clk.Advance(time.Minute - time.Millisecond)
	requireEventCount(t, mgr, newRunID, history.EventActivityFailed, 0)
	clk.Advance(time.Millisecond)
	waitForEngineEventCount(t, mgr, newRunID, history.EventActivityFailed, 1, 30*time.Second)
}

func TestResetFailsStartedActivity(t *testing.T) {
	t.Parallel()
	server, mgr, activityTasks, _ := newTimeoutServer(t)
	runID, _ := scheduleTimedCommand(t, server, mgr, "reset-pending-started", history.Command{
		Type: history.CmdScheduleActivity, ActivityID: "charge", ActivityType: "slow",
		StartToCloseTimeout: time.Minute, RetryPolicy: retryPolicy(1, 0),
	})
	oldTask := waitForQueuedActivity(t, activityTasks, func(task protocol.Task) bool { return task.RunID == runID })
	// MaxAttempts=1：开始时立即写 ActivityStarted，分叉点上这个 Activity 已开始。
	if _, err := server.HandleActivityStartedWithMetadata(oldTask, time.Minute, 0); err != nil {
		t.Fatal(err)
	}
	if err := server.HandleActivityHeartbeat(runID, oldTask.ScheduledEventID, oldTask.Attempt, oldTask.Stamp, map[string]any{"offset": 7}); err != nil {
		t.Fatal(err)
	}
	closeSecondWorkflowTask(t, server, mgr, runID)

	newRunID := resetLastWorkflowTask(t, server, runID)

	events := mustEvents(t, mgr, newRunID)
	var failed *history.ActivityFailedEvent
	var startedID int64
	for i, event := range events {
		if event.ActivityStarted != nil && event.ActivityStarted.ScheduledEventID == oldTask.ScheduledEventID {
			startedID = event.ID
		}
		if event.ActivityFailed != nil {
			failed = event.ActivityFailed
			if i == 0 || events[i-1].WorkflowTaskFailed == nil {
				t.Fatalf("ActivityFailed must follow the reset marker: %+v", events)
			}
		}
	}
	if failed == nil || failed.ScheduledEventID != oldTask.ScheduledEventID || failed.StartedEventID != startedID || startedID == 0 {
		t.Fatalf("new run ActivityFailed = %+v (started %d), want the started attempt failed", failed, startedID)
	}
	if failed.Failure == nil || failed.Failure.Type != protocol.ResetWorkflowFailureType || !failed.Failure.NonRetryable ||
		failed.RetryState != "NonRetryableFailure" || fmt.Sprint(failed.LastHeartbeatDetails["offset"]) != "7" {
		t.Fatalf("ActivityFailed = %+v failure = %+v, want a non-retryable ResetWorkflowError with the heartbeat", failed, failed.Failure)
	}
	if _, ok, _ := server.GetActivityState(newRunID, oldTask.ScheduledEventID); ok {
		t.Fatal("a failed activity must not be carried into the new run")
	}
	if got := countEngineEvents(events, history.EventWorkflowTaskScheduled); got < 1 || events[len(events)-1].WorkflowTaskScheduled == nil {
		t.Fatalf("reset must schedule a workflow task after the failure: %+v", events)
	}
	if queued := activityTasks.snapshot(); len(queued) != 1 {
		t.Fatalf("queued activity tasks = %d, want only the original attempt", len(queued))
	}

	requireOldAttemptRejected(t, server, mgr, runID, oldTask)
}

func TestResetKeepsTimerDeadlines(t *testing.T) {
	t.Parallel()
	server, mgr, _, clk := newTimeoutServer(t)
	start := clk.Now()
	runID, wftID := startTimedActivityRun(t, server, mgr, "reset-pending-timer")
	if err := server.HandleWorkflowTaskCompleted(server.WorkflowTaskContext(context.Background(), runID, wftID), runID, wftID, []history.Command{
		{Type: history.CmdScheduleTimer, TimerID: "short", Delay: 20 * time.Second},
		{Type: history.CmdScheduleTimer, TimerID: "long", Delay: 2 * time.Minute},
	}, ""); err != nil {
		t.Fatal(err)
	}
	closeSecondWorkflowTask(t, server, mgr, runID)

	// short 在旧 Run 里分叉点之后触发；reset 时它在新 Run 里已过期。
	clk.Advance(30 * time.Second)
	waitForEngineEventCount(t, mgr, runID, history.EventTimerFired, 1, 30*time.Second)
	newRunID := resetLastWorkflowTask(t, server, runID)

	waitForEngineEventCount(t, mgr, newRunID, history.EventTimerFired, 1, 30*time.Second)
	fired := firedTimerIDs(t, mgr, newRunID)
	if len(fired) != 1 || fired[0] != "short" {
		t.Fatalf("fired timers right after reset = %v, want [short]", fired)
	}

	advanceTo(clk, start.Add(2*time.Minute-time.Millisecond))
	if fired := firedTimerIDs(t, mgr, newRunID); len(fired) != 1 {
		t.Fatalf("long timer fired before its original deadline: %v", fired)
	}
	advanceTo(clk, start.Add(2*time.Minute))
	waitForEngineEventCount(t, mgr, newRunID, history.EventTimerFired, 2, 30*time.Second)
}

func firedTimerIDs(t *testing.T, mgr execution.ExecutionManager, runID string) []string {
	t.Helper()
	var ids []string
	for _, event := range mustEvents(t, mgr, runID) {
		if event.TimerFired != nil {
			ids = append(ids, event.TimerFired.TimerID)
		}
	}
	return ids
}

// workflowTaskStartedAfter 返回 History 里 afterEventID 之后的第一个 WorkflowTaskStarted。
func workflowTaskStartedAfter(t *testing.T, mgr execution.ExecutionManager, runID string, afterEventID int64) int64 {
	t.Helper()
	for _, event := range mustEvents(t, mgr, runID) {
		if event.ID > afterEventID && event.WorkflowTaskStarted != nil {
			return event.ID
		}
	}
	t.Fatalf("run %s has no WorkflowTaskStarted after event %d", runID, afterEventID)
	return 0
}

// closeOpenWorkflowTask 以不带命令的决策完成 Run 当前打开的 Workflow Task。
func closeOpenWorkflowTask(t *testing.T, server *Server, runID string) {
	t.Helper()
	wftID := currentWFTScheduledID(t, server, runID)
	if err := server.HandleWorkflowTaskCompleted(server.WorkflowTaskContext(context.Background(), runID, wftID), runID, wftID, nil, ""); err != nil {
		t.Fatal(err)
	}
}

// Regression: reset 的 reset，分叉点早于上一次分叉。Activity 在 A 里、B 的分叉点之前就已完成，B 上没有它的 state 行；
// 把 B 分叉到 Activity 完成之前时，它按 History（ActivityScheduled）重建并重新派发。
func TestResetOfResetBeforeEarlierForkRebuildsActivityFromHistory(t *testing.T) {
	t.Parallel()
	server, mgr, activityTasks, _ := newTimeoutServer(t)
	runA, _ := scheduleTimedCommand(t, server, mgr, "reset-of-reset-activity", history.Command{
		Type: history.CmdScheduleActivity, ActivityID: "charge", ActivityType: "slow", Input: map[string]any{"amount": 3},
		StartToCloseTimeout: time.Minute, RetryPolicy: retryPolicy(3, time.Second),
	})
	task := waitForQueuedActivity(t, activityTasks, func(task protocol.Task) bool { return task.RunID == runA })
	closeSecondWorkflowTask(t, server, mgr, runA)
	if _, err := server.HandleActivityStartedWithMetadata(task, time.Minute, 0); err != nil {
		t.Fatal(err)
	}
	if err := server.HandleActivityCompleted(context.Background(), runA, task.ScheduledEventID, task.Attempt, task.Stamp, map[string]any{"ok": true}); err != nil {
		t.Fatal(err)
	}
	closeOpenWorkflowTask(t, server, runA)

	runB := resetLastWorkflowTask(t, server, runA)
	if states, _ := mgr.ListActivityStates(runB); len(states) != 0 {
		t.Fatalf("B forks after the activity completed; want no activity state, got %+v", states)
	}

	runC, err := server.ResetWorkflow(context.Background(), execution.ResetWorkflowRequest{
		RunID: runB, Reason: "earlier", ResetEventID: workflowTaskStartedAfter(t, mgr, runB, task.ScheduledEventID),
	})
	if err != nil {
		t.Fatalf("reset of the reset run before its fork point: %v", err)
	}
	state, ok, err := server.GetActivityState(runC, task.ScheduledEventID)
	if err != nil || !ok || !state.IsScheduled() || state.Attempt != 1 || state.ActivityType != "slow" || state.ActivityID != "charge" ||
		state.StartToCloseTimeoutMs != time.Minute.Milliseconds() || fmt.Sprint(state.Input["amount"]) != "3" {
		t.Fatalf("C activity state = %+v ok=%v err=%v, want the activity rebuilt from ActivityScheduled", state, ok, err)
	}
	waitForQueuedActivity(t, activityTasks, func(task protocol.Task) bool { return task.RunID == runC && task.Attempt == 1 })
}

// Regression: reset 的 reset 分叉到子 Workflow 关闭之前时被拒绝。子 Workflow 在 A 里、B 的分叉点之前就已关闭，
// B 上没有它的 state 行；按 History 判定，新分叉点上它尚未结束。
func TestResetOfResetBeforeChildClosedIsRejected(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, mgr := newServerForTest(t)
	runA, childStartedID, childRunID := startChildWorkflow(t, srv, mgr, "run-reset-of-reset-child")
	wftID := appendOpenWorkflowTaskForTest(t, mgr, runA)
	if err := srv.HandleWorkflowTaskCompleted(srv.WorkflowTaskContext(ctx, runA, wftID), runA, wftID, nil, ""); err != nil {
		t.Fatal(err)
	}
	if err := srv.completeWorkflow(childRunID, nil); err != nil {
		t.Fatal(err)
	}
	waitForEngineEventCount(t, mgr, runA, history.EventChildWorkflowCompleted, 1, 30*time.Second)
	closeOpenWorkflowTask(t, srv, runA)

	runB := resetLastWorkflowTask(t, srv, runA)
	if states, _ := mgr.ListChildWorkflowStates(runB); len(states) != 0 {
		t.Fatalf("B carries no child state, got %+v", states)
	}
	_, err := srv.ResetWorkflow(ctx, execution.ResetWorkflowRequest{
		RunID: runB, Reason: "earlier", ResetEventID: workflowTaskStartedAfter(t, mgr, runB, childStartedID),
	})
	if err == nil || !strings.Contains(err.Error(), "pending child workflows") {
		t.Fatalf("reset before the child closed: err = %v, want pending child workflows", err)
	}
	if status, _ := srv.GetRunStatus(runB); status != history.StatusRunning {
		t.Fatalf("a rejected reset must leave B running, got %s", status)
	}
}
