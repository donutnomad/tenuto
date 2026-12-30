package engine

import (
	"context"
	"errors"
	"maps"
	"sync/atomic"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// 本文件固定 Activity 投递意图（outbox 行）的写入点与快路径：调度、开始、重试退避、交还、Reset、取消未开始的
// Activity、契约拒绝。

// activityRunTasks 返回 runID 的 Activity 投递意图，按 scheduled event ID 索引。
func activityRunTasks(t *testing.T, mgr execution.ExecutionManager, runID string) map[int64]*execution.RunTask {
	t.Helper()
	tasks, err := mgr.ListDueRunTasks(time.Date(9000, 1, 1, 0, 0, 0, 0, time.UTC), 1000)
	if err != nil {
		t.Fatal(err)
	}
	rows := make(map[int64]*execution.RunTask)
	for _, task := range tasks {
		if task.RunID == runID && task.Kind == execution.RunTaskActivityTask {
			rows[task.ScheduledEventID] = task
		}
	}
	return rows
}

// 退避在本地 timer 窗口（runTaskLocalTimerWindow）之内：快路径挂 timer，到期由提交副本投递并记一次投递，不等扫描。
func TestActivityTaskIntentShortRetryUsesLocalTimer(t *testing.T) {
	t.Parallel()
	const backoff = time.Second
	server, mgr, activityTasks, clk := newTimeoutServer(t)
	runID, _ := scheduleTimedCommand(t, server, mgr, "intent-short-retry", history.Command{
		Type: history.CmdScheduleActivity, ActivityID: "step", ActivityType: "slow", StartToCloseTimeout: time.Hour, RetryPolicy: retryPolicy(3, backoff),
	})
	first := waitForQueuedActivity(t, activityTasks, func(task protocol.Task) bool { return task.Attempt == 1 })
	if _, err := server.HandleActivityStartedWithMetadata(first, 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := server.HandleActivityFailed(context.Background(), runID, first.ScheduledEventID, 1, first.Stamp, protocol.Failure{Message: "boom"}); err != nil {
		t.Fatal(err)
	}
	st, _, err := mgr.GetActivityState(runID, first.ScheduledEventID)
	if err != nil {
		t.Fatal(err)
	}
	if deadline, armed := server.timers.Deadline(activityTimerRef(timerActivityTask, runID, first.ScheduledEventID)); !armed || !deadline.Equal(*st.NextAttemptAt) {
		t.Fatalf("delivery timer armed=%v deadline=%v, want %v", armed, deadline, *st.NextAttemptAt)
	}
	clk.Advance(backoff)
	retry := waitForQueuedActivity(t, activityTasks, func(task protocol.Task) bool { return task.Attempt == 2 })
	if retry.Stamp != st.Stamp {
		t.Fatalf("retry stamp = %d, want %d", retry.Stamp, st.Stamp)
	}
	waitFor(t, "retry delivery recorded", func() bool {
		row := activityRunTasks(t, mgr, runID)[first.ScheduledEventID]
		return row != nil && row.Deliveries == 1
	})
}

// 调度写立即行并由快路径投递；开始删除它；失败重试写延迟行（fire_at = NextAttemptAt）。退避超出本地 timer 窗口时快路径
// 不挂 timer，由兜底扫描在 fire_at 之后投递。
func TestActivityTaskIntentScheduleStartRetry(t *testing.T) {
	t.Parallel()
	const backoff = 30 * time.Second
	server, mgr, activityTasks, clk := newTimeoutServer(t)
	runID, _ := scheduleTimedCommand(t, server, mgr, "intent-retry", history.Command{
		Type: history.CmdScheduleActivity, ActivityID: "step", ActivityType: "slow", StartToCloseTimeout: time.Hour, RetryPolicy: retryPolicy(3, backoff),
	})
	first := waitForQueuedActivity(t, activityTasks, func(task protocol.Task) bool { return task.Attempt == 1 })
	row := activityRunTasks(t, mgr, runID)[first.ScheduledEventID]
	if row == nil || row.Attempt != 1 || row.Stamp != 1 || row.Deliveries != 1 || row.LastDeliveredAt == nil {
		t.Fatalf("intent after scheduling = %+v, want attempt 1 stamp 1 delivered once", row)
	}

	if _, err := server.HandleActivityStartedWithMetadata(first, 0, 0); err != nil {
		t.Fatal(err)
	}
	if rows := activityRunTasks(t, mgr, runID); len(rows) != 0 {
		t.Fatalf("intent after start = %+v, want deleted", rows)
	}

	if err := server.HandleActivityFailed(context.Background(), runID, first.ScheduledEventID, 1, first.Stamp, protocol.Failure{Message: "boom"}); err != nil {
		t.Fatal(err)
	}
	st, _, err := mgr.GetActivityState(runID, first.ScheduledEventID)
	if err != nil {
		t.Fatal(err)
	}
	row = activityRunTasks(t, mgr, runID)[first.ScheduledEventID]
	if row == nil || row.Attempt != 2 || row.Stamp != st.Stamp || row.Deliveries != 0 || !row.FireAt.Equal(execution.RunTaskTime(*st.NextAttemptAt)) {
		t.Fatalf("intent after retryable failure = %+v, want attempt 2 delayed to %v", row, *st.NextAttemptAt)
	}
	if _, armed := server.timers.Deadline(activityTimerRef(timerActivityTask, runID, first.ScheduledEventID)); armed {
		t.Fatalf("a %v backoff is beyond the local timer window; the scanner delivers it", backoff)
	}

	clk.Advance(backoff - time.Millisecond)
	if _, err := server.ScanDue(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(activityTasks.snapshot()) != 1 {
		t.Fatal("attempt 2 delivered before its backoff")
	}
	clk.Advance(time.Millisecond)
	if _, err := server.ScanDue(context.Background()); err != nil {
		t.Fatal(err)
	}
	retry := waitForQueuedActivity(t, activityTasks, func(task protocol.Task) bool { return task.Attempt == 2 })
	if retry.Stamp != st.Stamp {
		t.Fatalf("retry stamp = %d, want %d", retry.Stamp, st.Stamp)
	}
	waitFor(t, "retry delivery recorded", func() bool {
		row := activityRunTasks(t, mgr, runID)[first.ScheduledEventID]
		return row != nil && row.Deliveries == 1
	})
}

// 交还与 Reset 改写意图（新 stamp、立即行）并立即投递；取消未开始的 Activity 删除意图。
func TestActivityTaskIntentReleaseResetCancel(t *testing.T) {
	t.Parallel()
	server, mgr, activityTasks, _ := newTimeoutServer(t)
	runID, _ := scheduleTimedCommand(t, server, mgr, "intent-release", history.Command{
		Type: history.CmdScheduleActivity, ActivityID: "step", ActivityType: "slow", StartToCloseTimeout: time.Hour, RetryPolicy: retryPolicy(3, time.Minute),
	})
	first := waitForQueuedActivity(t, activityTasks, func(task protocol.Task) bool { return task.Attempt == 1 })
	sev := first.ScheduledEventID
	if _, err := server.HandleActivityStartedWithMetadata(first, 0, 0); err != nil {
		t.Fatal(err)
	}

	if err := server.HandleActivityReleased(context.Background(), runID, sev, 1, first.Stamp); err != nil {
		t.Fatal(err)
	}
	released := waitForQueuedActivity(t, activityTasks, func(task protocol.Task) bool { return task.Stamp == first.Stamp+1 })
	if row := activityRunTasks(t, mgr, runID)[sev]; row == nil || row.Stamp != released.Stamp || row.Attempt != 1 || row.Deliveries != 1 {
		t.Fatalf("intent after release = %+v, want stamp %d delivered once", row, released.Stamp)
	}

	if err := server.ResetActivity("", runID, "step", execution.ResetActivityOptions{Reason: "redo"}); err != nil {
		t.Fatal(err)
	}
	reset := waitForQueuedActivity(t, activityTasks, func(task protocol.Task) bool { return task.Stamp == released.Stamp+1 })
	if row := activityRunTasks(t, mgr, runID)[sev]; row == nil || row.Stamp != reset.Stamp || row.Deliveries != 1 {
		t.Fatalf("intent after reset = %+v, want stamp %d delivered once", row, reset.Stamp)
	}

	wftID := appendOpenWorkflowTaskForTest(t, mgr, runID)
	if err := server.HandleWorkflowTaskCompleted(server.WorkflowTaskContext(context.Background(), runID, wftID), runID, wftID,
		[]history.Command{{Type: history.CmdRequestCancelActivity, ActivityID: "step"}}, ""); err != nil {
		t.Fatal(err)
	}
	if st, _, _ := mgr.GetActivityState(runID, sev); st.Status != execution.ActivityStatusEnums.Cancelled {
		t.Fatalf("activity status = %s, want cancelled", st.Status)
	}
	if rows := activityRunTasks(t, mgr, runID); len(rows) != 0 {
		t.Fatalf("intent after cancelling the unstarted activity = %+v, want deleted", rows)
	}
}

// failingRunReads 让 Run 的读取在 fail 为真时出错，其余操作照常。
type failingRunReads struct {
	*memory.ExecutionManager
	fail atomic.Bool
}

func (m *failingRunReads) Get(runID string) (*execution.Run, error) {
	if m.fail.Load() {
		return nil, errors.New("too many connections")
	}
	return m.ExecutionManager.Get(runID)
}

// 投递时读不到 Run：快路径与扫描都不投出缺少 Workflow ID 与 header 的任务，意图推后；读取恢复后扫描投出完整的任务。
func TestActivityTaskWaitsForAReadableRun(t *testing.T) {
	t.Parallel()
	mgr := &failingRunReads{ExecutionManager: memory.NewExecutionManager()}
	activityTasks := newTestTaskQueue()
	server, clk := newFakeClockServer(mgr, newTestTaskQueue(), activityTasks)
	mgr.WithClock(clk)
	t.Cleanup(server.Stop)
	header := map[string]string{"tenant": "acme"}
	ref, err := server.Definitions().RegisterWorkflowInNamespace(protocol.DefaultNamespace, contractWorkflowConfig("unreadable-run", nil))
	if err != nil {
		t.Fatal(err)
	}
	run := &execution.Run{ID: "run-unreadable", Namespace: protocol.DefaultNamespace, WorkflowID: "unreadable-run", WorkflowType: ref.WorkflowType,
		WorkflowConfigVersion: ref.Version, Header: header, Status: history.StatusRunning, CreatedAt: clk.Now()}
	createStartedRunForTest(t, mgr, run)
	wftID := appendOpenWorkflowTaskForTest(t, mgr, run.ID)
	if err := server.HandleWorkflowTaskCompleted(server.WorkflowTaskContext(context.Background(), run.ID, wftID), run.ID, wftID, []history.Command{{
		Type: history.CmdScheduleActivity, ActivityID: "step", ActivityType: "slow", StartToCloseTimeout: time.Hour, RetryPolicy: retryPolicy(3, 30*time.Second),
	}}, ""); err != nil {
		t.Fatal(err)
	}
	first := waitForQueuedActivity(t, activityTasks, func(task protocol.Task) bool { return task.Attempt == 1 })
	if _, err := server.HandleActivityStartedWithMetadata(first, 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := server.HandleActivityFailed(context.Background(), run.ID, first.ScheduledEventID, 1, first.Stamp, protocol.Failure{Message: "boom"}); err != nil {
		t.Fatal(err)
	}
	clk.Advance(30 * time.Second)
	intent := activityRunTasks(t, mgr, run.ID)[first.ScheduledEventID]

	mgr.fail.Store(true)
	server.deliverActivityTask(context.Background(), intent)
	clk.Advance(execution.RunTaskFastPathGrace)
	_, _ = server.ScanDue(context.Background())
	if queued := activityTasks.snapshot(); len(queued) != 1 {
		t.Fatalf("a task was delivered while its run could not be read: %+v", queued[1:])
	}
	if intent := activityRunTasks(t, mgr, run.ID)[first.ScheduledEventID]; intent == nil || intent.Deliveries != 0 {
		t.Fatalf("intent = %+v, want kept and undelivered", intent)
	}

	mgr.fail.Store(false)
	clk.Advance(execution.RunTaskFastPathGrace)
	if _, err := server.ScanDue(context.Background()); err != nil {
		t.Fatal(err)
	}
	retry := waitForQueuedActivity(t, activityTasks, func(task protocol.Task) bool { return task.Attempt == 2 })
	if retry.WorkflowID != "unreadable-run" || !maps.Equal(retry.Header, header) {
		t.Fatalf("delivered task: workflow id %q, header %v", retry.WorkflowID, retry.Header)
	}
}
