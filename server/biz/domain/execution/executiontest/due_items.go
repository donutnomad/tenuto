package executiontest

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// DueItemsContract 断言 ListDueItems 每种到期事项各按自己的到期列返回截止时间在 dueBefore 或之前（<=）的事项：毫秒边界上
// 截止时间等于 dueBefore 的返回、早 1ms 的 dueBefore 不返回。由领域层从带亚毫秒部分的时刻推导的截止时间（Activity 超时、
// WFT 超时、WFT 失败退避）先向下截到毫秒（DueTime；MySQL 的 DATETIME(3) 不会把它舍入到下一毫秒，修 T5）；直接写入的 Run
// 截止时间与 timer 截止时间的截断由 MySQL 后端的专项测试覆盖。WFT 的两个到期列随生命周期写入与清空；已结束的 Run、
// 已触发的 timer、已结束的 Activity 不返回；limit 对每一种分别生效。
func DueItemsContract(t *testing.T, newManager func(t *testing.T) execution.ExecutionManager) {
	manager := newManager(t)
	f := dueFixture{t: t, manager: manager}
	// due 是全部事项的截止时间（毫秒对齐）；subMilli 在它之后不到 1ms，写入时截到 due。
	due := contractNow.Add(time.Hour)
	subMilli := due.Add(600 * time.Microsecond)
	later := due.Add(time.Hour)

	f.newRun("run-exec", &due, nil)
	f.newRun("run-run", nil, &due)
	f.newRun("run-late", &later, &later)
	f.newRun("run-timer", nil, nil)
	f.timer("run-timer", 3, due, execution.TimerStatusEnums.Scheduled)
	f.timer("run-timer", 4, due, execution.TimerStatusEnums.Fired)
	f.timer("run-timer", 7, later, execution.TimerStatusEnums.Scheduled)
	// Scheduled 的 Activity：ScheduleToStart 从可派发时刻（ScheduledTime）起算；Started 的：StartToClose 从开始时刻起算。
	f.newRun("run-activity", nil, nil)
	f.scheduledActivity("run-activity", 5, subMilli.Add(-time.Minute), nil, time.Minute)
	f.startedActivity("run-activity", 6, subMilli.Add(-time.Hour), 0)
	// WFT 超时：started 的 WFT 在 subMilli - 10s 开始，start-to-close 10s。
	f.newRun("run-wft-timeout", nil, nil)
	timeoutWFT := f.scheduleWorkflowTask("run-wft-timeout")
	f.startWorkflowTask("run-wft-timeout", timeoutWFT, subMilli.Add(-10*time.Second), 10*time.Second)
	// WFT 失败退避：失败在 subMilli - 2s，退避第一档 2s。
	f.newRun("run-wft-retry", nil, nil)
	retryWFT := f.scheduleWorkflowTask("run-wft-retry")
	f.startWorkflowTask("run-wft-retry", retryWFT, subMilli.Add(-3*time.Second), time.Minute)
	f.failWorkflowTask("run-wft-retry", retryWFT, subMilli.Add(-2*time.Second), 2*time.Second)
	// 已结束的 Run：截止时间到了也不返回；Run 结束的事务把 timer 与 Activity 转 run_closed。
	f.newRun("run-closed", &due, &due)
	f.timer("run-closed", 3, due, execution.TimerStatusEnums.Scheduled)
	f.startedActivity("run-closed", 5, due.Add(-time.Hour), 0)
	f.closeRun("run-closed")

	want := []execution.DueItem{
		{Kind: execution.DueRunExecutionTimeout, RunID: "run-exec", Deadline: due},
		{Kind: execution.DueRunTimeout, RunID: "run-run", Deadline: due},
		{Kind: execution.DueTimer, RunID: "run-timer", ScheduledEventID: 3, Deadline: due},
		{Kind: execution.DueActivityTimeout, RunID: "run-activity", ScheduledEventID: 5, Deadline: due},
		{Kind: execution.DueActivityTimeout, RunID: "run-activity", ScheduledEventID: 6, Deadline: due},
		{Kind: execution.DueWorkflowTaskTimeout, RunID: "run-wft-timeout", ScheduledEventID: timeoutWFT, Deadline: due},
		{Kind: execution.DueWorkflowTaskRetry, RunID: "run-wft-retry", Deadline: due},
	}
	f.requireDueItems(due, 100, want...)
	f.requireDueItems(due.Add(-time.Millisecond), 100)
	// 每种至多 limit 条：run-late 的两个截止时间与 run-timer 的第二个 timer 进入窗口，每种只返回最早的一条。
	f.requireDueItems(later, 1, want...)
	f.requireDueItems(later, 2, append(slices.Clone(want),
		execution.DueItem{Kind: execution.DueRunExecutionTimeout, RunID: "run-late", Deadline: later},
		execution.DueItem{Kind: execution.DueRunTimeout, RunID: "run-late", Deadline: later},
		execution.DueItem{Kind: execution.DueTimer, RunID: "run-timer", ScheduledEventID: 7, Deadline: later})...)

	// 到期列随生命周期清空：超时关闭 started 的 WFT 清空 workflow_task_timeout_at；调度重试的 WFT 让 Run 离开 blocked、
	// 清空 workflow_task_retry_at。
	if _, _, err := manager.AppendWorkflowTaskClosed("run-wft-timeout", "run-wft-timeout", "run-wft-timeout",
		history.NewWorkflowTaskTimedOutEvent(timeoutWFT, "workflow task start-to-close timeout")); err != nil {
		t.Fatal(err)
	}
	f.scheduleWorkflowTask("run-wft-retry")
	f.requireDueItems(due, 100, want[:5]...)
}

// dueFixture 是到期索引契约测试构造 Run、timer、Activity 与 WFT 的辅助。
type dueFixture struct {
	t       *testing.T
	manager execution.ExecutionManager
}

// newRun 新建 Running 的 Run，deadline 与 runDeadline 是执行截止时间与 Run 截止时间（nil 表示没有）。
func (f dueFixture) newRun(runID string, deadline, runDeadline *time.Time) {
	f.t.Helper()
	run := execution.NewRun(execution.NewRunOptions{ID: runID, WorkflowID: "wf-" + runID, WorkflowConfigVersion: "v1", CreatedAt: contractNow, DeadlineAt: deadline})
	run.RunDeadlineAt = runDeadline
	createRun(f.t, f.manager, run)
}

func (f dueFixture) timer(runID string, scheduledEventID int64, deadline time.Time, status execution.TimerStatus) {
	f.t.Helper()
	inTx(f.t, f.manager, func(tx execution.ExecutionTx) error {
		return tx.UpsertTimerState(&execution.TimerState{
			RunID: runID, ScheduledEventID: scheduledEventID, TimerID: "t", Deadline: deadline, Status: status,
			Kind: execution.TimerKindEnums.UserTimer, CreatedAt: contractNow, UpdatedAt: contractNow,
		})
	})
}

// scheduledActivity 写一个 Scheduled 的 Activity：scheduledAt 调度，nextAttemptAt 是重试退避（nil 表示没有），
// scheduleToStart 是 ScheduleToStart 超时（0 表示没有）。
func (f dueFixture) scheduledActivity(runID string, scheduledEventID int64, scheduledAt time.Time, nextAttemptAt *time.Time, scheduleToStart time.Duration) {
	f.t.Helper()
	inTx(f.t, f.manager, func(tx execution.ExecutionTx) error {
		return tx.UpsertActivityState(&execution.ActivityState{
			RunID: runID, ScheduledEventID: scheduledEventID, ActivityID: "a", ActivityType: "A", TaskQueue: "q",
			Attempt: 1, Stamp: 1, Status: execution.ActivityStatusEnums.Scheduled, ScheduledTime: scheduledAt,
			NextAttemptAt: nextAttemptAt, ScheduleToStartTimeoutMs: scheduleToStart.Milliseconds(), CreatedAt: scheduledAt, UpdatedAt: scheduledAt,
		})
	})
}

// startedActivity 写一个 Started 的 Activity：attempt 在 startedAt 开始，StartToClose 1h，心跳超时 heartbeat（0 表示没有）。
func (f dueFixture) startedActivity(runID string, scheduledEventID int64, startedAt time.Time, heartbeat time.Duration) {
	f.t.Helper()
	inTx(f.t, f.manager, func(tx execution.ExecutionTx) error {
		return tx.UpsertActivityState(&execution.ActivityState{
			RunID: runID, ScheduledEventID: scheduledEventID, ActivityID: "a", ActivityType: "A", TaskQueue: "q",
			Attempt: 1, Stamp: 1, StartedEventID: execution.TransientEventID, Status: execution.ActivityStatusEnums.Started,
			ScheduledTime: startedAt, StartedTime: &startedAt, WorkerIdentity: "w",
			StartToCloseTimeoutMs: time.Hour.Milliseconds(), HeartbeatTimeoutMs: heartbeat.Milliseconds(),
			CreatedAt: startedAt, UpdatedAt: startedAt,
		})
	})
}

func (f dueFixture) scheduleWorkflowTask(runID string) int64 {
	f.t.Helper()
	id, _, err := f.manager.AppendWorkflowTaskScheduled(runID, runID, runID, history.NewWorkflowTaskScheduledEvent(1000))
	if err != nil {
		f.t.Fatal(err)
	}
	return id
}

func (f dueFixture) startWorkflowTask(runID string, scheduledEventID int64, at time.Time, timeout time.Duration) {
	f.t.Helper()
	started := history.NewWorkflowTaskStartedEvent(scheduledEventID, "worker-1", "build-1", 0)
	started.Timestamp = at
	started.WorkflowTaskStarted.TimeoutMs = timeout.Milliseconds()
	if _, err := f.manager.Append(runID, runID, runID, started); err != nil {
		f.t.Fatal(err)
	}
}

// failWorkflowTask 以 RecordWorkflowTaskFailure 在 at（零值取存储时钟）失败 WFT，Run 进入 blocked，退避第一档为 base
// （0 取默认值）。
func (f dueFixture) failWorkflowTask(runID string, scheduledEventID int64, at time.Time, base time.Duration) {
	f.t.Helper()
	failed := history.NewWorkflowTaskFailedEvent(history.WorkflowTaskFailedEvent{ScheduledEventID: scheduledEventID, Cause: "workflow_panic", Reason: "panic"})
	failed.Timestamp = at
	inTx(f.t, f.manager, func(tx execution.ExecutionTx) error {
		run, err := tx.GetRunForUpdate(runID)
		if err != nil {
			return err
		}
		_, _, err = execution.RecordWorkflowTaskFailure(tx, run, runID, runID, failed, base, 0)
		return err
	})
}

// closeRun 以 WorkflowCompleted 结束 Run，同一事务把未结束的 Activity 与 timer 转 run_closed。
func (f dueFixture) closeRun(runID string) {
	f.t.Helper()
	closed, err := f.manager.Get(runID)
	if err != nil {
		f.t.Fatal(err)
	}
	inTx(f.t, f.manager, func(tx execution.ExecutionTx) error {
		if _, err := tx.Append(runID, runID, runID, history.NewWorkflowCompletedEvent(nil)); err != nil {
			return err
		}
		if err := closed.MarkTerminal(history.StatusCompleted, nil); err != nil {
			return err
		}
		if err := tx.UpdateRun(closed); err != nil {
			return err
		}
		if err := tx.CloseScheduledTimers(runID); err != nil {
			return err
		}
		return tx.CloseOpenActivities(runID)
	})
}

func (f dueFixture) requireDueItems(dueBefore time.Time, limit int, want ...execution.DueItem) {
	f.t.Helper()
	got, err := f.manager.ListDueItems(dueBefore, limit)
	if err != nil {
		f.t.Fatal(err)
	}
	key := func(item execution.DueItem) string {
		return fmt.Sprintf("%s/%s/%d@%s", item.Kind, item.RunID, item.ScheduledEventID, item.Deadline.UTC().Format(time.RFC3339Nano))
	}
	gotKeys, wantKeys := make([]string, len(got)), make([]string, len(want))
	for i, item := range got {
		gotKeys[i] = key(item)
	}
	for i, item := range want {
		wantKeys[i] = key(item)
	}
	slices.Sort(gotKeys)
	slices.Sort(wantKeys)
	if !slices.Equal(gotKeys, wantKeys) {
		f.t.Fatalf("ListDueItems(%s, %d):\n got %v\nwant %v", dueBefore.Format(time.RFC3339Nano), limit, gotKeys, wantKeys)
	}
	for i := 1; i < len(got); i++ {
		if got[i].Deadline.Before(got[i-1].Deadline) {
			f.t.Fatalf("ListDueItems not sorted by deadline: %v", gotKeys)
		}
	}
}
