package persistence

import (
	"context"
	"fmt"
	"strings"

	"gorm.io/gorm"
	"slices"
	"testing"
	"time"

	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// 直接写入的 Run 截止时间与 timer 截止时间带亚毫秒部分时，落库前向下截到毫秒（MySQL 的 DATETIME(3) 会把它舍入到下一
// 毫秒，持久化的截止时间晚于进程内的值，扫描按 <= now 读出、handler 却判为未到期，即 T5）。
func TestDueColumnsTruncateSubMillisecondDeadlines(t *testing.T) {
	store := newTestStore(t)
	due := time.Date(2026, 11, 10, 9, 0, 0, 0, time.UTC)
	subMilli := due.Add(600 * time.Microsecond)
	run := execution.NewRun(execution.NewRunOptions{ID: "run-submilli", WorkflowID: "wf-submilli", WorkflowConfigVersion: "v1", CreatedAt: due.Add(-time.Hour), DeadlineAt: &subMilli})
	run.RunDeadlineAt = &subMilli
	if err := store.Executions.RunInTx(func(tx execution.ExecutionTx) error {
		if err := tx.CreateRun(rootBranch(t, run)); err != nil {
			return err
		}
		if _, err := tx.GetWorkflowExecutionStateForUpdate(run.ID); err != nil {
			return err
		}
		return tx.UpsertTimerState(&execution.TimerState{
			RunID: run.ID, ScheduledEventID: 3, TimerID: "t", Kind: execution.TimerKindEnums.UserTimer,
			Deadline: subMilli, Status: execution.TimerStatusEnums.Scheduled, CreatedAt: due, UpdatedAt: due,
		})
	}); err != nil {
		t.Fatal(err)
	}
	items, err := store.Executions.ListDueItems(due, 10)
	if err != nil {
		t.Fatal(err)
	}
	var kinds []string
	for _, item := range items {
		if !item.Deadline.Equal(due) {
			t.Errorf("%s deadline = %v, want %v", item.Kind, item.Deadline, due)
		}
		kinds = append(kinds, string(item.Kind))
	}
	slices.Sort(kinds)
	if want := []string{"run_execution_timeout", "run_timeout", "timer"}; !slices.Equal(kinds, want) {
		t.Fatalf("due kinds at %v = %v, want %v", due, kinds, want)
	}
}

// 上一版本副本不写到期列：它 started 的 WFT 没有 workflow_task_timeout_at、它让 Run 进入的 blocked 没有
// workflow_task_retry_at，由 ListUnindexedDueRunIDs 选出；它关闭了本版本 started 的 WFT、清除了 blocked 时留下旧的到期
// 时间。加锁读到这一行的本版本事务在提交前把两个到期列改写正确（dueColumnsStale）。
func TestDueColumnsWrittenByOlderVersionAreRepaired(t *testing.T) {
	store := newTestStore(t)
	mgr := store.Executions
	due := time.Date(2026, 11, 10, 9, 0, 0, 0, time.UTC)
	setColumn := func(runID, column string, value any) {
		t.Helper()
		if err := store.db.Exec("UPDATE tenuto_execution_states SET "+column+" = ? WHERE run_id = ?", value, runID).Error; err != nil {
			t.Fatal(err)
		}
	}
	touch := func(runID string) {
		t.Helper()
		if err := mgr.RunInTx(func(tx execution.ExecutionTx) error {
			_, err := tx.GetWorkflowExecutionStateForUpdate(runID)
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	requireUnindexed := func(want ...string) {
		t.Helper()
		got, err := mgr.ListUnindexedDueRunIDs(10)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("ListUnindexedDueRunIDs = %v, want %v", got, want)
		}
	}
	dueRuns := func(before time.Time) map[string]execution.DueItemKind {
		t.Helper()
		items, err := mgr.ListDueItems(before, 100)
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]execution.DueItemKind{}
		for _, item := range items {
			got[item.RunID] = item.Kind
		}
		return got
	}

	// started 的 WFT：本版本写下到期列；上一版本写下的行（列为 NULL）由 ListUnindexedDueRunIDs 选出。
	createTestRun(t, store, "run-started")
	scheduled, _, err := mgr.AppendWorkflowTaskScheduled("run-started", "run-started", "run-started", historypkg.NewWorkflowTaskScheduledEvent(1000))
	if err != nil {
		t.Fatal(err)
	}
	started := historypkg.NewWorkflowTaskStartedEvent(scheduled, "worker", "build", 0)
	started.Timestamp = due.Add(-10 * time.Second)
	started.WorkflowTaskStarted.TimeoutMs = 10_000
	if _, err := mgr.Append("run-started", "run-started", "run-started", started); err != nil {
		t.Fatal(err)
	}
	if got := dueRuns(due)["run-started"]; got != execution.DueWorkflowTaskTimeout {
		t.Fatalf("started workflow task due kind = %q, want %q", got, execution.DueWorkflowTaskTimeout)
	}
	setColumn("run-started", "workflow_task_timeout_at", nil)
	requireUnindexed("run-started")

	// blocked：直接追加的失败没有重试时刻（同上一版本写下的行）。
	createTestRun(t, store, "run-blocked")
	failedWFT, _, err := mgr.AppendWorkflowTaskScheduled("run-blocked", "run-blocked", "run-blocked", historypkg.NewWorkflowTaskScheduledEvent(1000))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := mgr.AppendWorkflowTaskClosed("run-blocked", "run-blocked", "run-blocked", historypkg.NewWorkflowTaskFailedEvent(historypkg.WorkflowTaskFailedEvent{
		ScheduledEventID: failedWFT, Cause: "workflow_panic",
	})); err != nil {
		t.Fatal(err)
	}
	requireUnindexed("run-blocked", "run-started")

	// 旧的到期时间：没有 started WFT、不在 blocked 的 Run 留着两个到期列。
	createTestRun(t, store, "run-stale")
	setColumn("run-stale", "workflow_task_timeout_at", due.Add(-time.Minute))
	setColumn("run-stale", "workflow_task_retry_at", due.Add(-time.Minute))
	if got := dueRuns(due)["run-stale"]; got == "" {
		t.Fatal("stale due columns are not listed (the test setup did not take effect)")
	}

	// 加锁读到这些行的事务（扫描触发的 handler 就是这样）把到期列改写正确。
	touch("run-started")
	touch("run-stale")
	requireUnindexed("run-blocked")
	got := dueRuns(due)
	if got["run-started"] != execution.DueWorkflowTaskTimeout {
		t.Fatalf("repaired started workflow task due kind = %q, want %q", got["run-started"], execution.DueWorkflowTaskTimeout)
	}
	if kind, listed := got["run-stale"]; listed {
		t.Fatalf("stale due column still listed after a locking transaction: %q", kind)
	}
}

// ListDueItems 的 sticky 回落段没有自己的到期列：它在 open WFT 调度时间上做范围扫描，必须走
// idx_wf_exec_states_sticky_open_wft（调度时间在第一列，sticky_worker_identity 在同一索引里过滤）。换成全表扫描或别的索引
// 时，扫描器每个周期都要读全部 execution state 行。
func TestListDueItemsStickySegmentUsesOpenWorkflowTaskIndex(t *testing.T) {
	store := requireMySQL(t)
	var captured string
	var vars []any
	capture := func(tx *gorm.DB) {
		if sql := tx.Statement.SQL.String(); strings.Contains(sql, "UNION ALL") {
			captured, vars = sql, append([]any(nil), tx.Statement.Vars...)
		}
	}
	callbacks := store.db.WithContext(context.Background()).Callback()
	if err := callbacks.Query().After("gorm:query").Register("plan:capture-due", capture); err != nil {
		t.Fatal(err)
	}
	if err := callbacks.Row().After("gorm:row").Register("plan:capture-due-row", capture); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Executions.ListDueItems(time.Now(), 10); err != nil {
		t.Fatal(err)
	}
	if captured == "" {
		t.Fatal("ListDueItems issued no UNION ALL query")
	}
	var plan []map[string]any
	if err := store.db.Raw("EXPLAIN "+captured, vars...).Scan(&plan).Error; err != nil {
		t.Fatal(err)
	}
	for _, row := range plan {
		if fmt.Sprint(row["table"]) == "tenuto_execution_states" && fmt.Sprint(row["key"]) == "idx_wf_exec_states_sticky_open_wft" {
			return
		}
	}
	t.Fatalf("no segment of ListDueItems reads tenuto_execution_states through idx_wf_exec_states_sticky_open_wft: %v\n%s", plan, captured)
}
