package persistence

import (
	"context"
	"fmt"
	"strings"

	"gorm.io/gorm"
	"slices"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// 直接写入的 Run 截止时间与 timer 截止时间带亚毫秒部分时，落库前向下截到毫秒（MySQL 的 DATETIME(3) 会把它舍入到下一
// 毫秒，持久化的截止时间晚于进程内的值，扫描按 <= now 读出、handler 却判为未到期，即 T5）。
func TestDueColumnsTruncateSubMillisecondDeadlines(t *testing.T) {
	t.Parallel()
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

// ListDueItems 的 sticky 回落段没有自己的到期列：它在 open WFT 调度时间上做范围扫描，必须走
// idx_wf_exec_states_sticky_open_wft（调度时间在第一列，sticky_worker_identity 在同一索引里过滤）。换成全表扫描或别的索引
// 时，扫描器每个周期都要读全部 execution state 行。
func TestListDueItemsStickySegmentUsesOpenWorkflowTaskIndex(t *testing.T) {
	t.Parallel()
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
