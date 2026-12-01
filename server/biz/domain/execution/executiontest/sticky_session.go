package executiontest

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/domain/sticky"
)

// StickySessionContract 是 execution.StickySessionStore 与 ExecutionTx 会话读写的契约，两个后端共用：会话只经事务的
// UpdateStickySession 改写，与事件追加互不覆盖；事务回滚时会话不变；sticky 回落事务（FallBackStickySession）只在期限
// 已过或会话已失效时清除会话，已领取的 WFT 不动；到期索引的 sticky 回落段（DueStickyFallback）只选会话有 Worker、open WFT
// 尚未领取且期限（调度时间截到毫秒加 sticky.ScheduleToStartTimeout）不晚于给定时刻的 Run。
func StickySessionContract(t *testing.T, newManager func(t *testing.T) execution.ExecutionManager) {
	manager := newManager(t)
	base := contractNow.Truncate(time.Millisecond)
	start := func(runID string) {
		t.Helper()
		createContractRun(t, manager, runID)
		if _, err := manager.Append(runID, runID, runID, history.NewWorkflowStartedEvent(nil, runID, "", "wf-"+runID, "flow", 0)); err != nil {
			t.Fatal(err)
		}
	}
	schedule := func(runID string, at time.Time) int64 {
		t.Helper()
		event := history.NewWorkflowTaskScheduledEvent(1000)
		event.Timestamp = at
		id, inserted, err := manager.AppendWorkflowTaskScheduled(runID, runID, runID, event)
		if err != nil || !inserted {
			t.Fatalf("schedule workflow task of %s: inserted=%v err=%v", runID, inserted, err)
		}
		return id
	}
	bind := func(runID, worker string, boundEventID int64) sticky.Session {
		t.Helper()
		var session sticky.Session
		inTx(t, manager, func(tx execution.ExecutionTx) error {
			var err error
			session, err = execution.CommitWorkflowTaskStickySession(tx, runID, boundEventID, worker, "build-1")
			return err
		})
		return session
	}
	get := func(runID string) (sticky.Session, *execution.WorkflowExecutionState) {
		t.Helper()
		session, state, err := manager.GetStickySession(runID)
		if err != nil {
			t.Fatal(err)
		}
		return session, state
	}

	t.Run("NewRunHasAnEmptySession", func(t *testing.T) {
		start("run-sticky-new")
		if session, state := get("run-sticky-new"); session != sticky.NewSession("run-sticky-new") || state.RunID != "run-sticky-new" {
			t.Fatalf("new run session = %+v state run = %q", session, state.RunID)
		}
		if _, _, err := manager.GetStickySession("run-sticky-missing"); !errors.Is(err, execution.ErrRunNotFound) {
			t.Fatalf("missing run: err=%v, want ErrRunNotFound", err)
		}
		if err := manager.RunInTx(func(tx execution.ExecutionTx) error {
			_, err := execution.FallBackStickySession(tx, "run-sticky-missing", base)
			return err
		}); !errors.Is(err, execution.ErrRunNotFound) {
			t.Fatalf("fall back on a missing run: err=%v, want ErrRunNotFound", err)
		}
	})

	t.Run("TransactionWritesAndRollback", func(t *testing.T) {
		const runID = "run-sticky-tx"
		start(runID)
		scheduledID := schedule(runID, base)
		bound := bind(runID, "worker-1", 3)
		if want := (sticky.Session{RunID: runID, WorkerIdentity: "worker-1", WorkerBuildID: "build-1", Generation: 1, ExecutionGeneration: 1, BoundEventID: 3}); bound != want {
			t.Fatalf("bound session = %+v, want %+v", bound, want)
		}
		// 会话与事件追加互不覆盖。
		if _, err := manager.Append(runID, runID, runID, history.NewWorkflowSignaledEvent("s", nil)); err != nil {
			t.Fatal(err)
		}
		session, state := get(runID)
		if session != bound || state.OpenWorkflowTaskEventID != scheduledID || !state.WorkflowTask.ActivationPending {
			t.Fatalf("after a signal: session=%+v open=%d pending=%v", session, state.OpenWorkflowTaskEventID, state.WorkflowTask.ActivationPending)
		}
		// 同一事务里读到自己的写入；事务失败时会话不变。
		failure := errors.New("injected failure")
		err := manager.RunInTx(func(tx execution.ExecutionTx) error {
			if _, err := execution.CommitWorkflowTaskStickySession(tx, runID, 9, "worker-2", "build-1"); err != nil {
				return err
			}
			if session, err := tx.GetStickySessionForUpdate(runID); err != nil || session.WorkerIdentity != "worker-2" || session.Generation != 2 {
				t.Errorf("read own write: %+v err=%v", session, err)
			}
			return failure
		})
		if !errors.Is(err, failure) {
			t.Fatalf("rolled-back transaction: err=%v", err)
		}
		if session, _ := get(runID); session != bound {
			t.Fatalf("rolled-back session = %+v, want %+v", session, bound)
		}
		// 全量完成清除绑定，代数加一。
		var cleared sticky.Session
		inTx(t, manager, func(tx execution.ExecutionTx) error {
			var err error
			cleared, err = execution.CommitWorkflowTaskStickySession(tx, runID, 11, "", "")
			return err
		})
		if session, _ := get(runID); session != cleared || session.WorkerIdentity != "" || session.Generation != 2 {
			t.Fatalf("cleared session = %+v (returned %+v)", session, cleared)
		}
	})

	fallBack := func(runID string, now time.Time) execution.StickyFallback {
		t.Helper()
		var result execution.StickyFallback
		inTx(t, manager, func(tx execution.ExecutionTx) error {
			var err error
			result, err = execution.FallBackStickySession(tx, runID, now)
			return err
		})
		return result
	}

	t.Run("FallbackTransaction", func(t *testing.T) {
		// 先调度再绑定：没有 open WFT 时事务提交前的调度核对要求本事务调度它。绑定事件 ID 取 1，早于 WFT 的调度。
		const runID = "run-sticky-fallback"
		start(runID)
		scheduledID := schedule(runID, base)
		bound := bind(runID, "worker-1", 1)
		deadline := base.Add(sticky.ScheduleToStartTimeout)
		// 期限之前不清除（timer 早到）。
		if result := fallBack(runID, deadline.Add(-time.Millisecond)); result != (execution.StickyFallback{}) {
			t.Fatalf("fallback before the deadline = %+v", result)
		}
		if session, _ := get(runID); session != bound {
			t.Fatalf("session changed before the deadline: %+v", session)
		}
		if result := fallBack(runID, deadline); result != (execution.StickyFallback{Cleared: true, FallbackDue: true, ScheduledEventID: scheduledID}) {
			t.Fatalf("fallback at the deadline = %+v", result)
		}
		if session, _ := get(runID); session != bound.Cleared() {
			t.Fatalf("session after fallback = %+v, want %+v", session, bound.Cleared())
		}
		// 重复触发不再写。
		if result := fallBack(runID, deadline.Add(time.Minute)); result != (execution.StickyFallback{}) {
			t.Fatalf("second fallback = %+v", result)
		}
	})

	t.Run("FallbackLeavesStartedWorkflowTask", func(t *testing.T) {
		const runID = "run-sticky-fallback-started"
		start(runID)
		scheduledID := schedule(runID, base)
		bound := bind(runID, "worker-1", 1)
		if _, err := manager.Append(runID, runID, runID, history.NewWorkflowTaskStartedEvent(scheduledID, "worker-1", "build-1", 0)); err != nil {
			t.Fatal(err)
		}
		if result := fallBack(runID, base.Add(time.Hour)); result != (execution.StickyFallback{}) {
			t.Fatalf("fallback of a started workflow task = %+v", result)
		}
		if session, _ := get(runID); session != bound {
			t.Fatalf("session changed by the fallback of a started workflow task: %+v", session)
		}
	})

	t.Run("FallbackClearsInvalidatedSession", func(t *testing.T) {
		// WFT 超时之后会话不再 Bound：下一个 WFT 走普通队列，到期时只清除会话，不算回落。
		const runID = "run-sticky-fallback-abandoned"
		start(runID)
		firstID := schedule(runID, base)
		bound := bind(runID, "worker-1", 1)
		if _, err := manager.Append(runID, runID, runID, history.NewWorkflowTaskStartedEvent(firstID, "worker-1", "build-1", 0)); err != nil {
			t.Fatal(err)
		}
		if _, _, err := manager.AppendWorkflowTaskClosed(runID, runID, runID, history.NewWorkflowTaskTimedOutEvent(firstID, "timeout")); err != nil {
			t.Fatal(err)
		}
		nextID := schedule(runID, base.Add(time.Second))
		if session, state := get(runID); session != bound || session.Bound(state.WorkflowTaskView()) {
			t.Fatalf("session after the timeout = %+v, want %+v and no longer bound", session, bound)
		}
		if result := fallBack(runID, base.Add(time.Second)); result != (execution.StickyFallback{Cleared: true, ScheduledEventID: nextID}) {
			t.Fatalf("fallback of an invalidated session = %+v", result)
		}
		if session, _ := get(runID); session != bound.Cleared() {
			t.Fatalf("invalidated session after fallback = %+v, want %+v", session, bound.Cleared())
		}
	})

	t.Run("DueItems", func(t *testing.T) {
		// due 与 early 有绑定、open WFT 待领取；started 的 WFT 已领取；unbound 没有绑定；cleared 的会话已回落；closed 已
		// 结束；future 的期限在窗口之外。due 在亚毫秒时刻调度：期限从截到毫秒的调度时间推导。
		subMilli := base.Add(time.Hour + 600*time.Microsecond)
		dueAt := subMilli.Truncate(time.Millisecond).Add(sticky.ScheduleToStartTimeout)
		runs := []string{"run-due-sticky", "run-due-early", "run-due-started", "run-due-unbound", "run-due-cleared", "run-due-closed", "run-due-future"}
		for _, runID := range runs {
			start(runID)
		}
		dueID := schedule("run-due-sticky", subMilli)
		bind("run-due-sticky", "worker-1", 1)
		earlyID := schedule("run-due-early", subMilli.Add(-time.Second))
		bind("run-due-early", "worker-1", 1)
		startedID := schedule("run-due-started", subMilli.Add(-time.Minute))
		bind("run-due-started", "worker-1", 1)
		if _, err := manager.Append("run-due-started", "run-due-started", "run-due-started", history.NewWorkflowTaskStartedEvent(startedID, "worker-1", "build-1", 0)); err != nil {
			t.Fatal(err)
		}
		schedule("run-due-unbound", subMilli.Add(-time.Minute))
		schedule("run-due-cleared", subMilli.Add(-time.Minute))
		bind("run-due-cleared", "worker-1", 1)
		if result := fallBack("run-due-cleared", dueAt); !result.FallbackDue {
			t.Fatalf("fallback of run-due-cleared = %+v", result)
		}
		schedule("run-due-closed", subMilli.Add(-time.Minute))
		bind("run-due-closed", "worker-1", 1)
		if _, err := manager.Append("run-due-closed", "run-due-closed", "run-due-closed", history.NewWorkflowTerminatedEvent("stop")); err != nil {
			t.Fatal(err)
		}
		schedule("run-due-future", subMilli.Add(time.Minute))
		bind("run-due-future", "worker-1", 1)

		stickyDue := func(dueBefore time.Time, limit int) []string {
			t.Helper()
			items, err := manager.ListDueItems(dueBefore, limit)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, item := range items {
				if item.Kind == execution.DueStickyFallback && slices.Contains(runs, item.RunID) {
					got = append(got, fmt.Sprintf("%s/%d@%s", item.RunID, item.ScheduledEventID, item.Deadline.UTC().Format(time.RFC3339Nano)))
				}
			}
			return got
		}
		item := func(runID string, scheduledEventID int64, deadline time.Time) string {
			return fmt.Sprintf("%s/%d@%s", runID, scheduledEventID, deadline.UTC().Format(time.RFC3339Nano))
		}
		early := item("run-due-early", earlyID, dueAt.Add(-time.Second))
		due := item("run-due-sticky", dueID, dueAt)
		if got := stickyDue(dueAt, 100); !slices.Equal(got, []string{early, due}) {
			t.Fatalf("sticky due items at the deadline = %v, want %v", got, []string{early, due})
		}
		// 毫秒边界：早 1ms 的 dueBefore 不返回 due。
		if got := stickyDue(dueAt.Add(-time.Millisecond), 100); !slices.Equal(got, []string{early}) {
			t.Fatalf("sticky due items 1ms before the deadline = %v, want %v", got, []string{early})
		}
		if got := stickyDue(dueAt, 1); !slices.Equal(got, []string{early}) {
			t.Fatalf("limited sticky due items = %v, want %v", got, []string{early})
		}
		// 回落之后不再返回。
		if result := fallBack("run-due-early", dueAt); !result.FallbackDue {
			t.Fatalf("fallback of run-due-early = %+v", result)
		}
		if got := stickyDue(dueAt, 100); !slices.Equal(got, []string{due}) {
			t.Fatalf("sticky due items after a fallback = %v, want %v", got, []string{due})
		}
	})
}
