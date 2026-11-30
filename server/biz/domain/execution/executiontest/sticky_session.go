package executiontest

import (
	"errors"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/domain/sticky"
)

// StickySessionContract 是 execution.StickySessionStore 与 ExecutionTx 会话读写的契约，两个后端共用：会话只经事务的
// UpdateStickySession 与 ClearStickySession 改写，与事件追加互不覆盖；事务回滚时会话不变；ClearStickySession 按代数乐观
// 校验；回落候选只选会话有 Worker、运行中、open WFT 尚未领取且调度不晚于给定时刻的 Run，按调度时间升序。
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
		if _, _, err := manager.ClearStickySession(sticky.Session{RunID: "run-sticky-missing", Generation: 1}); !errors.Is(err, execution.ErrRunNotFound) {
			t.Fatalf("clear missing run: err=%v, want ErrRunNotFound", err)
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

	t.Run("ClearChecksGeneration", func(t *testing.T) {
		const runID = "run-sticky-clear"
		start(runID)
		schedule(runID, base)
		bound := bind(runID, "worker-1", 1)
		stale := bound
		stale.Generation++
		if generation, ok, err := manager.ClearStickySession(stale); err != nil || ok || generation != bound.Generation {
			t.Fatalf("clear with a stale generation: generation=%d ok=%v err=%v", generation, ok, err)
		}
		if session, _ := get(runID); session != bound {
			t.Fatalf("session changed by a rejected clear: %+v", session)
		}
		// 同一个 Worker 重新绑定：代数不变、BoundEventID 变了，按旧会话的清除不生效（ABA）。
		rebound := bind(runID, "worker-1", 2)
		if rebound.Generation != bound.Generation || rebound.BoundEventID == bound.BoundEventID {
			t.Fatalf("rebound session = %+v, want the generation of %+v with a new bound event", rebound, bound)
		}
		if generation, ok, err := manager.ClearStickySession(bound); err != nil || ok || generation != bound.Generation {
			t.Fatalf("clear of a superseded binding: generation=%d ok=%v err=%v", generation, ok, err)
		}
		if session, _ := get(runID); session != rebound {
			t.Fatalf("session changed by a superseded clear: %+v, want %+v", session, rebound)
		}
		bound = rebound
		if generation, ok, err := manager.ClearStickySession(bound); err != nil || !ok || generation != bound.Generation+1 {
			t.Fatalf("clear: generation=%d ok=%v err=%v", generation, ok, err)
		}
		if session, _ := get(runID); session != bound.Cleared() {
			t.Fatalf("cleared session = %+v, want %+v", session, bound.Cleared())
		}
	})

	t.Run("FallbackCandidates", func(t *testing.T) {
		// late 与 early 有绑定、open WFT 待领取；started 的 WFT 已领取；unbound 没有绑定；closed 已结束。
		for _, runID := range []string{"run-fb-late", "run-fb-early", "run-fb-started", "run-fb-unbound", "run-fb-closed", "run-fb-future"} {
			start(runID)
		}
		// 先调度再绑定：没有 open WFT 时事务提交前的调度核对要求本事务调度它。绑定事件 ID 取 1，早于这些 WFT 的调度。
		schedule("run-fb-late", base.Add(2*time.Second))
		bind("run-fb-late", "worker-1", 1)
		schedule("run-fb-early", base.Add(time.Second))
		bind("run-fb-early", "worker-1", 1)
		startedID := schedule("run-fb-started", base)
		bind("run-fb-started", "worker-1", 1)
		if _, err := manager.Append("run-fb-started", "run-fb-started", "run-fb-started", history.NewWorkflowTaskStartedEvent(startedID, "worker-1", "build-1", 0)); err != nil {
			t.Fatal(err)
		}
		schedule("run-fb-unbound", base)
		schedule("run-fb-closed", base)
		bind("run-fb-closed", "worker-1", 1)
		if _, err := manager.Append("run-fb-closed", "run-fb-closed", "run-fb-closed", history.NewWorkflowTerminatedEvent("stop")); err != nil {
			t.Fatal(err)
		}
		schedule("run-fb-future", base.Add(time.Minute))
		bind("run-fb-future", "worker-1", 1)

		candidates, err := manager.ListStickyFallbackCandidates(base.Add(2*time.Second), 0)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, candidate := range candidates {
			got = append(got, candidate.State.RunID)
			if candidate.Session.RunID != candidate.State.RunID || candidate.Session.WorkerIdentity != "worker-1" {
				t.Errorf("candidate %s session = %+v", candidate.State.RunID, candidate.Session)
			}
		}
		if want := []string{"run-fb-early", "run-fb-late"}; len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
			t.Fatalf("fallback candidates = %v, want %v", got, want)
		}
		if limited, err := manager.ListStickyFallbackCandidates(base.Add(2*time.Second), 1); err != nil || len(limited) != 1 || limited[0].State.RunID != "run-fb-early" {
			t.Fatalf("limited candidates = %+v err=%v", limited, err)
		}
		// 清除之后不再是候选。
		early := candidates[0].Session
		if _, ok, err := manager.ClearStickySession(early); err != nil || !ok {
			t.Fatalf("clear early: ok=%v err=%v", ok, err)
		}
		if after, err := manager.ListStickyFallbackCandidates(base.Add(2*time.Second), 0); err != nil || len(after) != 1 || after[0].State.RunID != "run-fb-late" {
			t.Fatalf("candidates after clearing = %+v err=%v", after, err)
		}
	})
}
