package executiontest

import (
	"errors"
	"testing"

	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// ExternalUpdateRunContract 断言外部 Update 操作的记录（tenuto_external_update_runs）：第一次插入生效，之后（同一事务或
// 另一个事务）插入同一个 request_id 返回记录的 Run、不改它；回滚的事务不留下记录；点读读到已提交的记录。
func ExternalUpdateRunContract(t *testing.T, newManager func(t *testing.T) execution.ExecutionManager) {
	insert := func(t *testing.T, manager execution.ExecutionManager, requestID string, runIDs ...string) []string {
		t.Helper()
		var recorded []string
		inTx(t, manager, func(tx execution.ExecutionTx) error {
			recorded = recorded[:0]
			for _, runID := range runIDs {
				got, err := tx.InsertExternalUpdateRun(requestID, runID)
				if err != nil {
					return err
				}
				recorded = append(recorded, got)
			}
			return nil
		})
		return recorded
	}
	lookup := func(t *testing.T, manager execution.ExecutionManager, requestID string) (string, bool) {
		t.Helper()
		runID, found, err := manager.GetExternalUpdateRunID(requestID)
		if err != nil {
			t.Fatal(err)
		}
		return runID, found
	}

	t.Run("FirstInsertWins", func(t *testing.T) {
		manager := newManager(t)
		if _, found := lookup(t, manager, "external:caller:5"); found {
			t.Fatal("missing record found")
		}
		if got := insert(t, manager, "external:caller:5", "run-1", "run-2"); got[0] != "run-1" || got[1] != "run-1" {
			t.Fatalf("same-transaction inserts recorded %v, want [run-1 run-1]", got)
		}
		if got := insert(t, manager, "external:caller:5", "run-3"); got[0] != "run-1" {
			t.Fatalf("later insert recorded %v, want run-1", got)
		}
		if runID, found := lookup(t, manager, "external:caller:5"); !found || runID != "run-1" {
			t.Fatalf("lookup = (%q, %v), want run-1", runID, found)
		}
		if got := insert(t, manager, "external:caller:6", "run-3"); got[0] != "run-3" {
			t.Fatalf("other request recorded %v, want run-3", got)
		}
	})

	t.Run("RolledBackInsertLeavesNoRecord", func(t *testing.T) {
		manager := newManager(t)
		rollback := errors.New("rollback")
		err := manager.RunInTx(func(tx execution.ExecutionTx) error {
			if _, err := tx.InsertExternalUpdateRun("external:caller:7", "run-1"); err != nil {
				return err
			}
			return rollback
		})
		if !errors.Is(err, rollback) {
			t.Fatalf("RunInTx = %v, want the rollback error", err)
		}
		if _, found := lookup(t, manager, "external:caller:7"); found {
			t.Fatal("rolled-back insert left a record")
		}
		if got := insert(t, manager, "external:caller:7", "run-2"); got[0] != "run-2" {
			t.Fatalf("insert after rollback recorded %v, want run-2", got)
		}
	})
}
