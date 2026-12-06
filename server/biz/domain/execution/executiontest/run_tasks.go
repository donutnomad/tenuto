package executiontest

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// RunTaskContract 断言投递意图（outbox）的事务写入与单语句改写：upsert 同键改写并把补投记账归零，删除不存在的行
// 没有副作用，整 Run 删除，到期列表的排序与 limit，投递记账的 CAS（行被删后不复活），推后，陈旧行的 CAS 删除，只补缺失行的
// 写入，事务回滚时写入一并回滚，
// 以及 outbox 行在锁层级里是叶子。
func RunTaskContract(t *testing.T, newManager func(t *testing.T) execution.ExecutionManager) {
	base := contractNow
	key := func(runID string, kind execution.RunTaskKind, scheduledEventID int64) execution.RunTaskKey {
		return execution.RunTaskKey{RunID: runID, Kind: kind, ScheduledEventID: scheduledEventID}
	}
	task := func(k execution.RunTaskKey, fireAt time.Time) *execution.RunTask {
		return &execution.RunTask{RunTaskKey: k, Namespace: "default", FireAt: fireAt}
	}
	upsert := func(t *testing.T, manager execution.ExecutionManager, tasks ...*execution.RunTask) {
		t.Helper()
		inTx(t, manager, func(tx execution.ExecutionTx) error {
			for _, task := range tasks {
				if err := tx.UpsertRunTask(task); err != nil {
					return err
				}
			}
			return nil
		})
	}

	t.Run("UpsertRewritesSameKeyAndResetsDeliveries", func(t *testing.T) {
		manager := newManager(t)
		k := key("run-a", execution.RunTaskActivityTask, 5)
		upsert(t, manager, &execution.RunTask{
			RunTaskKey: k, Namespace: "", Attempt: 1, Stamp: 1, FireAt: base,
			TraceContext: map[string]string{"traceparent": "00-old"},
		})
		first := onlyRunTask(t, manager)
		if first.Namespace != "default" || first.Attempt != 1 || first.Stamp != 1 || !first.FireAt.Equal(base) || first.Deliveries != 0 ||
			first.LastDeliveredAt != nil || first.TraceContext["traceparent"] != "00-old" || first.CreatedAt.IsZero() {
			t.Fatalf("first upsert = %+v", first)
		}
		delivered := base.Add(time.Second)
		if hit, err := manager.RecordRunTaskDelivery(first, base.Add(time.Minute), delivered); err != nil || !hit {
			t.Fatalf("record delivery = (%v, %v), want hit", hit, err)
		}
		if err := manager.DeferRunTask(k, base.Add(2*time.Minute), "queue unavailable"); err != nil {
			t.Fatal(err)
		}
		if got := onlyRunTask(t, manager); got.Deliveries != 1 || got.LastDeliveredAt == nil || got.LastError != "queue unavailable" {
			t.Fatalf("after delivery and defer = %+v", got)
		}

		next := base.Add(10 * time.Second)
		upsert(t, manager, &execution.RunTask{
			RunTaskKey: k, Namespace: "ns-b", Attempt: 2, Stamp: 3, FireAt: next,
			TraceContext: map[string]string{"traceparent": "00-new"},
		})
		got := onlyRunTask(t, manager)
		if got.Namespace != "ns-b" || got.Attempt != 2 || got.Stamp != 3 || !got.FireAt.Equal(next) || got.TraceContext["traceparent"] != "00-new" {
			t.Fatalf("rewritten row = %+v", got)
		}
		if got.Deliveries != 0 || got.LastDeliveredAt != nil || got.LastError != "" {
			t.Fatalf("upsert must reset delivery bookkeeping: %+v", got)
		}
		if !got.CreatedAt.Equal(first.CreatedAt) {
			t.Fatalf("upsert changed created_at: %s -> %s", first.CreatedAt, got.CreatedAt)
		}
	})

	t.Run("DeleteMissingRowHasNoEffect", func(t *testing.T) {
		manager := newManager(t)
		kept := key("run-a", execution.RunTaskWorkflowTask, 2)
		upsert(t, manager, task(kept, base))
		inTx(t, manager, func(tx execution.ExecutionTx) error {
			if err := tx.DeleteRunTask(key("run-a", execution.RunTaskWorkflowTask, 99)); err != nil {
				return err
			}
			if err := tx.DeleteRunTask(key("run-a", execution.RunTaskActivityTask, 2)); err != nil {
				return err
			}
			return tx.DeleteRunTasks("run-missing")
		})
		if got := onlyRunTask(t, manager); got.RunTaskKey != kept {
			t.Fatalf("remaining row = %+v, want %+v", got.RunTaskKey, kept)
		}
		inTx(t, manager, func(tx execution.ExecutionTx) error { return tx.DeleteRunTask(kept) })
		if got := allRunTasks(t, manager); len(got) != 0 {
			t.Fatalf("rows after deleting the only one: %v", runTaskKeys(got))
		}
	})

	t.Run("DeleteRunTasksRemovesTheWholeRun", func(t *testing.T) {
		manager := newManager(t)
		other := key("run-b", execution.RunTaskWorkflowTask, 2)
		upsert(t, manager,
			task(key("run-a", execution.RunTaskWorkflowTask, 2), base),
			task(key("run-a", execution.RunTaskActivityTask, 5), base),
			task(key("run-a", execution.RunTaskActivityTask, 6), base),
			task(other, base),
		)
		inTx(t, manager, func(tx execution.ExecutionTx) error {
			// 本事务写入的行同样被删除。
			if err := tx.UpsertRunTask(task(key("run-a", execution.RunTaskActivityTask, 7), base)); err != nil {
				return err
			}
			return tx.DeleteRunTasks("run-a")
		})
		if got := runTaskKeys(allRunTasks(t, manager)); !slices.Equal(got, []execution.RunTaskKey{other}) {
			t.Fatalf("rows after DeleteRunTasks(run-a) = %v, want [%v]", got, other)
		}
		// 先删整 Run、再写入：写入留下。
		again := key("run-b", execution.RunTaskActivityTask, 9)
		inTx(t, manager, func(tx execution.ExecutionTx) error {
			if err := tx.DeleteRunTasks("run-b"); err != nil {
				return err
			}
			return tx.UpsertRunTask(task(again, base))
		})
		if got := runTaskKeys(allRunTasks(t, manager)); !slices.Equal(got, []execution.RunTaskKey{again}) {
			t.Fatalf("rows after delete-then-upsert = %v, want [%v]", got, again)
		}
	})

	t.Run("ListDueOrdersByFireAtThenKeyAndHonorsLimit", func(t *testing.T) {
		manager := newManager(t)
		upsert(t, manager,
			task(key("run-c", execution.RunTaskWorkflowTask, 2), base.Add(2*time.Second)),
			task(key("run-b", execution.RunTaskWorkflowTask, 2), base),
			task(key("run-a", execution.RunTaskWorkflowTask, 2), base),
			task(key("run-a", execution.RunTaskActivityTask, 10), base),
			task(key("run-a", execution.RunTaskActivityTask, 9), base),
			task(key("run-d", execution.RunTaskWorkflowTask, 2), base.Add(3*time.Second)),
		)
		want := []execution.RunTaskKey{
			key("run-a", execution.RunTaskActivityTask, 9),
			key("run-a", execution.RunTaskActivityTask, 10),
			key("run-a", execution.RunTaskWorkflowTask, 2),
			key("run-b", execution.RunTaskWorkflowTask, 2),
			key("run-c", execution.RunTaskWorkflowTask, 2),
		}
		// dueBefore 含边界：fire_at 等于它的行到期。
		due, err := manager.ListDueRunTasks(base.Add(2*time.Second), 100)
		if err != nil {
			t.Fatal(err)
		}
		if got := runTaskKeys(due); !slices.Equal(got, want) {
			t.Fatalf("due rows = %v, want %v", got, want)
		}
		limited, err := manager.ListDueRunTasks(base.Add(2*time.Second), 2)
		if err != nil {
			t.Fatal(err)
		}
		if got := runTaskKeys(limited); !slices.Equal(got, want[:2]) {
			t.Fatalf("due rows with limit 2 = %v, want %v", got, want[:2])
		}
		if none, err := manager.ListDueRunTasks(base.Add(-time.Millisecond), 100); err != nil || len(none) != 0 {
			t.Fatalf("rows due before the earliest fire_at = (%v, %v), want none", runTaskKeys(none), err)
		}
		if _, err := manager.ListDueRunTasks(base, 0); err == nil {
			t.Fatal("limit 0 must be rejected")
		}
	})

	t.Run("RecordDeliveryIsCompareAndSwap", func(t *testing.T) {
		manager := newManager(t)
		k := key("run-a", execution.RunTaskActivityTask, 5)
		// UpsertRunTask 把传入的 task 改成写入的样子：事务里拿到的快照直接可用于 CAS。
		written := &execution.RunTask{RunTaskKey: k, Namespace: "default", FireAt: base, Deliveries: 9}
		upsert(t, manager, written)
		first, second := base.Add(time.Second), base.Add(2*time.Second)
		staleDeliveries := *written
		staleDeliveries.Deliveries = 1
		if hit, err := manager.RecordRunTaskDelivery(&staleDeliveries, base.Add(time.Minute), first); err != nil || hit {
			t.Fatalf("record with stale deliveries = (%v, %v), want miss", hit, err)
		}
		staleFireAt := *written
		staleFireAt.FireAt = base.Add(time.Millisecond)
		if hit, err := manager.RecordRunTaskDelivery(&staleFireAt, base.Add(time.Minute), first); err != nil || hit {
			t.Fatalf("record with a stale fire_at = (%v, %v), want miss", hit, err)
		}
		if hit, err := manager.RecordRunTaskDelivery(written, base.Add(time.Minute), first); err != nil || !hit {
			t.Fatalf("record with the snapshot from UpsertRunTask = (%v, %v), want hit", hit, err)
		}
		if hit, err := manager.RecordRunTaskDelivery(written, base.Add(time.Hour), first); err != nil || hit {
			t.Fatalf("second record with the same snapshot = (%v, %v), want miss", hit, err)
		}
		if hit, err := manager.RecordRunTaskDelivery(onlyRunTask(t, manager), base.Add(2*time.Minute), second); err != nil || !hit {
			t.Fatalf("record with a fresh snapshot = (%v, %v), want hit", hit, err)
		}
		got := onlyRunTask(t, manager)
		if got.Deliveries != 2 || !got.FireAt.Equal(base.Add(2*time.Minute)) || got.LastDeliveredAt == nil || !got.LastDeliveredAt.Equal(second) {
			t.Fatalf("after two deliveries = %+v", got)
		}

		// 领取事务删除行之后，迟到的投递记账不命中，也不把行写回来。
		inTx(t, manager, func(tx execution.ExecutionTx) error { return tx.DeleteRunTask(k) })
		if hit, err := manager.RecordRunTaskDelivery(got, base.Add(3*time.Minute), second); err != nil || hit {
			t.Fatalf("record after the row was claimed = (%v, %v), want miss", hit, err)
		}
		if err := manager.DeferRunTask(k, base.Add(time.Hour), "late"); err != nil {
			t.Fatalf("defer after the row was claimed: %v", err)
		}
		if rows := allRunTasks(t, manager); len(rows) != 0 {
			t.Fatalf("claimed row came back: %v", runTaskKeys(rows))
		}

		// ABA：删除后以同键重新写入（deliveries 又是 0、fire_at 不同），删除前的快照不命中，新行不变。
		before := &execution.RunTask{RunTaskKey: k, Namespace: "default", FireAt: base.Add(10 * time.Second)}
		upsert(t, manager, before)
		inTx(t, manager, func(tx execution.ExecutionTx) error { return tx.DeleteRunTask(k) })
		retried := base.Add(40 * time.Second)
		upsert(t, manager, task(k, retried))
		if hit, err := manager.RecordRunTaskDelivery(before, base.Add(time.Hour), second); err != nil || hit {
			t.Fatalf("record with a snapshot from before the row was rewritten = (%v, %v), want miss", hit, err)
		}
		if row := onlyRunTask(t, manager); row.Deliveries != 0 || !row.FireAt.Equal(retried) {
			t.Fatalf("rewritten row after a stale record = %+v, want deliveries 0 fire_at %s", row, retried)
		}
	})

	t.Run("StoresMillisecondTimesAndBoundedErrors", func(t *testing.T) {
		manager := newManager(t)
		k := key("run-a", execution.RunTaskWorkflowTask, 2)
		written := task(k, base.Add(1500*time.Microsecond))
		upsert(t, manager, written)
		if want := base.Add(time.Millisecond); !written.FireAt.Equal(want) {
			t.Fatalf("UpsertRunTask left FireAt %s on the caller's task, want %s", written.FireAt, want)
		}
		if due, err := manager.ListDueRunTasks(base.Add(999999*time.Nanosecond), 100); err != nil || len(due) != 0 {
			t.Fatalf("rows due just before the stored fire_at = (%v, %v), want none", runTaskKeys(due), err)
		}
		due, err := manager.ListDueRunTasks(base.Add(time.Millisecond), 100)
		if err != nil {
			t.Fatal(err)
		}
		if len(due) != 1 || !due[0].FireAt.Equal(base.Add(time.Millisecond)) {
			t.Fatalf("rows due at the stored fire_at = %+v, want one with fire_at %s", due, base.Add(time.Millisecond))
		}
		if hit, err := manager.RecordRunTaskDelivery(written, base.Add(2700*time.Microsecond), base.Add(3900*time.Microsecond)); err != nil || !hit {
			t.Fatalf("record = (%v, %v), want hit", hit, err)
		}
		got := onlyRunTask(t, manager)
		if !got.FireAt.Equal(base.Add(2*time.Millisecond)) || got.LastDeliveredAt == nil || !got.LastDeliveredAt.Equal(base.Add(3*time.Millisecond)) {
			t.Fatalf("after a sub-millisecond record: fire_at %s, last_delivered_at %v", got.FireAt, got.LastDeliveredAt)
		}
		long := strings.Repeat("x", execution.MaxRunTaskErrorBytes+500)
		if err := manager.DeferRunTask(k, base.Add(4400*time.Microsecond), long); err != nil {
			t.Fatal(err)
		}
		got = onlyRunTask(t, manager)
		if !got.FireAt.Equal(base.Add(4*time.Millisecond)) || got.LastError != long[:execution.MaxRunTaskErrorBytes] {
			t.Fatalf("after a sub-millisecond defer: fire_at %s, last_error %d bytes", got.FireAt, len(got.LastError))
		}
	})

	t.Run("DeferMovesFireAtAndRecordsError", func(t *testing.T) {
		manager := newManager(t)
		deferred := key("run-a", execution.RunTaskActivityTask, 5)
		other := key("run-a", execution.RunTaskActivityTask, 6)
		upsert(t, manager, task(deferred, base), task(other, base))
		later := base.Add(30 * time.Second)
		if err := manager.DeferRunTask(deferred, later, "activity contract incompatible"); err != nil {
			t.Fatal(err)
		}
		due, err := manager.ListDueRunTasks(base, 100)
		if err != nil {
			t.Fatal(err)
		}
		if got := runTaskKeys(due); !slices.Equal(got, []execution.RunTaskKey{other}) {
			t.Fatalf("due rows after defer = %v, want [%v]", got, other)
		}
		due, err = manager.ListDueRunTasks(later, 100)
		if err != nil {
			t.Fatal(err)
		}
		if len(due) != 2 || due[1].RunTaskKey != deferred || !due[1].FireAt.Equal(later) || due[1].LastError != "activity contract incompatible" || due[1].Deliveries != 0 {
			t.Fatalf("deferred row = %+v", due)
		}
		// 推后之后的一次投递清空推后原因：last_error 只记上一次投递之后的推后。
		if hit, err := manager.RecordRunTaskDelivery(due[1], later.Add(time.Minute), later); err != nil || !hit {
			t.Fatalf("record after defer = (%v, %v), want hit", hit, err)
		}
		for _, row := range allRunTasks(t, manager) {
			if row.RunTaskKey == deferred && (row.LastError != "" || row.Deliveries != 1) {
				t.Fatalf("row after delivery = %+v, want last_error cleared", row)
			}
		}
	})

	t.Run("DeleteStaleIsCompareAndSwap", func(t *testing.T) {
		manager := newManager(t)
		k := key("run-a", execution.RunTaskWorkflowTask, 2)
		upsert(t, manager, task(k, base))
		seen := onlyRunTask(t, manager)
		// 判定陈旧之后行被投递记账改写：旧快照不删。
		if hit, err := manager.RecordRunTaskDelivery(seen, base.Add(time.Minute), base); err != nil || !hit {
			t.Fatalf("record = (%v, %v), want hit", hit, err)
		}
		if deleted, err := manager.DeleteStaleRunTask(seen); err != nil || deleted {
			t.Fatalf("delete with a snapshot from before the delivery = (%v, %v), want kept", deleted, err)
		}
		// 判定陈旧之后行被同键重新写入（fire_at 变了）：旧快照不删。
		fresh := onlyRunTask(t, manager)
		upsert(t, manager, task(k, base.Add(time.Hour)))
		if deleted, err := manager.DeleteStaleRunTask(fresh); err != nil || deleted {
			t.Fatalf("delete with a snapshot from before the rewrite = (%v, %v), want kept", deleted, err)
		}
		if deleted, err := manager.DeleteStaleRunTask(onlyRunTask(t, manager)); err != nil || !deleted {
			t.Fatalf("delete with the current snapshot = (%v, %v), want deleted", deleted, err)
		}
		if rows := allRunTasks(t, manager); len(rows) != 0 {
			t.Fatalf("rows after delete = %v", runTaskKeys(rows))
		}
		if deleted, err := manager.DeleteStaleRunTask(fresh); err != nil || deleted {
			t.Fatalf("delete of a missing row = (%v, %v), want no-op", deleted, err)
		}
	})

	t.Run("EnsureWritesOnlyMissingRows", func(t *testing.T) {
		manager := newManager(t)
		k := key("run-a", execution.RunTaskActivityTask, 5)
		upsert(t, manager, &execution.RunTask{RunTaskKey: k, Namespace: "default", Attempt: 2, Stamp: 3, FireAt: base})
		if hit, err := manager.RecordRunTaskDelivery(onlyRunTask(t, manager), base.Add(time.Minute), base); err != nil || !hit {
			t.Fatalf("record = (%v, %v), want hit", hit, err)
		}
		if inserted, err := manager.EnsureRunTask(&execution.RunTask{RunTaskKey: k, Attempt: 1, Stamp: 1, FireAt: base.Add(time.Hour)}); err != nil || inserted {
			t.Fatalf("ensure over an existing row = (%v, %v), want no write", inserted, err)
		}
		if got := onlyRunTask(t, manager); got.Attempt != 2 || got.Stamp != 3 || got.Deliveries != 1 || !got.FireAt.Equal(base.Add(time.Minute)) {
			t.Fatalf("existing row changed by ensure: %+v", got)
		}
		missing := key("run-b", execution.RunTaskWorkflowTask, 2)
		ensured := &execution.RunTask{RunTaskKey: missing, FireAt: base.Add(1500 * time.Microsecond), Deliveries: 4,
			TraceContext: map[string]string{"traceparent": "00-x"}}
		if inserted, err := manager.EnsureRunTask(ensured); err != nil || !inserted {
			t.Fatalf("ensure of a missing row = (%v, %v), want written", inserted, err)
		}
		due, err := manager.ListDueRunTasks(base.Add(time.Hour), 100)
		if err != nil {
			t.Fatal(err)
		}
		if len(due) != 2 || due[0].RunTaskKey != missing {
			t.Fatalf("rows after ensure = %v", runTaskKeys(due))
		}
		got := due[0]
		if got.Namespace != "default" || !got.FireAt.Equal(base.Add(time.Millisecond)) || got.Deliveries != 0 ||
			got.TraceContext["traceparent"] != "00-x" || got.CreatedAt.IsZero() {
			t.Fatalf("ensured row = %+v", got)
		}
		if hit, err := manager.RecordRunTaskDelivery(ensured, base.Add(time.Hour), base); err != nil || !hit {
			t.Fatalf("record with the snapshot from EnsureRunTask = (%v, %v), want hit", hit, err)
		}
	})

	t.Run("ChildKindsShareTheTableAndTheKeyShape", func(t *testing.T) {
		manager := newManager(t)
		// 四种子 Workflow 与关闭后动作的种类与 WFT、Activity 行同表，主键 (run_id, kind, scheduled_event_id)：同一个 Run 的
		// 不同种类、同种类的不同事件各是一行；parent_close_policy 的 scheduled_event_id 是 0。
		keys := []execution.RunTaskKey{
			key("run-a", execution.RunTaskChildCancel, 7),
			key("run-a", execution.RunTaskChildClose, 7),
			key("run-a", execution.RunTaskChildStart, 7),
			key("run-a", execution.RunTaskChildStart, 9),
			key("run-a", execution.RunTaskParentClosePolicy, 0),
			key("run-a", execution.RunTaskWorkflowTask, 7),
		}
		var rows []*execution.RunTask
		for _, k := range keys {
			rows = append(rows, task(k, base))
		}
		upsert(t, manager, rows...)
		due, err := manager.ListDueRunTasks(base, 100)
		if err != nil {
			t.Fatal(err)
		}
		if got := runTaskKeys(due); !slices.Equal(got, keys) {
			t.Fatalf("due rows = %v, want %v (ordered by fire_at, run_id, kind, scheduled_event_id)", got, keys)
		}
		for _, k := range keys {
			if execution.IsChildRunTask(k.Kind) != (k.Kind != execution.RunTaskWorkflowTask) {
				t.Fatalf("IsChildRunTask(%s) is wrong", k.Kind)
			}
		}
		// 同键再写入改写这一行，其余不动。
		upsert(t, manager, task(keys[2], base.Add(time.Minute)))
		if due, err = manager.ListDueRunTasks(base, 100); err != nil || len(due) != len(keys)-1 {
			t.Fatalf("rows due after pushing one out = (%v, %v)", runTaskKeys(due), err)
		}
		// 单行删除只删这一行；Run 终态的整 Run 删除带走全部种类，含本事务写入的。
		inTx(t, manager, func(tx execution.ExecutionTx) error { return tx.DeleteRunTask(keys[0]) })
		if got := len(allRunTasks(t, manager)); got != len(keys)-1 {
			t.Fatalf("rows after deleting one = %d, want %d", got, len(keys)-1)
		}
		inTx(t, manager, func(tx execution.ExecutionTx) error {
			if err := tx.UpsertRunTask(task(key("run-a", execution.RunTaskChildCancel, 11), base)); err != nil {
				return err
			}
			if err := tx.DeleteRunTasks("run-a"); err != nil {
				return err
			}
			// 终态事务在删除之后写关闭后动作的行：留下。
			return tx.UpsertRunTask(task(key("run-a", execution.RunTaskParentClosePolicy, 0), base))
		})
		if got := runTaskKeys(allRunTasks(t, manager)); !slices.Equal(got, []execution.RunTaskKey{key("run-a", execution.RunTaskParentClosePolicy, 0)}) {
			t.Fatalf("rows after the terminal transaction = %v", got)
		}
		// 回滚的事务里写的行不可见。
		errInjected := errors.New("injected failure")
		err = manager.RunInTx(func(tx execution.ExecutionTx) error {
			if err := tx.UpsertRunTask(task(key("run-b", execution.RunTaskChildClose, 3), base)); err != nil {
				return err
			}
			return errInjected
		})
		if !errors.Is(err, errInjected) || len(allRunTasks(t, manager)) != 1 {
			t.Fatalf("rolled back write: err=%v rows=%v", err, runTaskKeys(allRunTasks(t, manager)))
		}
	})

	t.Run("CompleteDeletesByKeyOnly", func(t *testing.T) {
		manager := newManager(t)
		done, other := key("run-a", execution.RunTaskChildClose, 7), key("run-a", execution.RunTaskChildStart, 7)
		upsert(t, manager, task(done, base), task(other, base))
		// 不看 deliveries 与 fire_at：已经记过失败退避的行同样删除。
		if hit, err := manager.RecordRunTaskDelivery(runTaskOfKey(t, manager, done), base.Add(time.Minute), base); err != nil || !hit {
			t.Fatalf("record = (%v, %v), want hit", hit, err)
		}
		if deleted, err := manager.CompleteRunTask(done); err != nil || !deleted {
			t.Fatalf("complete = (%v, %v), want deleted", deleted, err)
		}
		if deleted, err := manager.CompleteRunTask(done); err != nil || deleted {
			t.Fatalf("second complete = (%v, %v), want no-op", deleted, err)
		}
		if got := runTaskKeys(allRunTasks(t, manager)); !slices.Equal(got, []execution.RunTaskKey{other}) {
			t.Fatalf("rows after complete = %v, want [%v]", got, other)
		}
	})

	t.Run("ZeroFireAtMeansNowPlusFastPathGrace", func(t *testing.T) {
		manager := newManager(t)
		// 终态事务里的写入点拿不到时钟：FireAt 零值取存储时钟加快路径宽限，两个后端一致。
		k := key("run-a", execution.RunTaskParentClosePolicy, 0)
		inTx(t, manager, func(tx execution.ExecutionTx) error { return tx.UpsertRunTask(&execution.RunTask{RunTaskKey: k}) })
		got := onlyRunTask(t, manager)
		if got.FireAt.IsZero() || got.FireAt.Before(time.Now().Add(execution.RunTaskFastPathGrace-time.Minute)) ||
			got.FireAt.After(time.Now().Add(execution.RunTaskFastPathGrace+time.Minute)) {
			t.Fatalf("zero fire_at stored as %s, want about now + %s", got.FireAt, execution.RunTaskFastPathGrace)
		}
	})

	t.Run("RollbackDiscardsRunTaskWrites", func(t *testing.T) {
		manager := newManager(t)
		kept := key("run-a", execution.RunTaskWorkflowTask, 2)
		upsert(t, manager, task(kept, base))
		errInjected := errors.New("injected failure")
		err := manager.RunInTx(func(tx execution.ExecutionTx) error {
			if err := tx.UpsertRunTask(task(key("run-a", execution.RunTaskActivityTask, 5), base)); err != nil {
				return err
			}
			if err := tx.UpsertRunTask(&execution.RunTask{RunTaskKey: kept, Namespace: "default", Attempt: 7, FireAt: base.Add(time.Hour)}); err != nil {
				return err
			}
			if err := tx.DeleteRunTasks("run-b"); err != nil {
				return err
			}
			return errInjected
		})
		if !errors.Is(err, errInjected) {
			t.Fatalf("RunInTx = %v, want the injected error", err)
		}
		err = manager.RunInTx(func(tx execution.ExecutionTx) error {
			if err := tx.DeleteRunTask(kept); err != nil {
				return err
			}
			return errInjected
		})
		if !errors.Is(err, errInjected) {
			t.Fatalf("RunInTx = %v, want the injected error", err)
		}
		got := onlyRunTask(t, manager)
		if got.RunTaskKey != kept || got.Attempt != 0 || !got.FireAt.Equal(base) {
			t.Fatalf("row after rolled back writes = %+v, want the original %v", got, kept)
		}
	})

	t.Run("RunTaskRowsAreLeafLocks", func(t *testing.T) {
		manager := newManager(t)
		const runID = "run-leaf"
		createContractRun(t, manager, runID)
		k := key(runID, execution.RunTaskWorkflowTask, 2)
		// state 行、child 行之后写 outbox 行：合规。
		inTx(t, manager, func(tx execution.ExecutionTx) error {
			if _, err := tx.GetWorkflowExecutionStateForUpdate(runID); err != nil {
				return err
			}
			if _, _, err := tx.GetTimerStateForUpdate(runID, 9); err != nil {
				return err
			}
			return tx.UpsertRunTask(task(k, base))
		})
		// outbox 行之后再取 state 行或 child 行：违例，事务失败，outbox 写入回滚。
		for name, after := range map[string]func(tx execution.ExecutionTx) error{
			"StateRow": func(tx execution.ExecutionTx) error {
				_, err := tx.GetWorkflowExecutionStateForUpdate(runID)
				return err
			},
			"ChildRow": func(tx execution.ExecutionTx) error {
				_, _, err := tx.GetActivityStateForUpdate(runID, 5)
				return err
			},
		} {
			err := manager.RunInTx(func(tx execution.ExecutionTx) error {
				if err := tx.DeleteRunTask(k); err != nil {
					return err
				}
				return after(tx)
			})
			if !errors.Is(err, execution.ErrLockOrder) {
				t.Fatalf("%s after a run task row: err = %v, want ErrLockOrder", name, err)
			}
		}
		if got := onlyRunTask(t, manager); got.RunTaskKey != k {
			t.Fatalf("row after failed transactions = %+v", got.RunTaskKey)
		}
	})
}

// allRunTasks 返回全部投递意图，按到期列表的顺序。
func allRunTasks(t *testing.T, manager execution.ExecutionManager) []*execution.RunTask {
	t.Helper()
	tasks, err := manager.ListDueRunTasks(time.Date(9000, 1, 1, 0, 0, 0, 0, time.UTC), 1000)
	if err != nil {
		t.Fatal(err)
	}
	return tasks
}

func onlyRunTask(t *testing.T, manager execution.ExecutionManager) *execution.RunTask {
	t.Helper()
	tasks := allRunTasks(t, manager)
	if len(tasks) != 1 {
		t.Fatalf("run tasks = %v, want exactly one", runTaskKeys(tasks))
	}
	return tasks[0]
}

func runTaskKeys(tasks []*execution.RunTask) []execution.RunTaskKey {
	keys := make([]execution.RunTaskKey, 0, len(tasks))
	for _, task := range tasks {
		keys = append(keys, task.RunTaskKey)
	}
	return keys
}

func runTaskOfKey(t *testing.T, manager execution.ExecutionManager, k execution.RunTaskKey) *execution.RunTask {
	t.Helper()
	for _, row := range allRunTasks(t, manager) {
		if row.RunTaskKey == k {
			return row
		}
	}
	t.Fatalf("run task %v not found", k)
	return nil
}
