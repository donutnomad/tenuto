package engine

import (
	"context"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/program/programtest"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// 兜底扫描按 state 判定陈旧：WFT 已关闭或不存在、Run 暂停、Activity 不存在或 attempt / stamp 与 state 不同的投递意图
// 删除且不投递；仍待领取的照常投递。
func TestScanDueDeletesStaleIntents(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, mgr, workflowTasks, activityTasks, clk := newFakeClockLostDeliveryServer(t)
	runID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "scan-stale", Program: programtest.Noop()})
	if _, ok := takeQueued(workflowTasks); !ok {
		t.Fatal("start did not dispatch the first workflow task")
	}
	openWFT := openWorkflowTaskForTest(t, mgr, runID)
	seedScheduledActivityState(t, mgr, runID, 50, "#a1", nil)
	ensure := func(task *execution.RunTask) {
		t.Helper()
		task.FireAt = clk.Now()
		if inserted, err := mgr.EnsureRunTask(task); err != nil || !inserted {
			t.Fatalf("ensure %+v: inserted=%v err=%v", task.RunTaskKey, inserted, err)
		}
	}
	key := func(kind execution.RunTaskKind, scheduledEventID int64) execution.RunTaskKey {
		return execution.RunTaskKey{RunID: runID, Kind: kind, ScheduledEventID: scheduledEventID}
	}
	ensure(&execution.RunTask{RunTaskKey: key(execution.RunTaskWorkflowTask, openWFT+100)})              // 不是 open 的 WFT
	ensure(&execution.RunTask{RunTaskKey: key(execution.RunTaskActivityTask, 51), Attempt: 1})           // 没有这个 Activity
	ensure(&execution.RunTask{RunTaskKey: key(execution.RunTaskActivityTask, 50), Attempt: 1, Stamp: 7}) // stamp 与 state 不同

	result, err := srv.ScanDue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if result.Stale != 3 || result.Delivered != 0 {
		t.Fatalf("scan = %+v, want three stale intents deleted and nothing delivered", result)
	}
	if _, ok := takeQueued(activityTasks); ok {
		t.Fatal("a stale activity intent was delivered")
	}
	intents := runTasksOfRun(t, mgr, runID)
	if len(intents) != 1 || intents[0].RunTaskKey != key(execution.RunTaskWorkflowTask, openWFT) {
		t.Fatalf("intents after the scan = %+v, want only the open workflow task's", intents)
	}

	// 暂停的 Run：暂停的事务删除投递意图；留下的意图（例如旧副本写的）由扫描删除，不投递。
	if err := srv.pauseRun(runID, "config error"); err != nil {
		t.Fatal(err)
	}
	if intents := runTasksOfRun(t, mgr, runID); len(intents) != 0 {
		t.Fatalf("intents after pause = %+v, want deleted by the pause", intents)
	}
	ensure(&execution.RunTask{RunTaskKey: key(execution.RunTaskWorkflowTask, openWFT)})
	clk.Advance(time.Millisecond)
	if result, err = srv.ScanDue(ctx); err != nil || result.Stale != 1 || result.Delivered != 0 {
		t.Fatalf("scan of a paused run = %+v err=%v, want the intent deleted", result, err)
	}
	if _, ok := takeQueued(workflowTasks); ok {
		t.Fatal("a paused run's workflow task was delivered")
	}
}

// 不认识种类的行（更新版本的副本写下的）不删、不投递，推后 unknownRunTaskKindDelay，不堵在到期列表的队头；推后过的行
// 再投递不算投递丢失。
func TestScanDueDefersUnknownKind(t *testing.T) {
	t.Parallel()
	srv, mgr, _, _, clk := newFakeClockLostDeliveryServer(t)
	key := execution.RunTaskKey{RunID: "run-newer", Kind: "future_kind", ScheduledEventID: 9}
	if _, err := mgr.EnsureRunTask(&execution.RunTask{RunTaskKey: key, FireAt: clk.Now()}); err != nil {
		t.Fatal(err)
	}
	result, err := srv.ScanDue(context.Background())
	if err != nil || result.Delivered != 0 || result.Stale != 0 {
		t.Fatalf("scan = %+v err=%v, want the unknown kind left alone", result, err)
	}
	intents := runTasksOfRun(t, mgr, key.RunID)
	if len(intents) != 1 || !intents[0].FireAt.Equal(execution.RunTaskTime(clk.Now().Add(unknownRunTaskKindDelay))) || intents[0].LastError == "" {
		t.Fatalf("unknown kind after the scan = %+v, want deferred by %v", intents, unknownRunTaskKindDelay)
	}
	if unclaimedRedelivery(intents[0]) {
		t.Fatal("a deferred row is not an unclaimed redelivery")
	}
}
