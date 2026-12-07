package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/program/programtest"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/clock/clocktest"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// ============================================
// 子 Workflow 与 Run 关闭后的动作做成投递意图（D13）
// ============================================
// 测试策略（假时钟；用故障注入模拟「事实已提交、事务外的动作没有做完」，即进程在提交之后、动作之前退出）:
// - Happy Path: 四种行写入的键与时机；动作做完之后行被快路径删除，没有残留；没有子 Workflow 的 Run 不写行。
// - Error Case: 每种行在动作没有做完时留下，扫描器在 fire_at 之后完成动作并删行，延迟上界为快路径宽限。
// - Edge Case: child_cancel 在子 Run 还没有建好时等待；重复投递只生效一次；目标 Run 已不存在、父 Run 已终态时删行不报错；
//   失败按 RunTaskRedeliveryWait 退避。
// - Edge Case: 写入开关关闭（版本 N）时不写行，动作与原来一致。
// ============================================

type outboxTree struct {
	srv         *Server
	mgr         *failingEventManager
	clk         *clocktest.Fake
	parentRunID string
	childType   string
}

// newOutboxTree 打开行写入，建一个已启动的父 Run 与已登记的子 Workflow 类型。
func newOutboxTree(t *testing.T, name string) *outboxTree {
	t.Helper()
	t.Cleanup(execution.SetChildOutboxForTest(true))
	clk := clocktest.NewFake(testClockStart)
	mgr := &failingEventManager{ExecutionManager: memory.NewExecutionManager().WithClock(clk)}
	srv := assembleServerWithClock(mgr, newTestTaskQueue(), newTestTaskQueue(), clk)
	t.Cleanup(srv.Stop)
	register := func(kind string) string {
		ref, err := srv.Definitions().RegisterWorkflowInNamespace(protocol.DefaultNamespace, &program.WorkflowConfig{Type: kind + "-" + name, Program: programtest.Noop()})
		if err != nil {
			t.Fatal(err)
		}
		return ref.WorkflowType
	}
	parentType := register("parent")
	tree := &outboxTree{srv: srv, mgr: mgr, clk: clk, parentRunID: "run-parent-" + name, childType: register("child")}
	createStartedRunForTest(t, mgr, &execution.Run{
		ID: tree.parentRunID, Namespace: protocol.DefaultNamespace, WorkflowID: parentType, WorkflowType: parentType,
		Status: history.StatusRunning, CreatedAt: clk.Now(),
	})
	if err := mgr.RunInTx(func(tx execution.ExecutionTx) error {
		_, err := tx.SetCurrentRunCAS(protocol.DefaultNamespace, parentType, "", tree.parentRunID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return tree
}

// commit 在 runID 上打开一个 WFT 并以 commands 完成它，返回完成的错误（事务外动作的错误也在其中）。
func (tree *outboxTree) commit(t *testing.T, runID string, commands ...history.Command) error {
	t.Helper()
	wftID := appendOpenWorkflowTaskForTest(t, tree.mgr, runID)
	return tree.srv.HandleWorkflowTaskCompleted(tree.srv.WorkflowTaskContext(context.Background(), runID, wftID), runID, wftID, commands, "")
}

func (tree *outboxTree) mustCommit(t *testing.T, runID string, commands ...history.Command) {
	t.Helper()
	if err := tree.commit(t, runID, commands...); err != nil {
		t.Fatal(err)
	}
}

// startChild 由父 Run 启动子 Workflow，返回它的子关联。
func (tree *outboxTree) startChild(t *testing.T, childID string, policy protocol.ParentClosePolicy) *execution.ChildWorkflowState {
	t.Helper()
	tree.mustCommit(t, tree.parentRunID, history.Command{
		Type: history.CmdStartChildWorkflow, ChildID: childID, WorkflowType: tree.childType, ParentClosePolicy: policy,
	})
	return tree.link(t, childID)
}

func (tree *outboxTree) link(t *testing.T, childID string) *execution.ChildWorkflowState {
	t.Helper()
	states, err := tree.mgr.ListChildWorkflowStates(tree.parentRunID)
	if err != nil {
		t.Fatal(err)
	}
	for _, state := range states {
		if state.ChildID == childID {
			return state
		}
	}
	t.Fatalf("parent has no child %s", childID)
	return nil
}

// rows 返回 runID 上 kind 种类的投递意图。
func (tree *outboxTree) rows(t *testing.T, runID string, kind execution.RunTaskKind) []*execution.RunTask {
	t.Helper()
	var out []*execution.RunTask
	for _, task := range runTasksOfRun(t, tree.mgr, runID) {
		if task.Kind == kind {
			out = append(out, task)
		}
	}
	return out
}

// scan 做一轮扫描：先把假时钟推进 advance，再扫描，返回结果与错误。
func (tree *outboxTree) scan(advance time.Duration) (DueScanResult, error) {
	tree.clk.Advance(advance)
	return tree.srv.ScanDue(context.Background())
}

func (tree *outboxTree) mustScan(t *testing.T, advance time.Duration) DueScanResult {
	t.Helper()
	result, err := tree.scan(advance)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func (tree *outboxTree) ensure(t *testing.T, key execution.RunTaskKey) {
	t.Helper()
	if _, err := tree.mgr.EnsureRunTask(&execution.RunTask{RunTaskKey: key, Namespace: protocol.DefaultNamespace, FireAt: tree.clk.Now()}); err != nil {
		t.Fatal(err)
	}
}

func (tree *outboxTree) allChildRows(t *testing.T) []*execution.RunTask {
	t.Helper()
	all, err := tree.mgr.ListDueRunTasks(time.Date(9000, 1, 1, 0, 0, 0, 0, time.UTC), 1000)
	if err != nil {
		t.Fatal(err)
	}
	var out []*execution.RunTask
	for _, task := range all {
		if execution.IsChildRunTask(task.Kind) {
			out = append(out, task)
		}
	}
	return out
}

func (tree *outboxTree) noChildRows(t *testing.T) {
	t.Helper()
	if rows := tree.allChildRows(t); len(rows) != 0 {
		t.Fatalf("child workflow intents left behind: %+v", rows)
	}
}

// 子 Workflow 的整个生命周期（启动、取消请求、子终态传播、父终态）在行写入打开时没有行残留：快路径做完动作之后删行。
// 没有子 Workflow 的 Run 关闭时不写 parent_close_policy 行。
func TestChildOutboxFastPathLeavesNoRows(t *testing.T) {
	tree := newOutboxTree(t, "fast-path")
	link := tree.startChild(t, "#c1", protocol.ParentClosePolicyTerminate)
	tree.noChildRows(t)
	if !tree.srv.runExists(link.ChildRunID) {
		t.Fatal("the fast path did not start the child")
	}
	tree.mustCommit(t, tree.parentRunID, history.Command{Type: history.CmdRequestCancelChildWorkflow, ChildID: "#c1"})
	tree.noChildRows(t)
	if state, err := tree.mgr.GetWorkflowExecutionState(link.ChildRunID); err != nil || !state.CancelRequested {
		t.Fatalf("child state = %+v err=%v, want the cancellation request", state, err)
	}
	tree.mustCommit(t, link.ChildRunID, history.Command{Type: history.CmdCompleteWorkflow, Output: map[string]any{"ok": true}})
	tree.noChildRows(t)
	if got := tree.link(t, "#c1"); got.Status != execution.ChildWorkflowStatusEnums.Completed {
		t.Fatalf("child link = %q, want completed", got.Status)
	}

	// 父 Run 带着仍在运行的子 Workflow 关闭：策略在快路径里执行，行同样没有残留。
	second := tree.startChild(t, "#c2", protocol.ParentClosePolicyTerminate)
	tree.mustCommit(t, tree.parentRunID, history.Command{Type: history.CmdCompleteWorkflow})
	tree.noChildRows(t)
	if child, err := tree.mgr.Get(second.ChildRunID); err != nil || child.Status != history.StatusTerminated {
		t.Fatalf("child after the parent closed = %+v err=%v, want terminated by the policy", child, err)
	}

	// 没有子 Workflow 的 Run：关闭事务不写行（快路径没有删行的语句，写了就会残留）。
	lonely := createLonelyRun(t, tree, "lonely")
	tree.mustCommit(t, lonely, history.Command{Type: history.CmdCompleteWorkflow})
	tree.noChildRows(t)
}

func createLonelyRun(t *testing.T, tree *outboxTree, name string) string {
	t.Helper()
	run := &execution.Run{
		ID: "run-" + name, Namespace: protocol.DefaultNamespace, WorkflowID: tree.childType + "/" + name, WorkflowType: tree.childType,
		Status: history.StatusRunning, CreatedAt: tree.clk.Now(),
	}
	createStartedRunForTest(t, tree.mgr, run)
	return run.ID
}

// 写入开关关闭（版本 N）：动作照常由快路径执行，不写任何行；故障注入让动作没有做完时也没有行（由全量补偿兜底）。
func TestChildOutboxOffWritesNoRows(t *testing.T) {
	tree := newOutboxTree(t, "off")
	restore := execution.SetChildOutboxForTest(false)
	defer restore()

	tree.mgr.failOn(history.EventWorkflowStarted)
	link := tree.startChild(t, "#c1", protocol.ParentClosePolicyTerminate)
	tree.mgr.failOn("")
	if tree.srv.runExists(link.ChildRunID) {
		t.Fatal("the injected failure did not stop the child start")
	}
	tree.noChildRows(t)
	if result := tree.mustScan(t, execution.RunTaskFastPathGrace); result.ChildActions != 0 || tree.srv.runExists(link.ChildRunID) {
		t.Fatalf("scan = %+v, want nothing to do without rows", result)
	}
	// 与原来一致：全量补偿补建子 Run。
	if err := tree.srv.recoverChildWorkflows(context.Background(), tree.parentRunID); err != nil {
		t.Fatal(err)
	}
	if !tree.srv.runExists(link.ChildRunID) {
		t.Fatal("the reconciler did not start the child")
	}
	tree.mustCommit(t, link.ChildRunID, history.Command{Type: history.CmdCompleteWorkflow})
	tree.mustCommit(t, tree.parentRunID, history.Command{Type: history.CmdCompleteWorkflow})
	tree.noChildRows(t)
}

// child_start：父 WFT 完成事务写行（键为父 Run、child_start、子关联的 ScheduledEventID）；子 Run 没有建起来时行留着，
// 扫描器在宽限之后建子 Run、回写子关联并删行；重复投递不再建第二个。
func TestChildStartIntentCompletesTheStartAfterACrash(t *testing.T) {
	tree := newOutboxTree(t, "start")
	start := tree.clk.Now()
	tree.mgr.failOn(history.EventWorkflowStarted)
	link := tree.startChild(t, "#c1", protocol.ParentClosePolicyTerminate)
	tree.mgr.failOn("")

	rows := tree.rows(t, tree.parentRunID, execution.RunTaskChildStart)
	if len(rows) != 1 || rows[0].ScheduledEventID != link.ScheduledEventID || !rows[0].FireAt.Equal(start.Add(execution.RunTaskFastPathGrace)) {
		t.Fatalf("child_start rows = %+v, want one keyed by the child link %d, due after the fast path grace", rows, link.ScheduledEventID)
	}
	if tree.srv.runExists(link.ChildRunID) {
		t.Fatal("the injected failure did not stop the child start")
	}
	if result := tree.mustScan(t, execution.RunTaskFastPathGrace-time.Millisecond); result.ChildActions != 0 {
		t.Fatalf("scan before the grace = %+v, want nothing due", result)
	}
	if result := tree.mustScan(t, time.Millisecond); result.ChildActions != 1 {
		t.Fatalf("scan at the grace = %+v, want the child started", result)
	}
	child, err := tree.mgr.Get(link.ChildRunID)
	if err != nil || child.ParentRunID != tree.parentRunID || child.ParentScheduledEventID != link.ScheduledEventID {
		t.Fatalf("child run = %+v err=%v", child, err)
	}
	if got := tree.link(t, "#c1"); got.Status != execution.ChildWorkflowStatusEnums.Started {
		t.Fatalf("child link = %q, want started", got.Status)
	}
	tree.noChildRows(t)

	// 重复投递：同一行再来一份，不建第二个子 Run。
	tree.ensure(t, execution.ChildStartIntentKey(tree.parentRunID, link.ScheduledEventID))
	if result := tree.mustScan(t, 0); result.ChildActions != 1 {
		t.Fatalf("duplicate scan = %+v", result)
	}
	events, _ := tree.mgr.GetEvents(link.ChildRunID)
	if countEngineEvents(events, history.EventWorkflowStarted) != 1 {
		t.Fatalf("child started %d times", countEngineEvents(events, history.EventWorkflowStarted))
	}
	tree.noChildRows(t)
}

// child_cancel：写在 RequestCancelChild 的完成事务里；子 Run 没有建好时等待（行留着、推后一个宽限），子 Run 建好后发出
// 取消请求；已发出的请求不重复。
func TestChildCancelIntentWaitsForTheChildThenRequestsCancellation(t *testing.T) {
	tree := newOutboxTree(t, "cancel-wait")
	tree.mgr.failOn(history.EventWorkflowStarted)
	link := tree.startChild(t, "#c1", protocol.ParentClosePolicyAbandon)
	tree.mgr.failOn("")
	tree.mustCommit(t, tree.parentRunID, history.Command{Type: history.CmdRequestCancelChildWorkflow, ChildID: "#c1"})

	cancelRows := tree.rows(t, tree.parentRunID, execution.RunTaskChildCancel)
	if len(cancelRows) != 1 || cancelRows[0].ScheduledEventID != link.ScheduledEventID {
		t.Fatalf("child_cancel rows = %+v, want one keyed by the child link %d", cancelRows, link.ScheduledEventID)
	}
	if !tree.link(t, "#c1").CancelRequested {
		t.Fatal("the child link did not record the cancellation request")
	}

	// 同一轮：child_cancel 排在 child_start 之前，子 Run 还没有，等待；child_start 建出子 Run。
	if result := tree.mustScan(t, execution.RunTaskFastPathGrace); result.ChildActions != 1 {
		t.Fatalf("first scan = %+v, want only the child start done", result)
	}
	if rows := tree.rows(t, tree.parentRunID, execution.RunTaskChildCancel); len(rows) != 1 || rows[0].Deliveries != 0 {
		t.Fatalf("child_cancel rows after the first scan = %+v, want the waiting row kept", rows)
	}
	if state, _ := tree.mgr.GetWorkflowExecutionState(link.ChildRunID); state.CancelRequested {
		t.Fatal("cancellation was requested before the wait ended")
	}
	if result := tree.mustScan(t, execution.RunTaskFastPathGrace); result.ChildActions != 1 {
		t.Fatalf("second scan = %+v, want the cancellation requested", result)
	}
	if state, _ := tree.mgr.GetWorkflowExecutionState(link.ChildRunID); !state.CancelRequested {
		t.Fatal("the child did not receive the cancellation request")
	}
	tree.noChildRows(t)

	// 重复投递只生效一次。
	tree.ensure(t, execution.ChildCancelIntentKey(tree.parentRunID, link.ScheduledEventID))
	tree.mustScan(t, 0)
	events, _ := tree.mgr.GetEvents(link.ChildRunID)
	if countEngineEvents(events, history.EventWorkflowCancellationRequested) != 1 {
		t.Fatalf("child recorded %d cancellation requests", countEngineEvents(events, history.EventWorkflowCancellationRequested))
	}
	tree.noChildRows(t)
}

// child_cancel：子 Run 已建好、取消请求写入失败（进程在提交之后退出）时，扫描器补发。
func TestChildCancelIntentRequestsCancellationAfterACrash(t *testing.T) {
	tree := newOutboxTree(t, "cancel-crash")
	link := tree.startChild(t, "#c1", protocol.ParentClosePolicyAbandon)
	tree.mgr.failOn(history.EventWorkflowCancellationRequested)
	tree.mustCommit(t, tree.parentRunID, history.Command{Type: history.CmdRequestCancelChildWorkflow, ChildID: "#c1"})
	tree.mgr.failOn("")
	if rows := tree.rows(t, tree.parentRunID, execution.RunTaskChildCancel); len(rows) != 1 {
		t.Fatalf("child_cancel rows = %+v, want the failed request kept", rows)
	}
	if state, _ := tree.mgr.GetWorkflowExecutionState(link.ChildRunID); state.CancelRequested {
		t.Fatal("the injected failure did not stop the cancellation request")
	}
	if result := tree.mustScan(t, execution.RunTaskFastPathGrace); result.ChildActions != 1 {
		t.Fatalf("scan = %+v", result)
	}
	if state, _ := tree.mgr.GetWorkflowExecutionState(link.ChildRunID); !state.CancelRequested {
		t.Fatal("the scanner did not request the cancellation")
	}
	tree.noChildRows(t)
}

// child_close：子 Run 的终态事务写行（run_id 是子 Run，scheduled_event_id 是它的 ParentScheduledEventID）；传播到父 Run
// 失败时行留着，扫描器补传播并调度父 WFT；重复投递不再追加第二个子关闭事件。
func TestChildCloseIntentPropagatesAfterACrash(t *testing.T) {
	tree := newOutboxTree(t, "close")
	link := tree.startChild(t, "#c1", protocol.ParentClosePolicyAbandon)
	tree.mgr.failOn(history.EventChildWorkflowCompleted)
	if err := tree.commit(t, link.ChildRunID, history.Command{Type: history.CmdCompleteWorkflow, Output: map[string]any{"ok": true}}); !errors.Is(err, errAppendEventFailed) {
		t.Fatalf("complete child = %v, want the propagation failure", err)
	}
	tree.mgr.failOn("")

	rows := tree.rows(t, link.ChildRunID, execution.RunTaskChildClose)
	if len(rows) != 1 || rows[0].ScheduledEventID != link.ScheduledEventID {
		t.Fatalf("child_close rows = %+v, want one keyed by the parent's scheduled event %d", rows, link.ScheduledEventID)
	}
	if got := tree.link(t, "#c1"); got.IsTerminal() {
		t.Fatalf("child link = %q, want still open before the scan", got.Status)
	}
	if result := tree.mustScan(t, execution.RunTaskFastPathGrace); result.ChildActions != 1 {
		t.Fatalf("scan = %+v", result)
	}
	if got := tree.link(t, "#c1"); got.Status != execution.ChildWorkflowStatusEnums.Completed {
		t.Fatalf("child link = %q, want completed", got.Status)
	}
	parentEvents, _ := tree.mgr.GetEvents(tree.parentRunID)
	if countEngineEvents(parentEvents, history.EventChildWorkflowCompleted) != 1 || openWorkflowTaskScheduledIDInEvents(parentEvents) == 0 {
		t.Fatalf("parent history after the scan: completed events %d, open workflow task %d",
			countEngineEvents(parentEvents, history.EventChildWorkflowCompleted), openWorkflowTaskScheduledIDInEvents(parentEvents))
	}
	tree.noChildRows(t)

	tree.ensure(t, execution.RunTaskKey{RunID: link.ChildRunID, Kind: execution.RunTaskChildClose, ScheduledEventID: link.ScheduledEventID})
	tree.mustScan(t, 0)
	parentEvents, _ = tree.mgr.GetEvents(tree.parentRunID)
	if countEngineEvents(parentEvents, history.EventChildWorkflowCompleted) != 1 {
		t.Fatalf("parent recorded %d child completions", countEngineEvents(parentEvents, history.EventChildWorkflowCompleted))
	}
}

// parent_close_policy：父 Run 的终态事务写行（只在父 Run 有子 Workflow 时）；策略没有做完时行留着，扫描器按策略终止子 Run；
// 重复投递对已终止的子 Run 不再生效。
func TestParentClosePolicyIntentAppliesThePolicyAfterACrash(t *testing.T) {
	tree := newOutboxTree(t, "policy")
	link := tree.startChild(t, "#c1", protocol.ParentClosePolicyTerminate)
	tree.mgr.failOn(history.EventWorkflowTerminated)
	tree.mustCommit(t, tree.parentRunID, history.Command{Type: history.CmdCompleteWorkflow})
	tree.mgr.failOn("")

	rows := tree.rows(t, tree.parentRunID, execution.RunTaskParentClosePolicy)
	if len(rows) != 1 || rows[0].ScheduledEventID != 0 {
		t.Fatalf("parent_close_policy rows = %+v, want one with scheduled_event_id 0", rows)
	}
	if child, _ := tree.mgr.Get(link.ChildRunID); child.Status != history.StatusRunning {
		t.Fatalf("child = %s, want still running after the injected failure", child.Status)
	}
	if result := tree.mustScan(t, execution.RunTaskFastPathGrace); result.ChildActions != 1 {
		t.Fatalf("scan = %+v", result)
	}
	if child, _ := tree.mgr.Get(link.ChildRunID); child.Status != history.StatusTerminated {
		t.Fatalf("child = %s, want terminated by the policy", child.Status)
	}
	tree.noChildRows(t)

	tree.ensure(t, execution.ParentClosePolicyIntentKey(tree.parentRunID))
	tree.mustScan(t, 0)
	events, _ := tree.mgr.GetEvents(link.ChildRunID)
	if countEngineEvents(events, history.EventWorkflowTerminated) != 1 {
		t.Fatalf("child terminated %d times", countEngineEvents(events, history.EventWorkflowTerminated))
	}
}

// parent_close_policy 在 continue-as-new 这类「Run 关闭但 Workflow 继续」的终态里同样写行（子 Workflow 属于关闭的那个 Run）。
func TestParentClosePolicyIntentIsWrittenWhenTheRunContinuesAsNew(t *testing.T) {
	tree := newOutboxTree(t, "continues")
	link := tree.startChild(t, "#c1", protocol.ParentClosePolicyTerminate)
	tree.mgr.failOn(history.EventWorkflowTerminated)
	tree.mustCommit(t, tree.parentRunID, history.Command{Type: history.CmdContinueAsNew, WorkflowType: "", Input: map[string]any{}})
	tree.mgr.failOn("")
	if rows := tree.rows(t, tree.parentRunID, execution.RunTaskParentClosePolicy); len(rows) != 1 {
		t.Fatalf("parent_close_policy rows after continue-as-new = %+v, want one", rows)
	}
	if rows := tree.rows(t, link.ChildRunID, execution.RunTaskChildClose); len(rows) != 0 {
		t.Fatalf("child_close rows = %+v, want none for a running child", rows)
	}
}

// 目标 Run 已不存在（保留期删除）、父 Run 已终态时，扫描器删行且不报错；不认识的子关联同样。
func TestChildRunTasksOfMissingTargetsAreDeleted(t *testing.T) {
	tree := newOutboxTree(t, "missing")
	terminated := createLonelyRun(t, tree, "terminated-parent")
	if err := tree.srv.TerminateWorkflow(context.Background(), "", "", terminated, "stop"); err != nil {
		t.Fatal(err)
	}
	for _, key := range []execution.RunTaskKey{
		{RunID: "run-ghost", Kind: execution.RunTaskChildStart, ScheduledEventID: 7},
		{RunID: "run-ghost", Kind: execution.RunTaskChildCancel, ScheduledEventID: 7},
		{RunID: "run-ghost", Kind: execution.RunTaskChildClose, ScheduledEventID: 7},
		{RunID: "run-ghost", Kind: execution.RunTaskParentClosePolicy},
		{RunID: tree.parentRunID, Kind: execution.RunTaskChildStart, ScheduledEventID: 99},  // 没有这个子关联
		{RunID: tree.parentRunID, Kind: execution.RunTaskChildCancel, ScheduledEventID: 99}, // 没有这个子关联
		{RunID: terminated, Kind: execution.RunTaskChildStart, ScheduledEventID: 5},         // 父 Run 已终态
		{RunID: terminated, Kind: execution.RunTaskChildCancel, ScheduledEventID: 5},        // 父 Run 已终态
		{RunID: terminated, Kind: execution.RunTaskChildClose, ScheduledEventID: 5},         // 没有 parent，终态事件无需传播
	} {
		tree.ensure(t, key)
	}
	result := tree.mustScan(t, 0)
	if result.ChildActions != 9 {
		t.Fatalf("scan = %+v, want all nine rows done", result)
	}
	tree.noChildRows(t)
}

// 动作失败时行按 RunTaskRedeliveryWait 退避（deliveries 记失败次数），到期后重试；扫描汇总错误。
func TestChildRunTaskFailureBacksOff(t *testing.T) {
	tree := newOutboxTree(t, "backoff")
	tree.mgr.failOn(history.EventWorkflowStarted)
	link := tree.startChild(t, "#c1", protocol.ParentClosePolicyTerminate)

	result, err := tree.scan(execution.RunTaskFastPathGrace)
	if err == nil || result.ChildActions != 0 {
		t.Fatalf("scan while the start keeps failing = %+v err=%v, want the error reported", result, err)
	}
	rows := tree.rows(t, tree.parentRunID, execution.RunTaskChildStart)
	if len(rows) != 1 || rows[0].Deliveries != 1 || !rows[0].FireAt.Equal(execution.RunTaskTime(tree.clk.Now().Add(execution.RunTaskRedeliveryWait(1)))) {
		t.Fatalf("rows after one failure = %+v, want deliveries 1 and the first backoff", rows)
	}
	tree.mgr.failOn("")
	if result := tree.mustScan(t, execution.RunTaskRedeliveryWait(1)-time.Millisecond); result.ChildActions != 0 {
		t.Fatalf("scan before the backoff ends = %+v", result)
	}
	if result := tree.mustScan(t, time.Millisecond); result.ChildActions != 1 || !tree.srv.runExists(link.ChildRunID) {
		t.Fatalf("scan after the backoff = %+v, want the child started", result)
	}
	tree.noChildRows(t)
}

// reset 终止被取代的子 Run 不向父 Run 传播（父 Run 的子关联已改指新 Run），也就没有 child_close 行。
func TestResetOfAChildWritesNoChildCloseIntent(t *testing.T) {
	tree := newOutboxTree(t, "reset-child")
	link := tree.startChild(t, "#c1", protocol.ParentClosePolicyAbandon)
	ctx := context.Background()
	childWFT := openWorkflowTaskForTest(t, tree.mgr, link.ChildRunID)
	if err := tree.srv.HandleWorkflowTaskCompleted(tree.srv.WorkflowTaskContext(ctx, link.ChildRunID, childWFT), link.ChildRunID, childWFT, nil, ""); err != nil {
		t.Fatal(err)
	}
	newRunID, err := tree.srv.ResetWorkflow(ctx, execution.ResetWorkflowRequest{RunID: link.ChildRunID, Reason: "redo", ResetType: execution.ResetTypeEnums.LastWorkflowTask})
	if err != nil {
		t.Fatal(err)
	}
	if rows := tree.rows(t, link.ChildRunID, execution.RunTaskChildClose); len(rows) != 0 {
		t.Fatalf("child_close rows of the replaced run = %+v, want none", rows)
	}
	if got := tree.link(t, "#c1"); got.ChildRunID != newRunID || got.IsTerminal() {
		t.Fatalf("child link = %+v, want repointed to %s and open", got, newRunID)
	}
	// 新 Run 的终态写自己的 child_close 行，传播失败时留着。
	tree.mgr.failOn(history.EventChildWorkflowCompleted)
	newWFT := openWorkflowTaskForTest(t, tree.mgr, newRunID)
	_ = tree.srv.HandleWorkflowTaskCompleted(tree.srv.WorkflowTaskContext(ctx, newRunID, newWFT), newRunID, newWFT,
		[]history.Command{{Type: history.CmdCompleteWorkflow}}, "")
	tree.mgr.failOn("")
	if rows := tree.rows(t, newRunID, execution.RunTaskChildClose); len(rows) != 1 {
		t.Fatalf("child_close rows of the reset run = %+v, want one", rows)
	}
	tree.mustScan(t, execution.RunTaskFastPathGrace)
	if got := tree.link(t, "#c1"); got.Status != execution.ChildWorkflowStatusEnums.Completed {
		t.Fatalf("child link = %q, want completed through the reset run", got.Status)
	}
	tree.noChildRows(t)
}

// 子 Run 在父 Run 关闭、父关闭策略执行之后才建好（另一个副本上慢的快路径、或扫描器）：建好之后读到父 Run 已终态，立即补做策略，
// 子 Run 不会作为孤儿继续运行。
func TestChildStartedAfterTheParentClosedIsTerminatedByThePolicy(t *testing.T) {
	tree := newOutboxTree(t, "late-child")
	tree.mgr.failOn(history.EventWorkflowStarted)
	link := tree.startChild(t, "#c1", protocol.ParentClosePolicyTerminate)
	tree.mgr.failOn("")
	// 父 Run 关闭：子 Run 还没有，策略没有对象；终态事务删掉 child_start 行。
	tree.mustCommit(t, tree.parentRunID, history.Command{Type: history.CmdCompleteWorkflow})
	tree.noChildRows(t)
	if tree.srv.runExists(link.ChildRunID) {
		t.Fatal("the child must not exist before the late start")
	}

	configRef, err := tree.srv.workflowConfigRef(protocol.DefaultNamespace, link.WorkflowType, link.WorkflowConfigVersion)
	if err != nil {
		t.Fatal(err)
	}
	if err := tree.srv.startChildWorkflowRunWithRef(context.Background(), parentChildRunRequest{
		parentRunID: tree.parentRunID, childID: link.ChildID, childRunID: link.ChildRunID, scheduledEventID: link.ScheduledEventID, configRef: configRef,
	}); err != nil {
		t.Fatal(err)
	}
	if child, err := tree.mgr.Get(link.ChildRunID); err != nil || child.Status != history.StatusTerminated {
		t.Fatalf("late child = %+v err=%v, want terminated by the parent close policy", child, err)
	}
	tree.noChildRows(t)
}

// 子 Run 在父 Run 关闭之后才建好，提交后进程在事务外动作（读父 Run、执行策略）之前崩溃：策略由同一事务写下的
// parent_close_policy 行承载，扫描器在快路径宽限之后执行，不等审计。
func TestLateChildPolicyRowIsWrittenInTheChildStartTransaction(t *testing.T) {
	tree := newOutboxTree(t, "late-child-crash")
	tree.mgr.failOn(history.EventWorkflowStarted)
	link := tree.startChild(t, "#c1", protocol.ParentClosePolicyTerminate)
	tree.mgr.failOn("")
	tree.mustCommit(t, tree.parentRunID, history.Command{Type: history.CmdCompleteWorkflow})
	tree.noChildRows(t)

	configRef, err := tree.srv.workflowConfigRef(protocol.DefaultNamespace, link.WorkflowType, link.WorkflowConfigVersion)
	if err != nil {
		t.Fatal(err)
	}
	// 只做子 Run 提交的事务（createStartedRun 带 MarkChildStarted），不做提交之后的 enforcePolicyForLateChild：模拟崩溃。
	child := execution.ChildStart{
		ParentRunID: tree.parentRunID, ChildID: link.ChildID, ChildRunID: link.ChildRunID, ScheduledEventID: link.ScheduledEventID,
		Namespace: configRef.Namespace, WorkflowType: configRef.WorkflowType, ConfigVersion: configRef.Version,
	}
	now := tree.srv.clock.Now()
	if err := tree.srv.createStartedRun(context.Background(), execution.NewChildRun(child, now), func(tx execution.ExecutionTx) error {
		return execution.MarkChildStarted(tx, child, now)
	}); err != nil {
		t.Fatal(err)
	}
	if rows := tree.rows(t, tree.parentRunID, execution.RunTaskParentClosePolicy); len(rows) != 1 {
		t.Fatalf("parent_close_policy rows after the late child committed = %+v, want one", rows)
	}
	if got, err := tree.mgr.Get(link.ChildRunID); err != nil || got.Status != history.StatusRunning {
		t.Fatalf("late child before the scan = %+v err=%v, want running", got, err)
	}
	if result := tree.mustScan(t, execution.RunTaskFastPathGrace-time.Millisecond); result.ChildActions != 0 {
		t.Fatalf("scan inside the grace = %+v, want nothing", result)
	}
	if result := tree.mustScan(t, time.Millisecond); result.ChildActions != 1 {
		t.Fatalf("scan after the grace = %+v, want the policy executed", result)
	}
	if got, err := tree.mgr.Get(link.ChildRunID); err != nil || got.Status != history.StatusTerminated {
		t.Fatalf("late child after the scan = %+v err=%v, want terminated by the parent close policy", got, err)
	}
	tree.noChildRows(t)
}
