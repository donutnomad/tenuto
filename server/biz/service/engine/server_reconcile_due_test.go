package engine

import (
	"context"
	"testing"
	"time"

	historypkg "github.com/donutnomad/tenuto/protocol/history"
)

// 新事实已提交、WFT 调度失败的 Run（NeedsWorkflowTask，只来自旧版本）是审计项：到期扫描不处理，全量补偿补调度并
// 计数一次（tenuto.recovery.workflow_task_repairs）。
func TestFullReconcileSchedulesLostWorkflowActivation(t *testing.T) {
	t.Parallel()
	srv, mgr, clk := newOverdueServer(t)
	runID, _ := scheduleDurableTimer(t, srv, mgr, "run-reconcile-activation", time.Hour)
	srv.Stop()
	providers, collect := newMetricProbe(t)
	survivor := assembleServerWithClock(mgr, newTestTaskQueue(), newTestTaskQueue(), clk, WithTelemetry(providers))
	t.Cleanup(survivor.Stop)
	run, err := mgr.Get(runID)
	if err != nil {
		t.Fatal(err)
	}
	treeID, branchID, err := runBranchInfoFromRun(run)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Append(runID, treeID, branchID, historypkg.NewWorkflowSignaledEvent("poke", nil)); err != nil {
		t.Fatal(err)
	}
	if state, _ := mgr.GetWorkflowExecutionState(runID); !state.NeedsWorkflowTask() {
		t.Fatal("signal without a scheduled WFT must leave the run needing a workflow task")
	}

	if _, err := survivor.ScanDue(context.Background()); err != nil {
		t.Fatal(err)
	}
	if state, _ := mgr.GetWorkflowExecutionState(runID); state.OpenWorkflowTaskEventID != 0 {
		t.Fatal("the due scan must leave the audit to the full reconcile")
	}
	if _, err := survivor.DispatchPendingTasks(context.Background()); err != nil {
		t.Fatal(err)
	}
	state, err := mgr.GetWorkflowExecutionState(runID)
	if err != nil {
		t.Fatal(err)
	}
	if state.OpenWorkflowTaskEventID == 0 {
		t.Fatal("full reconcile must schedule the missing workflow task")
	}
	if got := sumInt64(t, collect(), workflowTaskRepairMetric, "", ""); got != 1 {
		t.Fatalf("workflow task repairs = %d, want 1", got)
	}
}

// 重试 Run 在首个 WFT 退避期内收到 Signal（NeedsWorkflowTask 为真、没有 open WFT）是正常状态：全量补偿与启动恢复
// 不调度，也不计入审计。
func TestReconcileDoesNotCountRetryRunInBackoff(t *testing.T) {
	t.Parallel()
	providers, collect := newMetricProbe(t)
	env := newRetryBackoffEnv(t, "wf-backoff-audit", WithTelemetry(providers))
	ctx := context.Background()
	if _, err := env.server.SignalWorkflow(ctx, "", env.workflowID, "", "poke", "", nil); err != nil {
		t.Fatal(err)
	}
	if state, _ := env.mgr.GetWorkflowExecutionState(env.retryRunID); !state.NeedsWorkflowTask() {
		t.Fatal("a signal during the backoff must leave the retry run needing a workflow task")
	}
	for range 2 {
		if _, err := env.server.DispatchPendingTasks(ctx); err != nil {
			t.Fatal(err)
		}
		if err := env.server.RecoverRunningWorkflows(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if got := env.count(t, historypkg.EventWorkflowTaskScheduled); got != 0 {
		t.Fatalf("reconcile during the backoff scheduled %d workflow tasks, want 0", got)
	}
	if got := sumInt64(t, collect(), workflowTaskRepairMetric, "", ""); got != 0 {
		t.Fatalf("workflow task repairs = %d, want 0 for a retry run in its backoff", got)
	}
}
