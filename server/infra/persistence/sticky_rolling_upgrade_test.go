package persistence

import (
	"errors"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/dispatch"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/infra/persistence/executionrepo"
)

// previousVersionWorkflowTaskFence 是上一版本（sticky 会话仍在 reducer 与 fence 里）ValidateWorkflowTaskToken 的 fence 部分，
// 按它直接读到的 tenuto_execution_states 列判定。滚动升级期间上一版本的副本用它校验本版本副本签发的 token。
func previousVersionWorkflowTaskFence(task protocol.Task, row *executionrepo.WorkflowExecutionStatePO) error {
	if row.ExecutionGeneration != task.ExecutionGeneration || row.StickyGeneration != task.StickyGeneration {
		return errors.New("workflow task token generation fence is stale")
	}
	if task.ActivationID != "" && row.CurrentActivationID != task.ActivationID {
		return errors.New("workflow task activation fence is stale")
	}
	if task.WorkflowTaskRoute == protocol.WorkflowTaskRouteSticky &&
		(row.StickyWorkerIdentity != task.WorkerIdentity || row.StickyWorkerBuildID != task.WorkerBuildID) {
		return errors.New("workflow task sticky owner fence is stale")
	}
	return nil
}

// TestPreviousVersionFenceAcceptsTokensOfThisVersion 固定滚动升级的兼容（设计 C 1.5）：本版本在 WFT 完成事务里维护
// sticky_generation 与 sticky_worker_identity / build（换 Worker 与清除时代数加一），并照常把会话代数签进 token；
// 上一版本副本按旧 fence 校验本版本签发的 token，结果与升级前相同：当前的 sticky 与普通 token 通过，会话更替之后的旧 token 被拒绝。
// 本版本写会话时把 sticky_expires_at 置 NULL，上一版本的回落扫描不会按残留的期限误判。
func TestPreviousVersionFenceAcceptsTokensOfThisVersion(t *testing.T) {
	store := requireMySQL(t)
	const runID = "run-sticky-rolling"
	startTestRunWithHistory(t, store, runID, "wf-"+runID)
	now := time.Now()
	row := func() *executionrepo.WorkflowExecutionStatePO {
		t.Helper()
		var po executionrepo.WorkflowExecutionStatePO
		if err := store.db.Where("run_id = ?", runID).Take(&po).Error; err != nil {
			t.Fatal(err)
		}
		return &po
	}
	schedule := func() int64 {
		t.Helper()
		id, inserted, err := store.Executions.AppendWorkflowTaskScheduled(runID, runID, runID, historypkg.NewWorkflowTaskScheduledEvent(10_000))
		if err != nil || !inserted {
			t.Fatalf("schedule: inserted=%v err=%v", inserted, err)
		}
		return id
	}
	// issue 按本版本领取的流程准备并开始 open WFT 的投递：从会话解析路由（与投递时相同），领取的 Worker 是 worker，
	// 签进 token 的是会话代数与执行代数。
	issue := func(scheduledID int64, worker string) protocol.Task {
		t.Helper()
		session, state, err := store.Executions.GetStickySession(runID)
		if err != nil {
			t.Fatal(err)
		}
		task := protocol.Task{Type: protocol.TaskTypeWorkflow, RunID: runID, ScheduledEventID: scheduledID}
		if session.Routable(state.WorkflowTaskView(), time.Now()) {
			task.WorkflowTaskRoute, task.StickyTarget, task.StickyGeneration = protocol.WorkflowTaskRouteSticky, session.WorkerIdentity, session.Generation
		}
		task = dispatch.PrepareWorkflowTask(task, dispatch.WorkflowTaskRun{Namespace: protocol.DefaultNamespace, WorkflowType: "wf", ProgramVersion: "v1"},
			dispatch.WorkflowTaskWorker{Identity: worker, BuildID: "build-1"},
			&dispatch.WorkflowTaskState{ExecutionGeneration: state.ExecutionGeneration, StickyGeneration: session.Generation, StickyWorkerIdentity: session.WorkerIdentity},
			historypkg.ExecutorABIVersionV1)
		task.ActivationID = historypkg.WorkflowActivationID(task)
		if err := store.Executions.RunInTx(func(tx execution.ExecutionTx) error {
			result, err := execution.StartWorkflowTask(tx, execution.WorkflowTaskStart{
				RunID: runID, TreeID: runID, BranchID: runID, ScheduledEventID: scheduledID,
				ExecutionGeneration: task.ExecutionGeneration, ActivationID: task.ActivationID,
				WorkerIdentity: worker, WorkerBuildID: "build-1", ProgramVersion: "v1", Timeout: time.Minute, Now: now,
			})
			if err == nil && !result.Started {
				err = errors.New("workflow task did not start")
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return task
	}
	// complete 按本版本的完成事务关闭 WFT：worker 非空时是增量完成，会话绑定给它；为空时是全量完成，清除绑定。
	complete := func(scheduledID int64, worker string) {
		t.Helper()
		if err := store.Executions.RunInTx(func(tx execution.ExecutionTx) error {
			closedID, _, err := tx.AppendWorkflowTaskClosed(runID, runID, runID, historypkg.NewWorkflowTaskCompletedEvent(scheduledID, worker))
			if err != nil {
				return err
			}
			_, err = execution.CommitWorkflowTaskStickySession(tx, runID, closedID, worker, "build-1")
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	accepts := func(step string, task protocol.Task) {
		t.Helper()
		if err := previousVersionWorkflowTaskFence(task, row()); err != nil {
			t.Fatalf("%s: previous version rejected a token of this version: %v (task %+v)", step, err, task)
		}
	}
	rejects := func(step string, task protocol.Task) {
		t.Helper()
		if err := previousVersionWorkflowTaskFence(task, row()); err == nil {
			t.Fatalf("%s: previous version accepted a superseded token %+v", step, task)
		}
	}

	first := schedule()
	firstTask := issue(first, "worker-a")
	accepts("first workflow task (normal route)", firstTask)
	complete(first, "worker-a")
	if po := row(); po.StickyWorkerIdentity != "worker-a" || po.StickyGeneration != 1 || po.StickyExpiresAt != nil {
		t.Fatalf("after binding worker-a: identity=%q generation=%d expires=%v", po.StickyWorkerIdentity, po.StickyGeneration, po.StickyExpiresAt)
	}

	second := schedule()
	secondTask := issue(second, "worker-a")
	if secondTask.WorkflowTaskRoute != protocol.WorkflowTaskRouteSticky {
		t.Fatalf("second workflow task route = %q, want sticky to worker-a", secondTask.WorkflowTaskRoute)
	}
	accepts("sticky workflow task of worker-a", secondTask)

	// 增量完成换了 Worker：代数加一，worker-a 那份旧 token 被旧 fence 拒绝，与升级前相同。
	complete(second, "worker-b")
	third := schedule()
	thirdTask := issue(third, "worker-b")
	if thirdTask.WorkflowTaskRoute != protocol.WorkflowTaskRouteSticky || thirdTask.StickyGeneration != 2 {
		t.Fatalf("third workflow task = %+v, want sticky to worker-b at generation 2", thirdTask)
	}
	accepts("sticky workflow task of worker-b", thirdTask)
	rejects("worker-a token after worker-b took over", secondTask)

	// 全量完成清除绑定：代数再加一，之后的普通投递照常通过旧 fence。
	complete(third, "")
	if po := row(); po.StickyWorkerIdentity != "" || po.StickyGeneration != 3 || po.StickyExpiresAt != nil {
		t.Fatalf("after a full completion: identity=%q generation=%d expires=%v", po.StickyWorkerIdentity, po.StickyGeneration, po.StickyExpiresAt)
	}
	fourth := schedule()
	fourthTask := issue(fourth, "worker-c")
	if fourthTask.WorkflowTaskRoute == protocol.WorkflowTaskRouteSticky {
		t.Fatalf("fourth workflow task routed sticky after the binding was cleared: %+v", fourthTask)
	}
	accepts("normal workflow task after the clear", fourthTask)
	rejects("worker-b token after the clear", thirdTask)
}
