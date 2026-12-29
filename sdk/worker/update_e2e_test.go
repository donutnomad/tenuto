package worker_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/worker"
)

const firstTaskUpdateSrc = `package orders

import (
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

func Counter(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	inflight := 0
	total := 0
	if err := workflow.SetUpdateHandler(ctx, "add", func(ctx workflow.Context, v int) (int, error) {
		inflight++
		err := workflow.Sleep(ctx, 5*time.Millisecond)
		total += v
		inflight--
		return total, err
	}); err != nil {
		return nil, err
	}
	if err := workflow.Await(ctx, func() bool { return inflight == 0 }); err != nil {
		return nil, err
	}
	return map[string]any{"total": total}, nil
}
`

// UpdateWithStart 的 Update 在首个 Workflow Task 之前到达：主流程等在途 handler 归零才返回，调用方拿到结果。
func TestUpdateWithStartIsHandledBeforeWorkflowReturns(t *testing.T) {
	t.Parallel()
	ctx, c := startE2E(t)
	startE2EWorker(t, ctx, c, worker.Options{Workflows: []registration.Definition{e2eDefinition(t, "counter", "Counter", firstTaskUpdateSrc)}, Identity: "w", BuildID: "v1"})
	start := c.NewWithStartWorkflowOperation(client.StartWorkflowOptions{ID: "counter", WorkflowIDConflictPolicy: client.WorkflowIDConflictPolicyUseExisting}, "counter", map[string]any{})
	handle, err := c.UpdateWithStartWorkflow(ctx, client.UpdateWithStartWorkflowOptions{
		StartWorkflowOperation: start,
		UpdateOptions:          client.UpdateWorkflowOptions{UpdateName: "add", Args: []any{7}, WaitForStage: client.WorkflowUpdateStageCompleted},
	})
	if err != nil {
		t.Fatal(err)
	}
	var total int
	if err := handle.Get(ctx, &total); err != nil || total != 7 {
		t.Fatalf("update result = %d, %v", total, err)
	}
	run, err := start.Get(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]int
	if err := run.Get(ctx, &out); err != nil || out["total"] != 7 {
		t.Fatalf("workflow result = %v, %v", out, err)
	}
}

// 首个 Workflow Task 用 UpdatesFirst 记录 Update 先运行。Reset 到任一 Workflow Task，新 Run 都得到同样的结果：重置点之前没有
// 这条记录时重新决定，有记录时照它重放。
func TestResetRunWhoseUpdateRanFirst(t *testing.T) {
	t.Parallel()
	ctx, c := startE2E(t)
	startE2EWorker(t, ctx, c, worker.Options{Workflows: []registration.Definition{e2eDefinition(t, "counter", "Counter", firstTaskUpdateSrc)}, Identity: "w", BuildID: "v1"})
	start := c.NewWithStartWorkflowOperation(client.StartWorkflowOptions{ID: "counter", WorkflowIDConflictPolicy: client.WorkflowIDConflictPolicyUseExisting}, "counter", map[string]any{})
	if _, err := c.UpdateWithStartWorkflow(ctx, client.UpdateWithStartWorkflowOptions{
		StartWorkflowOperation: start,
		UpdateOptions:          client.UpdateWorkflowOptions{UpdateName: "add", Args: []any{7}, WaitForStage: client.WorkflowUpdateStageCompleted},
	}); err != nil {
		t.Fatal(err)
	}
	run, err := start.Get(ctx)
	if err != nil {
		t.Fatal(err)
	}
	completedTasks := func(runID string) (tasks []int64) {
		marked := false
		for events := c.GetWorkflowHistory(ctx, "counter", runID); events.HasNext(); {
			event, err := events.Next()
			if err != nil {
				t.Fatal(err)
			}
			if event.WorkflowTaskCompleted != nil {
				tasks = append(tasks, event.ID)
			}
			marked = marked || event.MarkerRecorded != nil && event.MarkerRecorded.MarkerName == "UpdatesFirst"
		}
		if !marked {
			t.Fatalf("run %s has no UpdatesFirst marker", runID)
		}
		return tasks
	}
	check := func(run client.WorkflowRun) {
		var out map[string]int
		if err := run.Get(ctx, &out); err != nil || out["total"] != 7 {
			t.Fatalf("run %s: result = %v, %v", run.GetRunID(), out, err)
		}
	}
	check(run)
	tasks := completedTasks(run.GetRunID())
	if len(tasks) < 2 {
		t.Fatalf("completed workflow tasks = %v, want one before and one after the marker", tasks)
	}
	for _, task := range tasks {
		runID, err := c.ResetWorkflowExecution(ctx, client.ResetWorkflowExecutionOptions{WorkflowID: "counter", RunID: run.GetRunID(), EventID: task, Reason: "test"})
		if err != nil {
			t.Fatal(err)
		}
		check(c.GetWorkflow(ctx, "counter", runID))
		completedTasks(runID)
	}
}

const longUpdateIDSrc = `package orders

import (
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
	"example.com/orders"
)

func Parent(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	if input["role"] == "target" {
		touched := false
		_ = workflow.SetUpdateHandler(ctx, "touch", func(ctx workflow.Context) error {
			touched = true
			return nil
		})
		if input["wait"] == true {
			_ = workflow.Await(ctx, func() bool { return touched })
		}
		return map[string]any{}, nil
	}
	_ = workflow.SetUpdateHandler(ctx, "u", func(ctx workflow.Context) (string, error) {
		var out map[string]any
		if err := workflow.ExecuteActivity(ctx, orders.Charge, map[string]any{"order_id": "1"}, workflow.ActivityOptions{StartToCloseTimeout: time.Minute}).Get(ctx, &out); err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, time.Millisecond); err != nil {
			return "", err
		}
		var n int
		if err := workflow.SideEffect(ctx, func(ctx workflow.Context) any { return 1 }).Get(ctx, &n); err != nil {
			return "", err
		}
		if err := workflow.ExecuteChildWorkflow(ctx, "parent", map[string]any{"role": "target"}).Get(ctx, &out); err != nil {
			return "", err
		}
		if err := workflow.UpdateWithStartWorkflow(ctx, workflow.UpdateWithStartWorkflowOptions{
			WorkflowID: "target", WorkflowType: "parent", Input: map[string]any{"role": "target", "wait": true},
			WorkflowIDConflictPolicy: workflow.WorkflowIDConflictPolicyUseExisting,
		}, "touch").Get(ctx, nil); err != nil {
			return "", err
		}
		return "done", nil
	})
	var signal map[string]any
	_ = workflow.WaitSignal(ctx, "finish").Get(ctx, &signal)
	return map[string]any{}, nil
}
`

// Server 接受的最长 UpdateID：handler 里的 Activity、Timer、SideEffect、子 Workflow 与外部 Update 都被 Server 接受。
func TestHandlerOfLongUpdateIDCanScheduleEverything(t *testing.T) {
	t.Parallel()
	ctx, c := startE2E(t)
	registry := activity.NewRegistry()
	if err := activity.RegisterActivityOnQueue(registry, "orders", "orders.Charge", charge); err != nil {
		t.Fatal(err)
	}
	startE2EWorker(t, ctx, c, worker.Options{Workflows: []registration.Definition{e2eDefinition(t, "parent", "Parent", longUpdateIDSrc)}, Activities: registry, Identity: "w", BuildID: "v1"})
	if _, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "parent"}, "parent", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	// 超限的 ID 让 Workflow Task 一直失败，Update 到不了终态：限时等待。
	waitCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	handle, err := c.UpdateWorkflow(waitCtx, client.UpdateWorkflowOptions{
		WorkflowID: "parent", UpdateID: strings.Repeat("k", 191), UpdateName: "u", WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	var out string
	if err == nil {
		err = handle.Get(waitCtx, &out)
	}
	if err != nil || out != "done" {
		t.Fatalf("update result = %q, %v", out, err)
	}
}
