package worker_test

import (
	"context"
	"errors"
	"testing"

	"github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/sdk/apperror"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/worker"
)

const approvalFlowSrc = `package orders

import (
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
	"example.com/orders"
)

func Approve(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second, RetryPolicy: workflow.RetryPolicy{MaxAttempts: 1}})
	submitted := false
	var submitErr error
	if err := workflow.SetUpdateHandler(ctx, "submitted", func(ctx workflow.Context) (string, error) {
		if err := workflow.Await(ctx, func() bool { return submitted }); err != nil {
			return "", err
		}
		return "waiting for a decision", submitErr
	}); err != nil {
		return nil, err
	}
	submitErr = workflow.ExecuteActivity(ctx, orders.Submit, input).Get(ctx, nil)
	submitted = true
	if err := workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) }); err != nil {
		return nil, err
	}
	if submitErr != nil {
		return nil, submitErr
	}
	if err := workflow.WaitSignal(ctx, "decided").Get(ctx, nil); err != nil {
		return nil, err
	}
	if err := workflow.ExecuteActivity(ctx, orders.Conclude, input, workflow.ActivityOptions{StartToCloseTimeout: time.Minute}).Get(ctx, nil); err != nil {
		return nil, err
	}
	return map[string]any{"approved": true}, nil
}
`

// 审批的写法：Update 等提交的结果，主流程等 Update 返回之后才往下走或失败，Activity 选项只在开头设置一次。提交失败时
// Update 的调用端拿到提交的错误，而不是 AcceptedUpdateCompletedWorkflow。
func TestApprovalFlowWithContextOptionsAndHandlers(t *testing.T) {
	t.Parallel()
	ctx, c := startE2E(t)
	registry := activity.NewRegistry()
	for name, fn := range map[string]func(context.Context, map[string]any) (map[string]any, error){
		"orders.Submit": func(_ context.Context, in map[string]any) (map[string]any, error) {
			if in["fail"] == true {
				return nil, apperror.New("limit exceeded", "Refused")
			}
			return nil, nil
		},
		"orders.Conclude": func(context.Context, map[string]any) (map[string]any, error) { return nil, nil },
	} {
		if err := registry.Register(name, fn); err != nil {
			t.Fatal(err)
		}
	}
	startE2EWorker(t, ctx, c, worker.Options{Workflows: []registration.Definition{e2eDefinition(t, "approve", "Approve", approvalFlowSrc)}, Activities: registry, ActivityTaskQueues: []string{"orders"}, Identity: "w", BuildID: "v1"})

	submit := func(id string, input map[string]any) (client.WorkflowRun, string, error) {
		start := c.NewWithStartWorkflowOperation(client.StartWorkflowOptions{ID: id, WorkflowIDConflictPolicy: client.WorkflowIDConflictPolicyUseExisting}, "approve", input)
		handle, err := c.UpdateWithStartWorkflow(ctx, client.UpdateWithStartWorkflowOptions{
			StartWorkflowOperation: start,
			UpdateOptions:          client.UpdateWorkflowOptions{UpdateName: "submitted", WaitForStage: client.WorkflowUpdateStageCompleted},
		})
		if err != nil {
			t.Fatal(err)
		}
		run, err := start.Get(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var result string
		err = handle.Get(ctx, &result)
		return run, result, err
	}

	run, result, err := submit("approve-ok", map[string]any{})
	if err != nil || result != "waiting for a decision" {
		t.Fatalf("submit = %q, %v", result, err)
	}
	if err := c.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "decided", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	var out map[string]bool
	if err := run.Get(ctx, &out); err != nil || !out["approved"] {
		t.Fatalf("result = %v, %v", out, err)
	}
	timeouts := map[string]int64{}
	for events := c.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID()); events.HasNext(); {
		event, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		if scheduled := event.ActivityScheduled; scheduled != nil {
			timeouts[scheduled.ActivityType] = scheduled.StartToCloseTimeoutMs
		}
	}
	if timeouts["orders.Submit"] != 30_000 || timeouts["orders.Conclude"] != 60_000 {
		t.Fatalf("start-to-close timeouts = %v", timeouts)
	}

	run, _, err = submit("approve-fail", map[string]any{"fail": true})
	var appErr *apperror.Error
	if !errors.As(err, &appErr) || appErr.Type() != "Refused" {
		t.Fatalf("update error = %v, want Refused", err)
	}
	if err := run.Get(ctx, nil); err == nil {
		t.Fatal("workflow succeeded after a failed submit")
	}
}
