package worker_test

import (
	"testing"

	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/worker"
)

const continuedQuerySrc = `package orders

import (
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

func Loop(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	state := "start"
	if err := workflow.SetQueryHandler(ctx, "state", func(ctx workflow.Context, in map[string]any) map[string]any { return map[string]any{"state": state} }); err != nil {
		return nil, err
	}
	if input["last"] == true {
		return map[string]any{}, nil
	}
	if err := workflow.Sleep(ctx, 10*time.Millisecond); err != nil {
		return nil, err
	}
	state = "before-continue"
	return nil, workflow.ContinueAsNew(ctx, "loop", map[string]any{"last": true})
}
`

// 查询已经 continue-as-new 的 Run：换一个 Worker 冷重放会执行到 ContinueAsNew，Query 照常返回那个 Run 的状态。
func TestQueryContinuedRunOnAnotherWorker(t *testing.T) {
	t.Parallel()
	ctx, c := startE2E(t)
	options := worker.Options{Workflows: []registration.Definition{e2eDefinition(t, "loop", "Loop", continuedQuerySrc)}, Identity: "w1", BuildID: "v1"}
	first := startE2EWorker(t, ctx, c, options)
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "loop"}, "loop", map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	firstRunID := run.GetRunID()
	if err := run.Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	first.Stop()
	options.Identity = "w2"
	startE2EWorker(t, ctx, c, options)
	value, err := c.QueryWorkflow(ctx, "loop", firstRunID, "state")
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]string
	if err := value.Get(&out); err != nil || out["state"] != "before-continue" {
		t.Fatalf("state = %v, %v", out, err)
	}
}
