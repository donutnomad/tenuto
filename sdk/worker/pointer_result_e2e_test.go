package worker_test

import (
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/worker"
)

const pointerResultSrc = `package orders

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

type Input struct {
	Mode string ` + "`json:\"mode\"`" + `
}

type Output struct {
	Result string ` + "`json:\"result\"`" + `
}

func Flow(ctx workflow.Context, in Input) (*Output, error) {
	switch in.Mode {
	case "error":
		return nil, workflow.NewApplicationError("boom", "Boom")
	case "nil":
		return nil, nil
	case "continue":
		return nil, workflow.ContinueAsNew(ctx, "pointer", Input{Mode: "local"})
	case "local":
		out := Output{Result: "local"}
		return &out, nil
	case "update":
		done := false
		if err := workflow.SetUpdateHandler(ctx, "get", func(ctx workflow.Context, value string) (*Output, error) {
			done = true
			return &Output{Result: value}, nil
		}); err != nil {
			return nil, err
		}
		if err := workflow.Await(ctx, func() bool { return done }); err != nil {
			return nil, err
		}
	}
	return &Output{Result: "ok"}, nil
}
`

// 结果类型是 *Output 的 Workflow 与 Update handler：值、nil 与错误经 Worker、Server 到达 Client。
func TestPointerResult(t *testing.T) {
	t.Parallel()
	type output struct {
		Result string `json:"result"`
	}
	for _, lang := range []string{"", program.WLangLanguageV2} {
		t.Run("lang="+lang, func(t *testing.T) {
			generated, err := sdkgen.GenerateFromSource([]byte(pointerResultSrc), sdkgen.Options{WorkflowType: "pointer", FuncName: "Flow", Filename: "o.go", Lang: lang})
			if err != nil {
				t.Fatal(err)
			}
			ctx, c := startE2E(t)
			startE2EWorker(t, ctx, c, worker.Options{Workflows: []registration.Definition{definitionFor(t, generated.Workflow)}, Identity: "w", BuildID: "v1"})
			start := func(mode string) client.WorkflowRun {
				run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: mode}, "pointer", map[string]any{"mode": mode})
				if err != nil {
					t.Fatal(err)
				}
				return run
			}
			for mode, want := range map[string]string{"value": "ok", "local": "local", "continue": "local"} {
				var out output
				if err := start(mode).Get(ctx, &out); err != nil || out.Result != want {
					t.Fatalf("%s: result = %+v, %v", mode, out, err)
				}
			}
			out := &output{}
			if err := start("nil").Get(ctx, &out); err != nil || out != nil {
				t.Fatalf("nil: result = %+v, %v", out, err)
			}
			if err := start("error").Get(ctx, &out); err == nil {
				t.Fatal("error: want failure")
			}
			run := start("update")
			handle, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: run.GetID(), UpdateName: "get", Args: []any{"updated"}, WaitForStage: client.WorkflowUpdateStageCompleted})
			if err != nil {
				t.Fatal(err)
			}
			var updated output
			if err := handle.Get(ctx, &updated); err != nil || updated.Result != "updated" {
				t.Fatalf("update result = %+v, %v", updated, err)
			}
		})
	}
}
