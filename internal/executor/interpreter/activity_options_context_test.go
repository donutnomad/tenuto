package interpreter

import (
	"fmt"
	"slices"
	"testing"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol/history"
)

func activityOptionsOf(commands []history.Command) []string {
	var out []string
	for _, c := range commands {
		if c.Type != history.CmdScheduleActivity {
			continue
		}
		attempts := 0
		if c.RetryPolicy != nil {
			attempts = c.RetryPolicy.MaxAttempts
		}
		out = append(out, fmt.Sprintf("%s queue=%s start=%s heartbeat=%s attempts=%d", c.ActivityType, c.TaskQueue, c.StartToCloseTimeout, c.HeartbeatTimeout, attempts))
	}
	return out
}

// ctx 携带的选项作用于在它及其派生 ctx 上发起的 Activity；逐字段按调用点、内层、外层的次序取值，原来的 ctx 不变。
func TestWithActivityOptionsLayersByField(t *testing.T) {
	t.Parallel()
	for _, lang := range []string{program.WLangLanguageV1, program.WLangLanguageV2} {
		t.Run(lang, func(t *testing.T) { testActivityOptionsLayers(t, lang) })
	}
}

func testActivityOptionsLayers(t *testing.T, lang string) {
	t.Parallel()
	s := newHistorySimOf(t, compileSimWorkflowAt(t, `
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	root := ctx
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute, TaskQueue: "outer", RetryPolicy: workflow.RetryPolicy{MaxAttempts: 3}})
	inner := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{HeartbeatTimeout: time.Second, TaskQueue: "inner"})
	cctx, _ := workflow.WithCancel(ctx)
	dctx, _ := workflow.NewDisconnectedContext(inner)
	workflow.ExecuteActivity(ctx, "outer", nil)
	workflow.ExecuteActivity(inner, "inner", nil)
	workflow.ExecuteActivity(inner, "call", nil, workflow.ActivityOptions{StartToCloseTimeout: time.Hour, RetryPolicy: workflow.RetryPolicy{MaxAttempts: 1}})
	workflow.ExecuteActivity(cctx, "cancelable", nil)
	workflow.ExecuteActivity(dctx, "disconnected", nil)
	workflow.ExecuteActivity(root, "root", nil, workflow.ActivityOptions{ScheduleToCloseTimeout: time.Minute})
	workflow.Go(ctx, func(ctx workflow.Context) {
		workflow.ExecuteActivity(ctx, "lane", nil)
	})
	_ = workflow.Sleep(ctx, time.Second)
	return map[string]any{}, nil
}`, lang))
	want := []string{
		"outer queue=outer start=1m0s heartbeat=0s attempts=3",
		"inner queue=inner start=1m0s heartbeat=1s attempts=3",
		"call queue=inner start=1h0m0s heartbeat=1s attempts=1",
		"cancelable queue=outer start=1m0s heartbeat=0s attempts=3",
		"disconnected queue=inner start=1m0s heartbeat=1s attempts=3",
		"root queue= start=0s heartbeat=0s attempts=0",
		"lane queue=outer start=1m0s heartbeat=0s attempts=3",
	}
	if got := activityOptionsOf(s.wft()); !slices.Equal(got, want) {
		t.Fatalf("activities =\n%v\nwant\n%v", got, want)
	}
}

// Update Handler 的 ctx 由运行时传入，不带主流程设置的选项；闭包捕获的主流程 ctx 带着它们。
func TestUpdateHandlerContextHasNoActivityOptions(t *testing.T) {
	t.Parallel()
	s := newHistorySim(t, `
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
	_ = workflow.SetUpdateHandler(ctx, "u", func(hctx workflow.Context) error {
		workflow.ExecuteActivity(hctx, "handler", nil)
		workflow.ExecuteActivity(ctx, "captured", nil)
		hctx = workflow.WithActivityOptions(hctx, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
		return workflow.ExecuteActivity(hctx, "own", nil).Get(hctx, nil)
	})
	_ = workflow.WaitSignal(ctx, "done").Get(ctx, nil)
	return map[string]any{}, nil
}`)
	s.update("u", "u1")
	want := []string{
		"handler queue= start=0s heartbeat=0s attempts=0",
		"captured queue= start=1m0s heartbeat=0s attempts=0",
		"own queue= start=1s heartbeat=0s attempts=0",
	}
	if got := activityOptionsOf(s.wft()); !slices.Equal(got, want) {
		t.Fatalf("activities =\n%v\nwant\n%v", got, want)
	}
}

// Workflow 函数的 ctx 形参可以重新赋值：函数体顶层的 `ctx, cancel :=` 在 Go 里就是给形参赋值，之后的 ctx 都是新的。
func TestWorkflowContextParameterIsAssignable(t *testing.T) {
	t.Parallel()
	s := newHistorySim(t, `
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	ctx, cancel := workflow.WithCancel(ctx)
	cancel()
	return map[string]any{"canceled": workflow.IsCanceledError(workflow.Sleep(ctx, time.Second))}, nil
}`)
	if got := workflowOutput(t, s.wft())["canceled"]; got != true {
		t.Fatalf("canceled = %#v, want true", got)
	}
}
