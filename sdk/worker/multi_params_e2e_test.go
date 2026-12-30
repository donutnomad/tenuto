package worker_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen/testdata/multiparams/flows"
	"github.com/donutnomad/tenuto/compiler/sdkgen/testdata/multiparams/svc"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/worker"
)

// TestMultiParamActivitiesE2E：多个参数、没有参数、一个标量与只返回 error 的 Activity（函数、方法、remote 契约）在内存 Server
// 与真实 Worker 上执行；换一个 Worker 从 History 重放后继续，Activity 的错误到达 Workflow。
func TestMultiParamActivitiesE2E(t *testing.T) {
	t.Parallel()
	ctx, c := startE2E(t)
	useCase := &svc.UseCase{}
	registry := activity.NewRegistry()
	for _, err := range []error{
		flows.RegisterActivities(registry),
		svc.RegisterActivities(registry),
		svc.RegisterUseCaseActivities(registry, useCase),
		// remote 契约的实现用生成的 Args 结构体登记。
		activity.RegisterActivityOnQueue(registry, "multi", "multi.notify", func(_ context.Context, in svc.NotifyArgs) (struct{}, error) {
			useCase.Record("notify %s %v", in.Kind, in.Tags)
			return struct{}{}, nil
		}),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	startWorker := func() *worker.Worker {
		return startE2EWorker(t, ctx, c, worker.Options{Workflows: []registration.Definition{flows.WorkflowDefinition()}, Activities: registry, BuildID: "multi"})
	}
	first := startWorker()
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "multi"}, flows.FlowWorkflow.Type(), map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	// 等 Workflow 停在 Signal 上再换 Worker：新 Worker 从 History 重放前面的全部调用。
	for joined := false; !joined; time.Sleep(20 * time.Millisecond) {
		completed := 0
		events := c.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID())
		for events.HasNext() {
			event, err := events.Next()
			if err != nil {
				t.Fatal(err)
			}
			if event.EventType() == historypkg.EventActivityCompleted {
				completed++
			}
			if event.EventType() == historypkg.EventWorkflowTaskCompleted {
				joined = completed == 13
			}
		}
		if ctx.Err() != nil {
			t.Fatalf("workflow did not reach the signal: %d activities, %v", completed, useCase.Calls())
		}
	}
	first.Stop()
	startWorker()
	if err := c.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "go", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	var out flows.Output
	if err := run.Get(ctx, &out); err != nil {
		t.Fatal(err)
	}
	want := []string{"biz/9/why", "load id-1", "bound/7/later", "k e 3 [o] true", "l+r"}
	if !slices.Equal(out.Notes, want) || !strings.Contains(out.Failed, "not approved: b") {
		t.Fatalf("output = %+v", out)
	}
	wantCalls := []string{"complete a true", "save s", "notify mail []", "save f", "notify sms [x y]", "complete b false"}
	if got := useCase.Calls(); !slices.Equal(got, wantCalls) {
		t.Fatalf("calls = %q", got)
	}
}
