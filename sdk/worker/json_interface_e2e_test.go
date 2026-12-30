package worker_test

import (
	"context"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/worker"
	"github.com/donutnomad/tenuto/sdk/worker/testdata/ifaceflow/shapes"
)

// 只以局部变量出现、不在任何结构体字段里的接口类型也要能接收结果。
func TestStandaloneInterfaceValuesE2E(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	plan, err := sdkgen.Scan("testdata/ifaceflow/flows")
	if err != nil {
		t.Fatal(err)
	}
	result, err := sdkgen.Generate(plan)
	if err != nil {
		t.Fatal(err)
	}
	var definitions []registration.Definition
	for _, config := range result.Workflows {
		definitions = append(definitions, definitionFor(t, config))
	}
	hostPort, shutdown := startExampleServer()
	t.Cleanup(shutdown)
	c, err := client.Dial(client.Options{HostPort: hostPort})
	if err != nil {
		t.Fatal(err)
	}
	registry := activity.NewRegistry()
	if err := activity.RegisterActivityOnQueue(registry, "json", "shape.get", shapes.Get); err != nil {
		t.Fatal(err)
	}
	startE2EWorker(t, ctx, c, worker.Options{BuildID: "shapes", Workflows: definitions, Activities: registry})
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "shapes"}, "shape.flow", map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.SignalWorkflow(ctx, run.GetID(), "", "shape", map[string]any{"sides": 5}); err != nil {
		t.Fatal(err)
	}
	if err := c.SignalWorkflow(ctx, run.GetID(), "", "none", nil); err != nil {
		t.Fatal(err)
	}
	waiting, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	var out map[string]any
	if err := run.Get(waiting, &out); err != nil {
		t.Fatal(err)
	}
	want := `{"activity":{"sides":4},"byName":{"child":{"sides":3}},"child":{"sides":3},"childNull":null,` +
		`"empty":0,"list":[{"sides":4},null],"param":[{"sides":5}],"signal":{"sides":5},"signalNull":null,"unset":true}`
	if got := exactJSON(t, out); got != want {
		t.Errorf("output = %s\nwant %s", got, want)
	}
}
