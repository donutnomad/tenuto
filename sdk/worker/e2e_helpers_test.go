package worker_test

import (
	"context"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/worker"
)

// startE2E 启动进程内 Server 与连到它的 Client；返回的 ctx 限定整个用例的时长。
func startE2E(t *testing.T) (context.Context, client.Client) {
	t.Helper()
	hostPort, stop := startExampleServer()
	t.Cleanup(stop)
	c, err := client.Dial(client.Options{HostPort: hostPort})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx, c
}

// startE2EWorker 启动 Worker，测试结束时停止。
func startE2EWorker(t *testing.T, ctx context.Context, c client.Client, options worker.Options) *worker.Worker {
	t.Helper()
	w, err := worker.New(c, options)
	if err != nil {
		t.Fatal(err)
	}
	w.Start(ctx)
	t.Cleanup(w.Stop)
	if err := w.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	return w
}

// e2eDefinition 从源码生成 Workflow 定义；源码里的 orders.X 是 orders 队列上的 Activity。
func e2eDefinition(t *testing.T, workflowType, funcName, src string) registration.Definition {
	t.Helper()
	generated, err := sdkgen.GenerateFromSource([]byte(src), sdkgen.Options{WorkflowType: workflowType, FuncName: funcName, Filename: "o.go"})
	if err != nil {
		t.Fatal(err)
	}
	for symbol, ref := range generated.Workflow.Activities {
		ref.Type, ref.TaskQueue = symbol, "orders"
		generated.Workflow.Activities[symbol] = ref
	}
	return definitionFor(t, generated.Workflow)
}
