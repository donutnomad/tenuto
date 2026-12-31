package sharedentity_test

import (
	"context"
	"net"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/docs/examples/shared-entity/entity"
	"github.com/donutnomad/tenuto/docs/examples/shared-entity/releaser"
	"github.com/donutnomad/tenuto/docs/examples/shared-entity/waiter"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/worker"
	"github.com/donutnomad/tenuto/server/app/assembly"
	"github.com/donutnomad/tenuto/server/http/runtimehttp"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// 两个 waiter 经 UpdateWithStartWorkflow 等同一个实体：第一个启动实体，第二个复用运行中的实体；releaser 经
// SignalExternalWorkflow 让实体给出结果，两个 waiter 都拿到它，实体在两个 Update 都返回之后结束。内存后端，真实 Worker
// 与解释器。
func TestWaitersReceiveEntityResult(t *testing.T) {
	t.Parallel()
	c := startServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const entityID = "slot-1"
	waiters := make([]client.WorkflowRun, 0, 2)
	for _, name := range []string{"alice", "bob"} {
		run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "waiter-" + name}, waiter.WaiterWorkflow.Type(), waiter.Input{EntityID: entityID, Name: name})
		if err != nil {
			t.Fatal(err)
		}
		waiters = append(waiters, run)
	}
	// 两个 Update 都被实体接受之后再释放：之后才到的 waiter 会启动一个新的实体。
	waitAccepted(ctx, t, c, entityID, 2)

	release, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "release-" + entityID}, releaser.ReleaserWorkflow.Type(), releaser.Input{EntityID: entityID, Result: "granted"})
	if err != nil {
		t.Fatal(err)
	}
	var released releaser.Output
	if err := release.Get(ctx, &released); err != nil || !released.Delivered {
		t.Fatalf("releaser = %+v, %v", released, err)
	}
	for i, run := range waiters {
		var out waiter.Output
		if err := run.Get(ctx, &out); err != nil {
			t.Fatalf("waiter %d: %v", i, err)
		}
		if out.Result != "granted" {
			t.Fatalf("waiter %d = %+v", i, out)
		}
	}
	var final entity.Output
	if err := c.GetWorkflow(ctx, entityID, "").Get(ctx, &final); err != nil {
		t.Fatal(err)
	}
	if final != (entity.Output{Result: "granted", Served: 2}) {
		t.Fatalf("entity = %+v", final)
	}
}

// 实体在 Handler 完成之前被终止：waiter 得到 AcceptedUpdateCompletedWorkflow，再调用一次 UpdateWithStartWorkflow，
// 在新启动的实体 Run 上等到结果。
func TestWaiterRetriesAfterEntityClosed(t *testing.T) {
	t.Parallel()
	c := startServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const entityID = "slot-2"
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "waiter-carol"}, waiter.WaiterWorkflow.Type(), waiter.Input{EntityID: entityID, Name: "carol"})
	if err != nil {
		t.Fatal(err)
	}
	waitAccepted(ctx, t, c, entityID, 1)
	first := currentRunID(ctx, t, c, entityID)
	if err := c.TerminateWorkflow(ctx, entityID, first, "test"); err != nil {
		t.Fatal(err)
	}
	// waiter 重试启动新的实体 Run，并在它上面等结果。
	for ctx.Err() == nil {
		if currentRunID(ctx, t, c, entityID) != first {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	waitAccepted(ctx, t, c, entityID, 1)

	release, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "release-" + entityID}, releaser.ReleaserWorkflow.Type(), releaser.Input{EntityID: entityID, Result: "granted"})
	if err != nil {
		t.Fatal(err)
	}
	if err := release.Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	var out waiter.Output
	if err := run.Get(ctx, &out); err != nil || out.Result != "granted" {
		t.Fatalf("waiter = %+v, %v", out, err)
	}
}

// 实体不存在时 SignalExternalWorkflow 的 Get 返回错误，releaser 失败。
func TestReleaserFailsWithoutEntity(t *testing.T) {
	t.Parallel()
	c := startServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "release-nobody"}, releaser.ReleaserWorkflow.Type(), releaser.Input{EntityID: "slot-missing", Result: "x"})
	if err != nil {
		t.Fatal(err)
	}
	var out releaser.Output
	if err := run.Get(ctx, &out); err == nil {
		t.Fatalf("releaser succeeded without an entity: %+v", out)
	}
}

func currentRunID(ctx context.Context, t *testing.T, c client.Client, workflowID string) string {
	t.Helper()
	description, err := c.DescribeWorkflowExecution(ctx, workflowID, "")
	if err != nil {
		t.Fatal(err)
	}
	return description.RunID
}

// waitAccepted 等实体的 History 里有 want 条 WorkflowUpdateAccepted。
func waitAccepted(ctx context.Context, t *testing.T, c client.Client, workflowID string, want int) {
	t.Helper()
	for ctx.Err() == nil {
		accepted := 0
		events := c.GetWorkflowHistory(ctx, workflowID, "")
		for events.HasNext() {
			event, err := events.Next()
			if err != nil {
				break
			}
			if event.WorkflowUpdateAccepted != nil {
				accepted++
			}
		}
		if accepted >= want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("entity %s never accepted %d updates", workflowID, want)
}

func startServer(t *testing.T) client.Client {
	t.Helper()
	server := assembly.NewServer(assembly.Options{Stores: assembly.Stores{Executions: memory.NewExecutionManager()}, WorkflowQueue: memory.NewTaskQueue(16), ActivityRouter: memory.NewActivityQueueRouter(16)})
	serverCtx, stopServer := context.WithCancel(context.Background())
	httpServer := httptest.NewUnstartedServer(runtimehttp.NewRuntimeHTTPHandler(server))
	httpServer.Config.BaseContext = func(net.Listener) context.Context { return serverCtx }
	httpServer.Start()
	t.Cleanup(func() {
		stopServer()
		httpServer.Close()
		server.Stop()
	})
	c, err := client.Dial(client.Options{HostPort: httpServer.URL, Namespace: "shared-entity-example"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	w, err := worker.New(c, worker.Options{
		Workflows: []registration.Definition{
			entity.WorkflowDefinition(), waiter.WorkflowDefinition(), releaser.WorkflowDefinition(),
		},
		Identity: "shared-entity-worker",
		BuildID:  "shared-entity-v1",
	})
	if err != nil {
		t.Fatal(err)
	}
	w.Start(ctx)
	t.Cleanup(w.Stop)
	if err := w.WaitReady(ctx); err != nil {
		t.Fatalf("worker ready: %v", err)
	}
	return c
}
