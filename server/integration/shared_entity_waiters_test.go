package integration

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/internal/worker"
	"github.com/donutnomad/tenuto/protocol"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/server/app/assembly"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// 共享实体：update handler 在 Await 上等待放行，每个调用方 Workflow 经 UpdateWithStartWorkflow 发一次 Update。
const sharedEntityWaitersEntitySrc = `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

type Res struct {
	R string ` + "`json:\"r\"`" + `
}

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	done := false
	pending := 0
	served := 0
	if err := workflow.SetUpdateHandler(ctx, "wait", func(ctx workflow.Context) (Res, error) {
		pending++
		err := workflow.Await(ctx, func() bool { return done })
		pending--
		if err != nil {
			return Res{}, err
		}
		served++
		return Res{R: "granted"}, nil
	}); err != nil {
		return nil, err
	}
	var m map[string]any
	if err := workflow.WaitSignal(ctx, "finish").Get(ctx, &m); err != nil {
		return nil, err
	}
	done = true
	if err := workflow.Await(ctx, func() bool { return pending == 0 }); err != nil {
		return nil, err
	}
	return map[string]any{"served": served}, nil
}
`

const sharedEntityWaitersCallerSrc = `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	var got map[string]any
	if err := workflow.UpdateWithStartWorkflow(ctx, workflow.UpdateWithStartWorkflowOptions{WorkflowID: "waiters-entity", WorkflowType: "waiters-entity", Input: map[string]any{}}, "wait").Get(ctx, &got); err != nil {
		return nil, err
	}
	return map[string]any{"r": got["r"]}, nil
}
`

// 200 个调用方 Workflow 经 UpdateWithStartWorkflow 等在同一个实体上：实体的 Workflow Task 不因同时挂起的
// update handler 数失败，放行后每个调用方都拿到结果，实体按服务数完成。MySQL（TENUTO_TEST_MYSQL=1）与内存后端都跑。
func TestSharedEntityManyAwaitingUpdateWaiters(t *testing.T) {
	t.Parallel()
	const waiters = 200
	ctx := context.Background()
	stores := newReopenableWorkflowStores(t)()
	server := assembly.NewServer(assembly.Options{Stores: stores,
		WorkflowQueue: memory.NewTaskQueue(1024), ActivityRouter: memory.NewActivityQueueRouter(64)})
	w := assembly.NewWorker(server, activity.NewRegistry(), worker.WorkerOptions{WorkflowConcurrency: 8, ActivityConcurrency: 1})
	w.Start(ctx)
	scanCtx, stopScan := context.WithCancel(ctx)
	scanDone := make(chan struct{})
	go func() {
		defer close(scanDone)
		for scanCtx.Err() == nil {
			_, _ = server.ScanDue(scanCtx)
			time.Sleep(100 * time.Millisecond)
		}
	}()
	t.Cleanup(func() {
		stopScan()
		<-scanDone
		w.Stop()
		server.Stop()
	})
	for id, src := range map[string]string{"waiters-entity": sharedEntityWaitersEntitySrc, "waiters-caller": sharedEntityWaitersCallerSrc} {
		generated, err := sdkgen.GenerateFromSource([]byte(src), sdkgen.Options{WorkflowType: id, FuncName: "W", Filename: "w.go"})
		if err != nil {
			t.Fatalf("generate %s: %v", id, err)
		}
		if _, err := server.Definitions().RegisterWorkflowInNamespace(protocol.DefaultNamespace, generated.Workflow); err != nil {
			t.Fatal(err)
		}
	}

	callers := make([]string, waiters)
	var starters sync.WaitGroup
	for i := range waiters {
		starters.Go(func() {
			runID, err := startedRunID(server.StartWorkflow(ctx, "", "waiters-caller", fmt.Sprintf("waiters-caller-%d", i), "", nil))
			if err != nil {
				t.Error(err)
			}
			callers[i] = runID
		})
	}
	starters.Wait()
	if t.Failed() {
		t.FailNow()
	}

	var entityRunID string
	deadline := time.Now().Add(60 * time.Second)
	for {
		entityRunID, _ = stores.Executions.GetCurrentRunID(protocol.DefaultNamespace, "waiters-entity")
		if entityRunID != "" {
			events, err := server.GetEvents(entityRunID)
			if err != nil {
				t.Fatal(err)
			}
			for _, event := range events {
				if event.WorkflowTaskFailed != nil {
					t.Fatalf("entity Workflow Task failed: %s", event.WorkflowTaskFailed.Reason)
				}
			}
			if countEvents(events, historypkg.EventWorkflowUpdateAccepted) == waiters {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("entity did not accept %d updates", waiters)
		}
		time.Sleep(20 * time.Millisecond)
	}

	if _, err := server.SignalWorkflow(ctx, "", "waiters-entity", "", "finish", "", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	waitForServerRunStatusWithHistory(t, server, entityRunID, historypkg.StatusCompleted, 60*time.Second)
	for i, runID := range callers {
		waitForServerRunStatusWithHistory(t, server, runID, historypkg.StatusCompleted, 60*time.Second)
		events, err := server.GetEvents(runID)
		if err != nil {
			t.Fatal(err)
		}
		if out := events[len(events)-1].WorkflowCompleted; out == nil || out.Output["r"] != "granted" {
			t.Fatalf("caller %d: last event %+v", i, events[len(events)-1])
		}
	}
	events, err := server.GetEvents(entityRunID)
	if err != nil {
		t.Fatal(err)
	}
	if out := events[len(events)-1].WorkflowCompleted; out == nil || fmt.Sprint(out.Output["served"]) != fmt.Sprint(waiters) {
		t.Fatalf("entity last event %+v", events[len(events)-1])
	}
}
