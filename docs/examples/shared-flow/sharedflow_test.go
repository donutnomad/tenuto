package sharedflow_test

import (
	"context"
	"net"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/docs/examples/shared-flow/addressbooks"
	"github.com/donutnomad/tenuto/docs/examples/shared-flow/approvalflow"
	"github.com/donutnomad/tenuto/docs/examples/shared-flow/riskscreens"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/worker"
	"github.com/donutnomad/tenuto/server/app/assembly"
	"github.com/donutnomad/tenuto/server/http/runtimehttp"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

func TestSharedFlow(t *testing.T) {
	t.Parallel()
	order := approvalflow.Order{ID: "o1"}
	cases := []struct {
		name, workflowType string
		input              any
		approve            bool
		want               approvalflow.Output
		wantSteps          []string
	}{
		{
			name: "approve", workflowType: "shared-flow.create-risk-screen",
			input: riskscreens.CreateInput{Order: order, Name: "sanctions"}, approve: true,
			want:      approvalflow.Output{Status: approvalflow.StatusApproved, Ticket: "create-o1"},
			wantSteps: []string{"shared-flow.risk-screen.prepare-create", "shared-flow.risk-screen.approve-create"},
		},
		{
			name: "reject", workflowType: "shared-flow.update-risk-screen",
			input:     riskscreens.UpdateInput{Order: order, ScreenID: "s1"},
			want:      approvalflow.Output{Status: approvalflow.StatusRejected, Ticket: "update-o1"},
			wantSteps: []string{"shared-flow.risk-screen.prepare-update", "shared-flow.risk-screen.reject-update"},
		},
		{
			// 名称为空：approve 报告业务失败，流程再调用 reject。
			name: "approve_fails_then_reject", workflowType: "shared-flow.create-risk-screen",
			input: riskscreens.CreateInput{Order: order}, approve: true,
			want: approvalflow.Output{Status: approvalflow.StatusFailed, Ticket: "create-o1", Reason: "name is required"},
			wantSteps: []string{"shared-flow.risk-screen.prepare-create", "shared-flow.risk-screen.approve-create",
				"shared-flow.risk-screen.reject-create"},
		},
		{
			name: "address_book", workflowType: "shared-flow.add-address",
			input: addressbooks.AddInput{Order: order, Address: "addr"}, approve: true,
			want:      approvalflow.Output{Status: approvalflow.StatusApproved, Ticket: "add-o1"},
			wantSteps: []string{"shared-flow.address-book.prepare-add", "shared-flow.address-book.approve-add"},
		},
	}

	ctx, c := startServer(t)
	startWorker(t, ctx, c, "worker-1")
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			run := submit(t, ctx, c, tc.name, tc.workflowType, tc.input, tc.want.Ticket)
			decide(t, ctx, c, run, tc.approve, tc.want, tc.wantSteps)
		})
	}
	if address, _ := savedAddresses.Load("o1"); address != "addr" {
		t.Fatalf("store has %v for order o1, want addr", address)
	}
}

// savedAddresses 是注入 addressbooks.Service 的存储：订单号 → 地址。
var savedAddresses = &addressStore{}

type addressStore struct{ sync.Map }

func (s *addressStore) Save(_ context.Context, orderID, address string) error {
	s.Store(orderID, address)
	return nil
}

// 第一个 Worker 在 Run 等待审批时停止，第二个 Worker 按 History 从头重放后继续。
func TestSharedFlowReplayOnAnotherWorker(t *testing.T) {
	t.Parallel()
	ctx, c := startServer(t)
	first := startWorker(t, ctx, c, "worker-1")
	input := riskscreens.CreateInput{Order: approvalflow.Order{ID: "o2"}, Name: "sanctions"}
	run := submit(t, ctx, c, "replay", "shared-flow.create-risk-screen", input, "create-o2")
	first.Stop()

	startWorker(t, ctx, c, "worker-2")
	history := decide(t, ctx, c, run, true,
		approvalflow.Output{Status: approvalflow.StatusApproved, Ticket: "create-o2"},
		[]string{"shared-flow.risk-screen.prepare-create", "shared-flow.risk-screen.approve-create"})
	workers := map[string]bool{}
	for _, event := range history {
		if event.WorkflowTaskCompleted != nil {
			workers[event.WorkflowTaskCompleted.WorkerIdentity] = true
		}
	}
	if len(workers) != 2 {
		t.Fatalf("workflow tasks completed by %v, want both workers", workers)
	}
}

func startServer(t *testing.T) (context.Context, client.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	server := assembly.NewServer(assembly.Options{Stores: assembly.Stores{Executions: memory.NewExecutionManager()}, WorkflowQueue: memory.NewTaskQueue(16), ActivityRouter: memory.NewActivityQueueRouter(16)})
	serverCtx, stopServer := context.WithCancel(context.Background())
	httpServer := httptest.NewUnstartedServer(runtimehttp.NewRuntimeHTTPHandler(server))
	httpServer.Config.BaseContext = func(net.Listener) context.Context { return serverCtx }
	httpServer.Start()
	c, err := client.Dial(client.Options{HostPort: httpServer.URL})
	if err != nil {
		t.Fatal(err)
	}
	// Cleanup 后进先出：先停 Worker（startWorker 注册的），再关 Client 与 Server。
	t.Cleanup(func() {
		cancel()
		c.Close()
		stopServer()
		httpServer.Close()
		server.Stop()
	})
	return ctx, c
}

// startWorker 启动一个同时执行 Workflow 与 Activity 的 Worker，登记两个业务包的全部定义。
func startWorker(t *testing.T, ctx context.Context, c client.Client, identity string) *worker.Worker {
	t.Helper()
	registry := activity.NewRegistry()
	if err := riskscreens.RegisterActivities(registry); err != nil {
		t.Fatal(err)
	}
	// addressbooks 的 Activity 是结构体方法：登记时传入带依赖的实例。
	if err := addressbooks.RegisterServiceActivities(registry, &addressbooks.Service{Store: savedAddresses}); err != nil {
		t.Fatal(err)
	}
	w, err := worker.New(c, worker.Options{
		Workflows:  append(riskscreens.WorkflowDefinitions(), addressbooks.WorkflowDefinition()),
		Activities: registry,
		Identity:   identity,
		BuildID:    "shared-flow-v1",
	})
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

// submit 启动 Run 并等 Update submitted 完成：此时准备步骤已经执行，Run 在等审批决定。
func submit(t *testing.T, ctx context.Context, c client.Client, id, workflowType string, input any, ticket string) client.WorkflowRun {
	t.Helper()
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id}, workflowType, input)
	if err != nil {
		t.Fatal(err)
	}
	handle, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID: id, UpdateName: "submitted", WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		t.Fatal(err)
	}
	var prepared approvalflow.PrepareOutput
	if err := handle.Get(ctx, &prepared); err != nil {
		t.Fatal(err)
	}
	if prepared.Ticket != ticket {
		t.Fatalf("ticket = %q, want %q", prepared.Ticket, ticket)
	}
	return run
}

// decide 发出审批决定，核对结果与 Activity 调度顺序，返回 History。
func decide(t *testing.T, ctx context.Context, c client.Client, run client.WorkflowRun, approve bool, want approvalflow.Output, wantSteps []string) []historypkg.Event {
	t.Helper()
	if err := c.SignalWorkflow(ctx, run.GetID(), "", "decide", approvalflow.Decision{Approve: approve}); err != nil {
		t.Fatal(err)
	}
	var out approvalflow.Output
	if err := run.Get(ctx, &out); err != nil {
		t.Fatal(err)
	}
	if out != want {
		t.Fatalf("output = %+v, want %+v", out, want)
	}
	var history []historypkg.Event
	var steps []string
	events := c.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID())
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		history = append(history, *event)
		if event.ActivityScheduled != nil {
			steps = append(steps, event.ActivityScheduled.ActivityType)
		}
	}
	if !slices.Equal(steps, wantSteps) {
		t.Fatalf("activities = %v, want %v", steps, wantSteps)
	}
	return history
}
