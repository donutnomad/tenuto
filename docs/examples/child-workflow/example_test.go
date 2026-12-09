package childworkflow_test

import (
	"context"
	"net"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/docs/examples/child-workflow/payout"
	"github.com/donutnomad/tenuto/docs/examples/child-workflow/riskscreen"
	"github.com/donutnomad/tenuto/docs/examples/child-workflow/transfer"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/worker"
	"github.com/donutnomad/tenuto/server/app/assembly"
	"github.com/donutnomad/tenuto/server/http/runtimehttp"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// 父 Workflow payout 用生成的 ExecuteRiskScreenChild、ExecuteTransferChild 调用两个子 Workflow，按子 Workflow
// 输出的字段与失败类型分支。内存后端，真实 Worker 与解释器。
func TestPayoutBranchesOnTypedChildOutput(t *testing.T) {
	c := startServer(t)
	cases := []struct {
		name string
		in   payout.PayoutInput
		want payout.PayoutOutput
		// wantChildren 是父 History 里 ChildWorkflowStarted 的 Workflow Type，按事件顺序。
		wantChildren []string
	}{
		{"paid", payout.PayoutInput{PayoutID: "p1", From: "alice", To: "bob", Amount: 100},
			payout.PayoutOutput{Result: "paid", TxID: "tx-p1"},
			[]string{"custodian.risk-screen", "custodian.risk-screen", "custodian.transfer"}},
		{"review", payout.PayoutInput{PayoutID: "p2", From: "alice", To: "bob", Amount: 6000},
			payout.PayoutOutput{Result: "review"},
			[]string{"custodian.risk-screen", "custodian.risk-screen", "custodian.transfer"}},
		{"declined", payout.PayoutInput{PayoutID: "p3", From: "alice", To: "bob", Amount: 20000},
			payout.PayoutOutput{Result: "declined"},
			[]string{"custodian.risk-screen", "custodian.risk-screen", "custodian.transfer"}},
		{"blocked", payout.PayoutInput{PayoutID: "p4", From: "alice", To: "blocked-carol", Amount: 100},
			payout.PayoutOutput{Result: "blocked"},
			[]string{"custodian.risk-screen", "custodian.risk-screen"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "payout-" + tc.in.PayoutID}, "payout", tc.in)
			if err != nil {
				t.Fatal(err)
			}
			var out payout.PayoutOutput
			if err := run.Get(ctx, &out); err != nil {
				t.Fatalf("payout: %v", err)
			}
			if out != tc.want {
				t.Fatalf("output = %+v, want %+v", out, tc.want)
			}
			var children []string
			var startedInTask []int64
			var task int64
			events := c.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID())
			for events.HasNext() {
				event, err := events.Next()
				if err != nil {
					t.Fatal(err)
				}
				if event.WorkflowTaskCompleted != nil {
					task++
				}
				if started := event.ChildWorkflowStarted; started != nil {
					children = append(children, started.Name)
					startedInTask = append(startedInTask, task)
				}
			}
			if len(children) != len(tc.wantChildren) {
				t.Fatalf("children = %v, want %v", children, tc.wantChildren)
			}
			for i := range children {
				if children[i] != tc.wantChildren[i] {
					t.Fatalf("children = %v, want %v", children, tc.wantChildren)
				}
			}
			// 两个筛查子 Workflow 由同一个 Workflow Task 启动。
			if startedInTask[0] != startedInTask[1] {
				t.Fatalf("两个筛查子 Workflow 应在同一个 Workflow Task 里启动: %v", startedInTask)
			}
		})
	}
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
	c, err := client.Dial(client.Options{HostPort: httpServer.URL, Namespace: "child-example"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	w, err := worker.New(c, worker.Options{
		Workflows: []registration.Definition{
			payout.WorkflowDefinition(), transfer.WorkflowDefinition(), riskscreen.WorkflowDefinition(),
		},
		Identity: "child-example-worker",
		BuildID:  "child-example-v1",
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
