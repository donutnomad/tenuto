package engine

import (
	"context"
	"testing"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/program/programtest"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
)

// SignalWorkflow 按 request ID 在一个 Run 上去重：同一个 request ID 的第二次调用（按 Workflow ID 或按 Run ID 寻址）不再
// 记 Signal，返回第一次的事件 ID；不同的 request ID 各记一条。
func TestSignalWorkflowRequestIDRecordsOnce(t *testing.T) {
	ctx := context.Background()
	srv, mgr := newServerForTest(t)
	wf := &program.WorkflowConfig{Type: "signal-request-id", Program: programtest.Noop()}
	runID := startReconcileTestRun(t, srv, wf)

	first, err := srv.SignalWorkflow(ctx, protocol.DefaultNamespace, wf.Type, "", "approve", "msg-1", map[string]any{"n": 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range []string{"", runID} {
		again, err := srv.SignalWorkflow(ctx, protocol.DefaultNamespace, wf.Type, target, "approve", "msg-1", map[string]any{"n": 1})
		if err != nil || again != first {
			t.Fatalf("duplicate (run %q) = %d, %v; want event %d", target, again, err, first)
		}
	}
	if _, err := srv.SignalWorkflow(ctx, protocol.DefaultNamespace, wf.Type, "", "approve", "msg-2", map[string]any{"n": 2}); err != nil {
		t.Fatal(err)
	}
	events, err := mgr.GetEvents(runID)
	if err != nil {
		t.Fatal(err)
	}
	if got := countEngineEvents(events, history.EventWorkflowSignaled); got != 2 {
		t.Fatalf("signals = %d, want 2 (msg-1 once, msg-2 once)", got)
	}
}
