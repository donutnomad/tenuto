package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/program/programtest"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
)

// SignalWorkflow 按 request ID 在一个 Run 上去重：同一个 request ID 的第二次调用（按 Workflow ID 或按 Run ID 寻址）不再
// 记 Signal，返回第一次的事件 ID；不同的 request ID 各记一条。
func TestSignalWorkflowRequestIDRecordsOnce(t *testing.T) {
	t.Parallel()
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

// 应答丢失后用同一个 requestID 重发，Run 已经结束时返回第一次记下的事件；没有记过的 requestID 返回 InvalidRequest。
// Signal 第一次到达时进缓冲区的，Run 结束时写入 History，重发返回它的事件 ID。runID 为空时寻址 current Run。
func TestSignalWorkflowRequestIDAfterRunClosed(t *testing.T) {
	t.Parallel()
	for _, buffered := range []bool{false, true} {
		ctx := context.Background()
		srv, mgr := newServerForTest(t)
		wf := &program.WorkflowConfig{Type: "signal-after-close", Program: programtest.Noop()}
		runID := startReconcileTestRun(t, srv, wf)
		var taskID int64
		if buffered {
			taskID = openWorkflowTaskForTest(t, mgr, runID)
			startWorkflowTaskForTest(t, mgr, runID, taskID)
		}
		signal := func(workflowID, run, requestID string) (int64, error) {
			return srv.SignalWorkflow(ctx, protocol.DefaultNamespace, workflowID, run, "approve", requestID, map[string]any{"n": 1})
		}
		first, err := signal(wf.Type, runID, "msg-1")
		if err != nil || (first == 0) != buffered {
			t.Fatalf("buffered=%v: first signal = %d, %v", buffered, first, err)
		}
		if err := srv.TerminateWorkflow(ctx, protocol.DefaultNamespace, wf.Type, runID, "done"); err != nil {
			t.Fatal(err)
		}
		var recorded int64
		for _, event := range runEvents(t, mgr, runID) {
			if event.WorkflowSignaled != nil {
				recorded = event.ID
			}
		}
		if recorded == 0 {
			t.Fatalf("buffered=%v: signal is not in history", buffered)
		}
		for _, target := range [][2]string{{wf.Type, runID}, {wf.Type, ""}, {"", runID}} {
			if again, err := signal(target[0], target[1], "msg-1"); err != nil || again != recorded {
				t.Fatalf("buffered=%v: resend %q = %d, %v; want event %d", buffered, target, again, err, recorded)
			}
			for _, requestID := range []string{"msg-2", ""} {
				if _, err := signal(target[0], target[1], requestID); !errors.Is(err, protocol.ErrInvalidRequest) {
					t.Fatalf("buffered=%v: new signal %q %q after close: %v", buffered, target, requestID, err)
				}
			}
		}

		// Workflow ID 换了新 Run：按 Workflow ID 的重发记在新 Run 上，按旧 Run ID 的重发仍返回旧事件。
		next := startReconcileTestRun(t, srv, wf)
		if again, err := signal(wf.Type, runID, "msg-1"); err != nil || again != recorded {
			t.Fatalf("resend to the old run = %d, %v; want event %d", again, err, recorded)
		}
		if _, err := signal(wf.Type, "", "msg-1"); err != nil {
			t.Fatal(err)
		}
		if got := countEngineEvents(runEvents(t, mgr, next), history.EventWorkflowSignaled); got != 1 {
			t.Fatalf("signals on the new run = %d, want 1", got)
		}
		if got := countEngineEvents(runEvents(t, mgr, runID), history.EventWorkflowSignaled); got != 1 {
			t.Fatalf("signals on the old run = %d, want 1", got)
		}
	}
}
