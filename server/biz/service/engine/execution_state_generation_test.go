package engine

import (
	"testing"

	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/domain/sticky"
)

// Activity reset 让执行代数加一：之前绑定的 sticky 会话不再 Bound，reducer 不碰会话本身。
func TestActivityResetInvalidatesExecutionGenerationAndStickySession(t *testing.T) {
	t.Parallel()
	state := execution.NewWorkflowExecutionState(&execution.Run{ID: "reset-run", Status: history.StatusRunning})
	session := sticky.NewSession("reset-run").Assign(state.ExecutionGeneration, 5, "worker-a", "build-a")
	if !session.Bound(state.WorkflowTaskView()) {
		t.Fatalf("session %+v is not bound before the reset", session)
	}
	event := history.NewActivityResetEvent(history.ActivityResetEvent{ScheduledEventID: 3, Attempt: 2})
	event.ID = 8
	size, err := history.CanonicalEventSize(event)
	if err != nil {
		t.Fatal(err)
	}
	execution.ApplyEventToExecutionState(state, event, size)
	if state.ExecutionGeneration != 2 {
		t.Fatalf("execution generation = %d, want 2", state.ExecutionGeneration)
	}
	if session.Bound(state.WorkflowTaskView()) {
		t.Fatalf("sticky session %+v survived the reset", session)
	}
}
