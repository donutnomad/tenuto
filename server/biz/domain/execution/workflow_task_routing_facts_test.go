package execution_test

import (
	"testing"
	"time"

	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// TestWorkflowTaskRoutingFactsFold 固定 sticky 会话判定所需的两个折叠事实：OpenScheduledAt 只在有待领取的 WFT 时非空，
// LastAbandonedEventID 由超时与 Worker 的失败推进，重做（新事实、恢复、reset）不推进。
func TestWorkflowTaskRoutingFactsFold(t *testing.T) {
	base := time.Date(2026, 11, 30, 8, 0, 0, 0, time.UTC)
	state := execution.NewWorkflowExecutionState(&execution.Run{ID: "run", Status: history.StatusRunning})
	nextID := int64(0)
	apply := func(event history.Event) int64 {
		t.Helper()
		nextID++
		event.ID = nextID
		event.Timestamp = base.Add(time.Duration(nextID) * time.Second)
		execution.ApplyEventToExecutionState(state, event, 0)
		return event.ID
	}
	requireFacts := func(step string, scheduledAt *time.Time, abandoned int64) {
		t.Helper()
		got := state.WorkflowTask
		if (got.OpenScheduledAt == nil) != (scheduledAt == nil) || got.OpenScheduledAt != nil && !got.OpenScheduledAt.Equal(*scheduledAt) {
			t.Fatalf("%s: OpenScheduledAt = %v, want %v", step, got.OpenScheduledAt, scheduledAt)
		}
		if got.LastAbandonedEventID != abandoned {
			t.Fatalf("%s: LastAbandonedEventID = %d, want %d", step, got.LastAbandonedEventID, abandoned)
		}
	}
	at := func(id int64) *time.Time {
		scheduledAt := base.Add(time.Duration(id) * time.Second)
		return &scheduledAt
	}

	apply(history.NewWorkflowStartedEvent(nil, "run", "", "wf", "Workflow", 0))
	first := apply(history.NewWorkflowTaskScheduledEvent(0))
	requireFacts("scheduled", at(first), 0)
	apply(history.NewWorkflowSignaledEvent("s", nil))
	requireFacts("signal while pending", at(first), 0)
	apply(history.NewWorkflowTaskStartedEvent(first, "worker-1", "build-1", 0))
	requireFacts("started", nil, 0)
	timedOut := apply(history.NewWorkflowTaskTimedOutEvent(first, "timeout"))
	requireFacts("timed out", nil, timedOut)

	second := apply(history.NewWorkflowTaskScheduledEvent(0))
	requireFacts("rescheduled", at(second), timedOut)
	// 没有 started 就关闭（恢复的重做）：清空调度时间，不算放弃。
	apply(history.NewWorkflowTaskFailedEvent(history.WorkflowTaskFailedEvent{ScheduledEventID: second, Cause: execution.WorkflowTaskFailedCauseRunResumed}))
	requireFacts("resumed redo", nil, timedOut)

	third := apply(history.NewWorkflowTaskScheduledEvent(0))
	apply(history.NewWorkflowTaskStartedEvent(third, "worker-1", "build-1", 0))
	apply(history.NewWorkflowTaskFailedEvent(history.WorkflowTaskFailedEvent{ScheduledEventID: third, Cause: execution.WorkflowTaskFailedCauseUnhandledEvents}))
	requireFacts("unhandled events redo", nil, timedOut)

	fourth := apply(history.NewWorkflowTaskScheduledEvent(0))
	apply(history.NewWorkflowTaskStartedEvent(fourth, "worker-1", "build-1", 0))
	failed := apply(history.NewWorkflowTaskFailedEvent(history.WorkflowTaskFailedEvent{ScheduledEventID: fourth, Cause: "workflow_task_failed"}))
	requireFacts("worker failure", nil, failed)

	fifth := apply(history.NewWorkflowTaskScheduledEvent(0))
	apply(history.NewWorkflowTaskStartedEvent(fifth, "worker-1", "build-1", 0))
	apply(history.NewWorkflowTaskCompletedEvent(fifth, "worker-1"))
	requireFacts("completed", nil, failed)

	// Run 在 WFT 待领取时结束：调度时间随 open WFT 一起清空。
	sixth := apply(history.NewWorkflowTaskScheduledEvent(0))
	requireFacts("scheduled before terminate", at(sixth), failed)
	apply(history.NewWorkflowTerminatedEvent("stop"))
	requireFacts("terminated", nil, failed)
}
