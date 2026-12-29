package executor

import (
	"slices"
	"testing"

	"github.com/donutnomad/tenuto/protocol/history"
)

// 三种 History 布局下，Workflow Task 进行期间到达的 Signal 都归入下一批，冷恢复的 live 段与 SplitBatches 的最后一批一致：
//   - 旧布局：Signal 写在 WorkflowTaskStarted 与 WorkflowTaskCompleted 之间（ID 大于 SeenThroughEventID）；
//   - 新布局（buffered events）：Signal 在缓冲区里，随 WFT 完成在命令事件之后 flush，WorkflowTaskStarted 与
//     WorkflowTaskCompleted 相邻；
//   - 混合布局：升级时正在进行的 WFT，升级前到达的 Signal 在旧位置，升级后到达的在 flush 位置。
func TestBatchesAcrossBufferedEventLayouts(t *testing.T) {
	t.Parallel()
	numbered := func(events ...history.Event) []history.Event {
		for i := range events {
			events[i].ID = int64(i + 1)
		}
		return events
	}
	completed := func(scheduled, seen int64) history.Event {
		event := history.NewWorkflowTaskCompletedEvent(scheduled, "worker-1")
		event.WorkflowTaskCompleted.SeenThroughEventID = seen
		return event
	}
	signal := func(name string) history.Event { return history.NewWorkflowSignaledEvent(name, nil) }
	started := history.NewWorkflowStartedEvent(nil, "run", "", "wf", "flow", 0)
	timer := history.NewTimerScheduledEvent("t", nil, 1000)
	layouts := []struct {
		name    string
		events  []history.Event
		signals []string
	}{
		{"Old", numbered(started, history.NewWorkflowTaskScheduledEvent(0), history.NewWorkflowTaskStartedEvent(2, "w", "", 0),
			signal("a"), completed(2, 3), timer, history.NewWorkflowTaskScheduledEvent(0), history.NewWorkflowTaskStartedEvent(7, "w", "", 0)), []string{"a"}},
		{"Buffered", numbered(started, history.NewWorkflowTaskScheduledEvent(0), history.NewWorkflowTaskStartedEvent(2, "w", "", 0),
			completed(2, 3), timer, signal("a"), history.NewWorkflowTaskScheduledEvent(0), history.NewWorkflowTaskStartedEvent(7, "w", "", 0)), []string{"a"}},
		{"Mixed", numbered(started, history.NewWorkflowTaskScheduledEvent(0), history.NewWorkflowTaskStartedEvent(2, "w", "", 0),
			signal("a"), completed(2, 3), timer, signal("b"), history.NewWorkflowTaskScheduledEvent(0), history.NewWorkflowTaskStartedEvent(8, "w", "", 0)), []string{"a", "b"}},
	}
	ids := func(events []history.Event) []int64 {
		out := make([]int64, len(events))
		for i, event := range events {
			out[i] = event.ID
		}
		return out
	}
	for _, layout := range layouts {
		t.Run(layout.name, func(t *testing.T) {
			batches := SplitBatches(layout.events)
			if len(batches) != 2 {
				t.Fatalf("batches = %+v, want the completed task and the live task", batches)
			}
			first := batches[0]
			if len(first) != 5 || first[3].WorkflowTaskCompleted == nil || first[4].TimerScheduled == nil {
				t.Fatalf("first batch = %+v, want the events through the timer command", first)
			}
			var signals []string
			for _, event := range batches[1] {
				if event.WorkflowSignaled != nil {
					signals = append(signals, event.WorkflowSignaled.Name)
				}
			}
			if !slices.Equal(signals, layout.signals) {
				t.Fatalf("live batch signals = %v, want %v", signals, layout.signals)
			}
			restore, activation, live := SplitColdRestoreHistory(layout.events)
			throughTimer := slices.IndexFunc(layout.events, func(event history.Event) bool { return event.TimerScheduled != nil }) + 1
			if got := ids(restore); !slices.Equal(got, ids(layout.events[:throughTimer])) {
				t.Fatalf("restore = %v, want through the timer command", got)
			}
			if !slices.Equal(ids(live), ids(batches[1])) {
				t.Fatalf("live = %v, want the last batch %v", ids(live), ids(batches[1]))
			}
			if len(activation) < len(live) || activation[len(activation)-1].ID != layout.events[len(layout.events)-1].ID {
				t.Fatalf("activation = %v, want it to cover the live events", ids(activation))
			}
		})
	}
}
