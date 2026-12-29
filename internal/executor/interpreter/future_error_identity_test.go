package interpreter

import (
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
)

// 同一个 Future 的多次 Get（包括 Selector 回调里的）返回同一个 error，== 成立，与 Go 相同。
func TestFutureErrorIdentity(t *testing.T) {
	t.Parallel()
	const src = `package flows

import (
	"example.com/app/activities"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

var _ = activities.A

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	f := START
	first := f.Get(ctx, nil)
	second := f.Get(ctx, nil)
	var selected error
	workflow.NewSelector(ctx).ADD(ctx, f, func(f workflow.KIND) { selected = f.Get(ctx, nil) }).Select(ctx)
	return map[string]any{
		"failed": first != nil, "same": first == second, "selected": first == selected,
		"canceled": workflow.IsCanceledError(first),
	}, nil
}
`
	failure := protocol.Failure{Message: "boom", Type: "T"}
	activity := func(closing func(scheduled int64) history.Event) func(history.Command) []history.Event {
		return func(c history.Command) []history.Event {
			return []history.Event{
				history.NewActivityScheduledEvent(history.ActivityScheduledEvent{ActivityID: c.ActivityID, ActivityType: c.ActivityType}),
				closing(2),
			}
		}
	}
	child := func(closing func(childID string) history.Event) func(history.Command) []history.Event {
		return func(c history.Command) []history.Event {
			return []history.Event{
				history.NewChildWorkflowStartedEvent(c.WorkflowType, c.ChildID, "r", "", c.Input),
				closing(c.ChildID),
			}
		}
	}
	const startActivity = `workflow.ExecuteActivity(ctx, activities.A, "1")`
	const startChild = `workflow.ExecuteChildWorkflow(ctx, "child-wf", "1")`
	for _, tc := range []struct {
		name, start string
		close       func(history.Command) []history.Event
		canceled    bool
	}{
		{"activity failed", startActivity, activity(func(id int64) history.Event {
			return history.NewActivityFailedEvent(history.ActivityFailedEvent{ScheduledEventID: id, Failure: &failure})
		}), false},
		{"activity canceled", startActivity, activity(func(id int64) history.Event {
			return history.NewActivityCancelledEvent(history.ActivityCancelledEvent{ScheduledEventID: id})
		}), true},
		{"child failed", startChild, child(func(id string) history.Event {
			return history.NewChildWorkflowFailedEvent(id, "r", 2, failure)
		}), false},
		{"child canceled", startChild, child(func(id string) history.Event {
			return history.NewChildWorkflowCancelledEvent(id, "r", 2)
		}), true},
	} {
		for _, lang := range []string{"wflang/v1", "wflang/v2"} {
			t.Run(tc.name+"/"+lang, func(t *testing.T) {
				add, kind := "AddFuture", "ActivityFuture"
				if tc.start == startChild {
					add, kind = "AddChildFuture", "ChildWorkflowFuture"
				}
				source := strings.NewReplacer("START", tc.start, "ADD", add, "KIND", kind).Replace(src)
				result, err := sdkgen.GenerateFromSource([]byte(source), sdkgen.Options{WorkflowType: "p", FuncName: "W", Filename: "w.go", Lang: lang})
				if err != nil {
					t.Fatal(err)
				}
				events := []history.Event{history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0)}
				events[0].ID = 1
				commands, err := NewWorkflowExecutor(result.Workflow, events).Execute()
				if err != nil {
					t.Fatal(err)
				}
				for _, event := range tc.close(commands[0]) {
					event.ID = int64(len(events) + 1)
					events = append(events, event)
				}
				commands, err = NewWorkflowExecutor(result.Workflow, events).Execute()
				if err != nil {
					t.Fatal(err)
				}
				out := commands[len(commands)-1].Output
				for key, want := range map[string]bool{"failed": true, "same": true, "selected": true, "canceled": tc.canceled} {
					if out[key] != want {
						t.Errorf("%s = %v, want %v (output %v)", key, out[key], want, out)
					}
				}
			})
		}
	}
}
