package interpreter

// 同包函数的指针形参接收 &x：经指针的写入回到调用方变量，Future.Get 的结果也写回。

import (
	"encoding/json"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/protocol/history"
)

func TestPointerParameterFillsCallerVariable(t *testing.T) {
	t.Parallel()
	const src = `package flows
import (
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
	"example.com/app/activities"
)
type Result struct {
	Status string
	Count  int
}
func load(ctx workflow.Context, out *Result) error {
	return workflow.ExecuteActivity(ctx, activities.Load, map[string]any{}).Get(ctx, out)
}
func relay(ctx workflow.Context, out *Result) error { return load(ctx, out) }
func fillMap(ctx workflow.Context, out *map[string]any) error {
	return workflow.ExecuteActivity(ctx, activities.Load, map[string]any{}).Get(ctx, out)
}
func mark(r *Result) { r.Count++ }
func side(ctx workflow.Context, n *int) error {
	return workflow.SideEffect(ctx, func(ctx workflow.Context) int { return 5 }).Get(ctx, n)
}
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	var res Result
	if err := relay(ctx, &res); err != nil {
		return nil, err
	}
	mark(&res)
	var raw map[string]any
	if err := fillMap(ctx, &raw); err != nil {
		return nil, err
	}
	n := 0
	if err := side(ctx, &n); err != nil {
		return nil, err
	}
	return map[string]any{"status": res.Status, "count": res.Count, "raw": raw["Status"], "n": n}, nil
}
`
	const want = `{"count":3,"n":5,"raw":"ok","status":"ok"}`
	for _, level := range []string{"wflang/v1", "wflang/v2"} {
		t.Run(level, func(t *testing.T) {
			result, err := sdkgen.GenerateFromSource([]byte(src),
				sdkgen.Options{WorkflowType: "author-forms", FuncName: "W", Filename: "w.go", Lang: level})
			if err != nil {
				t.Fatalf("generate: %v", err)
			}
			events := []history.Event{history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0)}
			events[0].ID = 1
			add := func(event history.Event) int64 {
				event.ID = int64(len(events) + 1)
				events = append(events, event)
				return event.ID
			}
			for round := 0; round < 5; round++ {
				commands, err := NewWorkflowExecutor(result.Workflow, events).Execute()
				if err != nil {
					t.Fatalf("execute: %v", err)
				}
				add(history.Event{WorkflowTaskCompleted: &history.WorkflowTaskCompletedEvent{}})
				for _, command := range commands {
					switch command.Type {
					case history.CmdCompleteWorkflow:
						raw, err := json.Marshal(command.Output)
						if err != nil {
							t.Fatal(err)
						}
						if string(raw) != want {
							t.Fatalf("output = %s, want %s", raw, want)
						}
						return
					case history.CmdRecordMarker:
						add(history.NewMarkerRecordedEvent(command.MarkerName, command.MarkerID, command.Input))
					case history.CmdScheduleActivity:
						id := add(history.Event{ActivityScheduled: &history.ActivityScheduledEvent{
							ActivityID: command.ActivityID, ActivityType: command.ActivityType, Input: command.Input,
						}})
						add(history.Event{ActivityCompleted: &history.ActivityCompletedEvent{
							ActivityID: command.ActivityID, ActivityType: command.ActivityType, ScheduledEventID: id,
							Output: map[string]any{"Status": "ok", "Count": 2},
						}})
					default:
						t.Fatalf("unexpected command %+v", command)
					}
				}
			}
			t.Fatal("workflow did not complete")
		})
	}
}

// 指向宿主结构体（ActivityOptions）的指针形参，以及指向基础类型的指针放进容器。
func TestPointerParameterToHostValues(t *testing.T) {
	t.Parallel()
	const src = `package flows
import (
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)
func tune(o *workflow.ActivityOptions) { o.ActivityID = "a-1" }
func read(o *workflow.ActivityOptions) string { return o.ActivityID }
func pack(n *int) map[string]any { return map[string]any{"n": n, "list": []any{n}} }
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	var ao workflow.ActivityOptions
	tune(&ao)
	n := 4
	packed := pack(&n)
	return map[string]any{"id": read(&ao), "own": ao.ActivityID, "packed": packed}, nil
}
`
	const want = `{"id":"a-1","own":"a-1","packed":{"list":[4],"n":4}}`
	for _, level := range []string{"wflang/v1", "wflang/v2"} {
		t.Run(level, func(t *testing.T) {
			result, err := sdkgen.GenerateFromSource([]byte(src),
				sdkgen.Options{WorkflowType: "author-forms", FuncName: "W", Filename: "w.go", Lang: level})
			if err != nil {
				t.Fatalf("generate: %v", err)
			}
			started := history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0)
			started.ID = 1
			commands, err := NewWorkflowExecutor(result.Workflow, []history.Event{started}).Execute()
			if err != nil {
				t.Fatalf("execute: %v", err)
			}
			last := commands[len(commands)-1]
			raw, err := json.Marshal(last.Output)
			if err != nil {
				t.Fatal(err)
			}
			if last.Type != history.CmdCompleteWorkflow || string(raw) != want {
				t.Fatalf("command %s output = %s, want %s", last.Type, raw, want)
			}
		})
	}
}
