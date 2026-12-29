package interpreter

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/protocol/history"
)

// 结果 Get 进元素是结构体的 map 与含容器字段的结构体：Activity、子 Workflow、Signal 三个入口。
func TestResultContainersOfStructsDecode(t *testing.T) {
	t.Parallel()
	const item = `{"Name":"x","Qty":9007199254740993}`
	types := []struct{ name, typ, payload, read string }{
		{"mapItem", "map[string]Item", `{"a":` + item + `}`, `x := v["a"]; q = x.Qty`},
		{"mapSliceItem", "map[string][]Item", `{"a":[` + item + `]}`, `l := v["a"]; x := l[0]; q = x.Qty`},
		{"mapPtrItem", "map[string]*Item", `{"a":` + item + `}`, `x := v["a"]; q = x.Qty`},
		{"fieldMapItem", "Box", `{"M":{"a":` + item + `}}`, `m := v.M; x := m["a"]; q = x.Qty`},
		{"fieldSliceItem", "Box", `{"L":[` + item + `]}`, `l := v.L; x := l[0]; q = x.Qty`},
		{"lowerKeys", "Box", `{"m":{"a":{"name":"x","qty":2}}}`, `m := v.M; x := m["a"]; q = x.Qty`},
	}
	for _, entry := range []string{"activity", "child", "signal"} {
		for _, tc := range types {
			call := map[string]string{
				"activity": `if err := workflow.ExecuteActivity(ctx, activities.A, "1").Get(ctx, &v); err != nil { return nil, err }`,
				"child":    `if err := workflow.ExecuteChildWorkflow(ctx, "child-wf", "1").Get(ctx, &v); err != nil { return nil, err }`,
				"signal":   `if err := workflow.WaitSignal(ctx, "s").Get(ctx, &v); err != nil { return nil, err }`,
			}[entry]
			src := "package flows\nimport (\n\"example.com/app/activities\"\nworkflow \"github.com/donutnomad/tenuto/sdk/workflow\"\n)\nvar _ = activities.A\n" +
				"type Item struct{ Name string; Qty int64 }\ntype Box struct{ M map[string]Item; L []Item }\n" +
				"func W(ctx workflow.Context, in map[string]any) (map[string]any, error) {\nvar v " + tc.typ + "\n" + call +
				"\nvar q int64\n" + tc.read + "\nreturn map[string]any{\"q\": q}, nil\n}\n"
			result, err := sdkgen.GenerateFromSource([]byte(src), sdkgen.Options{WorkflowType: "p", FuncName: "W", Filename: "w.go"})
			if err != nil {
				t.Fatal(entry, tc.name, "generate:", err)
			}
			var payload any
			if err := json.Unmarshal([]byte(tc.payload), &payload); err != nil {
				t.Fatal(err)
			}
			events := []history.Event{history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0)}
			events[0].ID = 1
			out, ok := payload.(map[string]any)
			if !ok {
				t.Fatal(entry, tc.name, "payload is not an object")
			}
			var numbered map[string]any
			dec := json.NewDecoder(strings.NewReader(tc.payload))
			dec.UseNumber()
			if err := dec.Decode(&numbered); err != nil {
				t.Fatal(err)
			}
			out = numbered
			run := func() ([]history.Command, error) { return NewWorkflowExecutor(result.Workflow, events).Execute() }
			add := func(e history.Event) { e.ID = int64(len(events) + 1); events = append(events, e) }
			if entry == "signal" {
				add(history.NewWorkflowSignaledEvent("s", out))
			} else {
				commands, err := run()
				if err != nil {
					t.Fatal(entry, tc.name, "execute:", err)
				}
				c := commands[0]
				if entry == "activity" {
					add(history.NewActivityScheduledEvent(history.ActivityScheduledEvent{ActivityID: c.ActivityID, ActivityType: c.ActivityType}))
					add(history.NewActivityCompletedEvent(history.ActivityCompletedEvent{ActivityID: c.ActivityID, ScheduledEventID: 2, Output: out}))
				} else {
					add(history.NewChildWorkflowStartedEvent(c.WorkflowType, c.ChildID, "r", "", c.Input))
					add(history.NewChildWorkflowCompletedEvent(c.ChildID, "r", 2, out))
				}
			}
			commands, err := run()
			if err != nil {
				t.Errorf("%s %s: execute: %v", entry, tc.name, err)
				continue
			}
			want := `{"q":9007199254740993}`
			if tc.name == "lowerKeys" {
				want = `{"q":2}`
			}
			last := commands[len(commands)-1]
			if raw, _ := json.Marshal(last.Output); string(raw) != want {
				t.Errorf("%s %s: %s output = %s, want %s", entry, tc.name, last.Type, raw, want)
			}
		}
	}
}
