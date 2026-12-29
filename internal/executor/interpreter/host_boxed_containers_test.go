package interpreter

// 宿主 API 的 any、容器参数里再嵌容器与结构体：传给宿主时任意嵌套位置都还原成普通值。

import (
	"encoding/json"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/protocol/history"
)

func TestHostAPINestedContainersReachCommands(t *testing.T) {
	t.Parallel()
	const prelude = `package flows
import (
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
	"example.com/app/activities"
)
var _ = time.Second
var _ = activities.Echo
func W(ctx workflow.Context, input map[string]any) error {
	m := map[string]any{"id": 1, "list": []any{map[string]any{"n": 2}}}
`
	const want = `{"id":1,"list":[{"n":2}]}`
	cases := []struct {
		name, body string
		payload    func(history.Command) any
		want       string
	}{
		{
			name: "UpdateWithStartInput",
			body: `opts := workflow.UpdateWithStartWorkflowOptions{WorkflowID: "w", WorkflowType: "t", Input: m}
	var out map[string]any
	return workflow.UpdateWithStartWorkflow(ctx, opts, "u", m).Get(ctx, &out)`,
			payload: func(c history.Command) any {
				args := []any{}
				for _, arg := range c.UpdateArgs {
					args = append(args, json.RawMessage(arg.Data))
				}
				return []any{c.Input, args}
			},
			want: `[` + want + `,[` + want + `]]`,
		},
		{
			name: "UpdateWithStartInputAssigned",
			body: `var opts workflow.UpdateWithStartWorkflowOptions
	opts.WorkflowID, opts.WorkflowType = "w", "t"
	opts.Input = m
	var out map[string]any
	return workflow.UpdateWithStartWorkflow(ctx, opts, "u").Get(ctx, &out)`,
			payload: func(c history.Command) any { return c.Input },
			want:    want,
		},
		{
			name: "ActivityInputAndOptions",
			body: `ao := workflow.ActivityOptions{StartToCloseTimeout: time.Second, RetryPolicy: workflow.RetryPolicy{NonRetryableErrorTypes: []string{"a"}}}
	var out map[string]any
	return workflow.ExecuteActivity(ctx, activities.Echo, m, ao).Get(ctx, &out)`,
			payload: func(c history.Command) any { return c.Input },
			want:    want,
		},
		{
			name: "ChildWorkflowInput",
			body: `var out map[string]any
	return workflow.ExecuteChildWorkflow(ctx, "child", m, workflow.ChildWorkflowOptions{}).Get(ctx, &out)`,
			payload: func(c history.Command) any { return c.Input },
			want:    want,
		},
		{
			name:    "ContinueAsNewInput",
			body:    `return workflow.ContinueAsNew(ctx, "author-forms", m)`,
			payload: func(c history.Command) any { return c.Input },
			want:    want,
		},
		{
			name:    "SignalExternalArgument",
			body:    `return workflow.SignalExternalWorkflow(ctx, "w", "", "s", m).Get(ctx, nil)`,
			payload: func(c history.Command) any { return c.Input },
			want:    want,
		},
	}
	for _, level := range []string{"wflang/v1", "wflang/v2"} {
		for _, tc := range cases {
			t.Run(level+"/"+tc.name, func(t *testing.T) {
				result, err := sdkgen.GenerateFromSource([]byte(prelude+"\t"+tc.body+"\n}\n"),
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
				if len(commands) != 1 || commands[0].Type == history.CmdFailWorkflow {
					t.Fatalf("commands = %+v", commands)
				}
				raw, err := json.Marshal(tc.payload(commands[0]))
				if err != nil {
					t.Fatal(err)
				}
				if string(raw) != tc.want {
					t.Fatalf("payload = %s, want %s", raw, tc.want)
				}
			})
		}
	}
}
