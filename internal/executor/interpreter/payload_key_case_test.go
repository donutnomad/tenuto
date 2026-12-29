package interpreter

import (
	"fmt"
	"testing"

	"github.com/donutnomad/tenuto/protocol/history"
)

const keyCaseSrc = authorFormsHeader + `
type Request struct {
	Name  string
	ID    int ` + "`json:\"id\"`" + `
	Items []Item
}

func W(ctx workflow.Context, in Request) (Out, error) {
	opts := workflow.ActivityOptions{StartToCloseTimeout: time.Minute}
	var one Item
	if err := workflow.ExecuteActivity(ctx, "one", in.ID, opts).Get(ctx, &one); err != nil {
		return Out{}, err
	}
	sum := in.ID + one.Qty
	for _, item := range in.Items {
		sum += item.Qty
	}
	return Out{Sum: sum, Text: in.Name + one.Name}, nil
}
`

// Workflow 输入与 Activity 结果的键按 encoding/json 的规则对应结构体字段，大小写不同的键同样匹配；
// map[string]Item 的键原样保留。
func TestPayloadKeysMatchFieldsIgnoringCase(t *testing.T) {
	t.Parallel()
	input := map[string]any{"name": "in,", "ID": 1, "items": []any{map[string]any{"NAME": "x", "qty": 2}}}
	result := driveSource(t, keyCaseSrc, input, func(command history.Command) map[string]any {
		return map[string]any{"name": command.ActivityType + ",", "QTY": 10}
	})
	output, ok := result.completed()
	if !ok {
		t.Fatalf("workflow 没有完成: %+v", result.final)
	}
	if got := fmt.Sprint(output["Sum"], " ", output["Text"]); got != "13 in,one," {
		t.Fatalf("Sum Text = %s, want 13 in,one,", got)
	}
}

// Signal 载荷按同样的规则解进结构体。
func TestSignalPayloadKeysMatchFieldsIgnoringCase(t *testing.T) {
	t.Parallel()
	wf := compileSource(t, authorFormsHeader+`
func W(ctx workflow.Context, input map[string]any) (Out, error) {
	var item Item
	if err := workflow.WaitSignal(ctx, "item").Get(ctx, &item); err != nil {
		return Out{}, err
	}
	return Out{Sum: item.Qty, Text: item.Name}, nil
}
`)
	started := history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0)
	signal := history.NewWorkflowSignaledEvent("item", map[string]any{"name": "signal", "QTY": 100})
	started.ID, signal.ID = 1, 2
	commands, err := NewWorkflowExecutor(wf, []history.Event{started, signal}).Execute()
	if err != nil {
		t.Fatal(err)
	}
	for _, command := range commands {
		if command.Type == history.CmdCompleteWorkflow {
			if got := fmt.Sprint(command.Output["Sum"], " ", command.Output["Text"]); got != "100 signal" {
				t.Fatalf("Sum Text = %s, want 100 signal", got)
			}
			return
		}
	}
	t.Fatalf("workflow 没有完成: %+v", commands)
}
