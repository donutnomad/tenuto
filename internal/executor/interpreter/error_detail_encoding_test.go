package interpreter

import (
	"testing"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
)

// detail 编码不了（JSON 不能表示 +Inf、NaN）时，错误保留 message、Type 与 NonRetryable，只去掉 details 与 cause。
func TestApplicationErrorWithUnencodableDetailKeepsTypeAndRetryability(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, body   string
		message      string
		errorType    string
		nonRetryable bool
	}{
		{
			name:    "non retryable",
			body:    `return Out{}, workflow.NewNonRetryableApplicationError("m", "Fatal", nil, in["a"].(float64)/in["z"].(float64))`,
			message: "m", errorType: "Fatal", nonRetryable: true,
		},
		{
			name:    "retryable with cause",
			body:    `return Out{}, workflow.NewApplicationErrorWithCause("m", "Busy", workflow.NewApplicationError("inner", "Inner"), in["z"].(float64)/in["z"].(float64))`,
			message: "m", errorType: "Busy",
		},
		{
			name:    "canceled",
			body:    `return Out{}, workflow.NewCanceledError(in["a"].(float64)/in["z"].(float64))`,
			message: "canceled", errorType: protocol.CanceledFailureType, nonRetryable: true,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			wf := compileSource(t, authorFormsHeader+"\nfunc W(ctx workflow.Context, in map[string]any) (Out, error) {\n"+c.body+"\n}\n")
			started := history.NewWorkflowStartedEvent(map[string]any{"a": 1.0, "z": 0.0}, "", "", "", "", 0)
			started.ID = 1
			commands, err := NewWorkflowExecutor(wf, []history.Event{started}).Execute()
			if err != nil {
				t.Fatal(err)
			}
			if len(commands) != 1 {
				t.Fatalf("commands = %+v", commands)
			}
			if c.errorType == protocol.CanceledFailureType {
				if commands[0].Type != history.CmdCancelWorkflow {
					t.Fatalf("command = %s, want %s", commands[0].Type, history.CmdCancelWorkflow)
				}
				return
			}
			failure := commands[0].WorkflowFailure
			if commands[0].Type != history.CmdFailWorkflow || failure == nil {
				t.Fatalf("command = %+v", commands[0])
			}
			if failure.Message != c.message || failure.Type != c.errorType || failure.NonRetryable != c.nonRetryable || len(failure.Details) != 0 || failure.Cause != nil {
				t.Fatalf("failure = %+v", failure)
			}
		})
	}
}
