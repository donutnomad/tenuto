package interpreter

import (
	"context"
	"encoding/json"
	"testing"
)

// Program 引用 SDK 的常量与变量（只给源码生成时常量不折叠，workflow.ErrCanceled 总是符号）时 Trace 照常回放。
func TestDebugReplayAcceptsSDKSymbols(t *testing.T) {
	t.Parallel()
	s := newHistorySim(t, `
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	opts := workflow.ChildWorkflowOptions{ParentClosePolicy: workflow.ParentClosePolicyAbandon}
	err := workflow.ExecuteChildWorkflow(ctx, "child", input, opts).Get(ctx, nil)
	return map[string]any{"canceled": err == workflow.ErrCanceled}, nil
}`)
	s.wft()
	programJSON, err := json.Marshal(s.wf.Program)
	if err != nil {
		t.Fatal(err)
	}
	result, err := ReplayWLangForDebug(context.Background(), programJSON, s.events, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Waits) != 1 {
		t.Fatalf("waits = %+v, want the child workflow", result.Waits)
	}
}
