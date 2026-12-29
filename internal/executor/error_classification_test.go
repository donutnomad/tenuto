package executor

import (
	"errors"
	"fmt"
	"testing"

	"github.com/donutnomad/tenuto/protocol/history"
	wlerrors "github.com/donutnomad/wlang/errors"
	"github.com/donutnomad/wlang/wflang"
)

// 非确定性错误与 panic（解释器 panic、对应 Go 运行时 panic 的 wlang 错误码、载荷解码以外的 E_TYPE、E_READONLY_VAR）
// 让 WFT 失败、Run 保持 Running；载荷解码失败与其余执行错误让 Workflow 失败。
func TestWorkflowTaskBlockedCause(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		err  error
		want string
	}{
		{name: "nil", want: ""},
		{name: "unknown", err: errors.New("configuration failure"), want: ""},
		{name: "nondeterministic", err: NewNonDeterministicError("command mismatch"), want: history.WorkflowTaskFailedCauseNonDeterministic},
		{name: "wrapped nondeterministic", err: fmt.Errorf("workflow replay: %w", NewNonDeterministicError("command mismatch")), want: history.WorkflowTaskFailedCauseNonDeterministic},
		{name: "interpreter panic", err: WorkflowPanicError{Value: "nil map"}, want: history.WorkflowTaskFailedCauseWorkflowPanic},
		{name: "index out of range", err: fmt.Errorf("eval: %w", wlerrors.Newf(wlerrors.CodeRuntime, "arr.get index 6 out of range [0,3)")), want: history.WorkflowTaskFailedCauseWorkflowPanic},
		{name: "explicit panic", err: wlerrors.New(wlerrors.CodePanic, "boom"), want: history.WorkflowTaskFailedCauseWorkflowPanic},
		{name: "nil receiver", err: wlerrors.New(wlerrors.CodeNilReceiver, "nil"), want: history.WorkflowTaskFailedCauseWorkflowPanic},
		{name: "nil pointer field", err: wlerrors.New(wlerrors.CodeSymbol, `variable path "p.N" not found and no default`), want: history.WorkflowTaskFailedCauseWorkflowPanic},
		{name: "budget", err: wlerrors.New(wlerrors.CodeBudget, "MaxStringBytes exceeded"), want: history.WorkflowTaskFailedCauseWorkflowPanic},
		{name: "failed type assertion", err: wlerrors.Newf(wlerrors.CodeType, "type.assert cannot pass %s as %s", "boolean", "string"), want: history.WorkflowTaskFailedCauseWorkflowPanic},
		{name: "payload decode type error", err: wlerrors.New(wlerrors.CodeType, "decode int64: json: cannot unmarshal string into Go value of type int64"), want: ""},
		{name: "wrapped payload decode type error", err: fmt.Errorf("decode update argument 1 as int64: %w", wlerrors.New(wlerrors.CodeType, "decode int64: json: cannot unmarshal string into Go value of type int64")), want: ""},
		{name: "empty payload", err: wlerrors.New(wlerrors.CodeType, "empty JSON payload for In"), want: ""},
		{name: "value validation type error", err: wlerrors.New(wlerrors.CodeType, "expected int64, got string"), want: history.WorkflowTaskFailedCauseWorkflowPanic},
		{name: "operator type mismatch", err: wlerrors.New(wlerrors.CodeType, `operator "+" requires matching types, got int64 and string`), want: history.WorkflowTaskFailedCauseWorkflowPanic},
		{name: "deref non-pointer", err: wlerrors.New(wlerrors.CodeType, "ptr.deref expects pointer, got int64"), want: history.WorkflowTaskFailedCauseWorkflowPanic},
		{name: "readonly var", err: wlerrors.New(wlerrors.CodeReadonlyVar, `cannot assign to readonly variable "in"`), want: history.WorkflowTaskFailedCauseWorkflowPanic},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := WorkflowTaskBlockedCause(test.err); got != test.want {
				t.Fatalf("WorkflowTaskBlockedCause() = %q, want %q", got, test.want)
			}
		})
	}
}

// 真实 wlang registry 解码坏载荷得到的错误分类为数据错误（Run 失败）：wlang 改了 codec 的错误措辞时这里失败，
// 不会悄悄变成 Blocked。
func TestPayloadDecodeErrorsFromRegistryFailTheRun(t *testing.T) {
	t.Parallel()
	reg := wflang.DefaultRegistry()
	for _, tc := range []struct{ typeName, raw string }{
		{"int64", `"x"`},
		{"string", `1`},
		{"boolean", `"true"`},
		{"int64", ``},
	} {
		_, err := DecodeTypedJSON(reg, tc.typeName, []byte(tc.raw))
		if err == nil {
			t.Fatalf("decode %s as %s: want error", tc.raw, tc.typeName)
		}
		if got := WorkflowTaskBlockedCause(err); got != "" {
			t.Errorf("decode %s as %s: %v classified as %q, want payload decode error (Run fails)", tc.raw, tc.typeName, err, got)
		}
	}
}
