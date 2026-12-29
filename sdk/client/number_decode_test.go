package client_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/sdk/apperror"
	"github.com/donutnomad/tenuto/sdk/client"
)

// 2^53+1：float64 表示不了。
const bigNumber = int64(1)<<53 + 1

const echoSrc = `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	big := int64(9007199254740993)
	inner := map[string]any{"n": big}
	out := map[string]any{"plain": inner, "nested": map[string]any{"a": inner}, "named": inner, "meta": big}
	_ = workflow.SetUpdateHandler(ctx, "echo", func(ctx workflow.Context) (map[string]any, error) { return out, nil })
	var signal map[string]any
	_ = workflow.WaitSignal(ctx, "finish").Get(ctx, &signal)
	if signal["fail"] == true {
		return nil, workflow.NewApplicationError("echo failed", "Echo", out)
	}
	return out, nil
}
`

type attributes map[string]any

type embeddedMeta struct {
	Meta any `json:"meta"`
}

type echoed struct {
	Plain  map[string]any            `json:"plain"`
	Nested map[string]map[string]any `json:"nested"`
	Named  attributes                `json:"named"`
	embeddedMeta
}

// Update 结果、应用错误 details 与 Workflow 结果解进 any、各种 map 和嵌入结构体时，大整数得到 int64 且值不变。
func TestClientKeepsBigIntegersInUntypedTargets(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t, true)
	env.register("echo", echoSrc)
	ctx := context.Background()
	inner := map[string]any{"n": bigNumber}
	// echoSrc 产出的值
	want := map[string]any{"plain": inner, "nested": map[string]any{"a": inner}, "named": inner, "meta": bigNumber}
	wantStruct := echoed{
		Plain: inner, Nested: map[string]map[string]any{"a": inner}, Named: inner, embeddedMeta: embeddedMeta{Meta: bigNumber},
	}

	check := func(t *testing.T, decode func(target any) error) {
		t.Helper()
		var asAny any
		var asMap map[string]any
		var asNamed attributes
		var asStruct echoed
		for _, target := range []struct {
			value any
			got   func() any
			want  any
		}{
			{&asAny, func() any { return asAny }, want},
			{&asMap, func() any { return asMap }, want},
			{&asNamed, func() any { return asNamed }, attributes(want)},
			{&asStruct, func() any { return asStruct }, wantStruct},
		} {
			if err := decode(target.value); err != nil {
				t.Errorf("decode into %T: %v", target.value, err)
				continue
			}
			if got := target.got(); !reflect.DeepEqual(got, target.want) {
				t.Errorf("decode into %T = %#v\nwant %#v", target.value, got, target.want)
			}
		}
	}

	run := env.execute("echo", "echo-ok", map[string]any{})
	handle, err := env.client.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: "echo-ok", UpdateName: "echo", WaitForStage: client.WorkflowUpdateStageCompleted})
	must(t, err)
	t.Run("update result", func(t *testing.T) {
		check(t, func(target any) error { return handle.Get(ctx, target) })
	})
	must(t, env.client.SignalWorkflow(ctx, "echo-ok", "", "finish", map[string]any{}))
	t.Run("workflow result", func(t *testing.T) {
		check(t, func(target any) error { return get(t, run, target) })
	})

	failed := env.execute("echo", "echo-fail", map[string]any{})
	must(t, env.client.SignalWorkflow(ctx, "echo-fail", "", "finish", map[string]any{"fail": true}))
	var appErr *apperror.Error
	if err := get(t, failed, nil); !errors.As(err, &appErr) || appErr.Type() != "Echo" {
		t.Fatalf("err = %v", err)
	}
	t.Run("error details", func(t *testing.T) {
		check(t, func(target any) error { return appErr.Details(target) })
	})
}

// Payload.Decode 是 Workflow 内读错误 details 用的解码器：改变它解出的类型会改变存量 Run 的重放结果。
func TestPayloadDecodeKeepsFloat64ForUntypedNumbers(t *testing.T) {
	t.Parallel()
	payload, err := protocol.NewJSONPayload(map[string]any{"n": 7})
	must(t, err)
	var got map[string]any
	must(t, payload.Decode(&got))
	if _, ok := got["n"].(float64); !ok {
		t.Fatalf("n = %T, want float64", got["n"])
	}
}
