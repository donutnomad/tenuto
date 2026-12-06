package interpreter

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
)

// 本文件锁定 wflang/v2 接口装箱在解释器宿主边界上的行为：v2 程序里 any 槽位（[]any 的元素、map[string]any 的值、
// chan any 的元素）的载体是 types.Value。同一份 Go 源码按 v1 与 v2 各生成一次，经同一条宿主路径执行，输出必须逐字相同，
// 并且 v1 的输出等于固定的期望值（v1 行为不变）。源码不使用具名类型：具名类型的 v2 生成属于生成器尚未调整的内容。

const (
	levelV1 = ""
	levelV2 = "wflang/v2"
)

// levelRun 按语义级别 lang 生成 src，按 signalHistory 的方式逐个 Workflow Task 执行。
type levelRun struct {
	t      *testing.T
	wf     *program.WorkflowConfig
	events []history.Event
	now    time.Time
}

func newLevelRun(t *testing.T, src, lang string) *levelRun {
	t.Helper()
	result, err := sdkgen.GenerateFromSource([]byte(src), sdkgen.Options{WorkflowType: "v2-boxing", FuncName: "W", Filename: "w.go", Lang: lang})
	if err != nil {
		t.Fatalf("generate (%q): %v", lang, err)
	}
	return &levelRun{t: t, wf: result.Workflow, now: time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)}
}

func (r *levelRun) add(e history.Event) {
	e.ID = int64(len(r.events) + 1)
	r.now = r.now.Add(time.Second)
	e.Timestamp = r.now
	r.events = append(r.events, e)
}

// task 追加 WorkflowTaskScheduled/Started，执行一次冷重放并追加 WorkflowTaskCompleted，返回这个 Workflow Task 的命令。
func (r *levelRun) task() []history.Command {
	r.t.Helper()
	r.add(history.Event{WorkflowTaskScheduled: &history.WorkflowTaskScheduledEvent{}})
	r.add(history.Event{WorkflowTaskStarted: &history.WorkflowTaskStartedEvent{ScheduledEventID: int64(len(r.events))}})
	commands, err := NewWorkflowExecutor(r.wf, r.events).Execute()
	if err != nil {
		r.t.Fatalf("execute: %v", err)
	}
	r.add(history.Event{WorkflowTaskCompleted: &history.WorkflowTaskCompletedEvent{}})
	return commands
}

func commandOfType(t *testing.T, commands []history.Command, typ history.CommandType) history.Command {
	t.Helper()
	for _, c := range commands {
		if c.Type == typ {
			return c
		}
	}
	t.Fatalf("没有 %s 命令：%+v", typ, commands)
	return history.Command{}
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal %#v: %v", v, err)
	}
	return string(raw)
}

// wlangHostParamWalkFixed 表示 wlang 的宿主参数防漏检查（registry.boxedLeak）已经不再进入宿主结构体的未导出字段。
// 现在它会反射遍历 workflowContext、各种 Future 与 Selector 这类宿主结构体，一路走进 scope 里保存的 types.Value，
// 对每个以 workflow.Context 为参数的宿主调用误报 E_TYPE（"boxed language value reached a host parameter"），
// 所以 v2 程序调用任何 workflow.* 方法都会失败。wlang 修复之后把它改成 true，并删掉 bothLevels 里的跳过。
const wlangHostParamWalkFixed = false

// bothLevels 对 v1 与 v2 各运行 fn，要求结果相同；v1 的结果还要等于 want。hostCalls 表示程序调用 workflow.* 宿主方法。
func bothLevels(t *testing.T, hostCalls bool, want string, fn func(t *testing.T, lang string) string) {
	t.Helper()
	v1 := fn(t, levelV1)
	if v1 != want {
		t.Errorf("v1 = %s, want %s", v1, want)
	}
	if hostCalls && !wlangHostParamWalkFixed {
		t.Skip("wlang 的宿主参数防漏检查对宿主结构体误报，v2 程序调用 workflow.* 失败（见 wlangHostParamWalkFixed）；v1 部分已检查")
	}
	v2 := fn(t, levelV2)
	if v2 != v1 {
		t.Errorf("v2 = %s, v1 = %s（宿主边界的结果必须相同）", v2, v1)
	}
}

const boxedReturnSrc = `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

type Out struct {
	V any
	L []any
	M map[string]any
}

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	return map[string]any{
		"list":   []any{"a", 2, 3.5, true, nil, map[string]any{"k": "v"}, []any{1, 2}},
		"m":      map[string]any{"x": []any{1, 2}, "y": map[string]any{"z": 1.5}},
		"echo":   input["k"],
		"nested": input["arr"],
	}, nil
}
`

// workflow return 一个含 []any、map[string]any 的 map：RunProgram 的返回值与 RecordToMap 要拆箱。
func TestV2BoxingWorkflowReturnMap(t *testing.T) {
	bothLevels(t, false, `{"echo":"v","list":["a",2,3.5,true,null,{"k":"v"},[1,2]],"m":{"x":[1,2],"y":{"z":1.5}},"nested":[1,{"a":2}]}`,
		func(t *testing.T, lang string) string {
			r := newLevelRun(t, boxedReturnSrc, lang)
			r.add(history.NewWorkflowStartedEvent(map[string]any{"k": "v", "arr": []any{1, map[string]any{"a": 2}}}, "", "", "", "", 0))
			return mustJSON(t, commandOfType(t, r.task(), history.CmdCompleteWorkflow).Output)
		})
}

const boxedRecordSrc = `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

type Out struct {
	V any
	L []any
	M map[string]any
}

func W(ctx workflow.Context, input map[string]any) (Out, error) {
	return Out{V: []any{1, "a"}, L: []any{map[string]any{"k": 2}, "s"}, M: map[string]any{"l": []any{true}}}, nil
}
`

// 返回 struct，any 字段与 any 容器里的 record 字段经 registry 编码（EncodeJSONValueAt 展开装箱值）。
func TestV2BoxingWorkflowReturnRecordWithAnyFields(t *testing.T) {
	bothLevels(t, false, `{"L":[{"k":2},"s"],"M":{"l":[true]},"V":[1,"a"]}`, func(t *testing.T, lang string) string {
		r := newLevelRun(t, boxedRecordSrc, lang)
		r.add(history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0))
		return mustJSON(t, commandOfType(t, r.task(), history.CmdCompleteWorkflow).Output)
	})
}

const boxedQuerySrc = `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

func W(ctx workflow.Context, input map[string]any) error {
	items := []any{"a", 1}
	if err := workflow.SetQueryHandler(ctx, "q", func(ctx workflow.Context, in map[string]any) map[string]any {
		return map[string]any{"items": items, "in": in["x"], "m": map[string]any{"k": []any{1.5, "z"}}}
	}); err != nil {
		return err
	}
	var stop map[string]any
	return workflow.WaitSignal(ctx, "stop").Get(ctx, &stop)
}
`

// query handler 返回含 any 容器的 map：closureOutputMap 与 RecordToMap 要拆箱。
func TestV2BoxingQueryHandlerOutput(t *testing.T) {
	bothLevels(t, true, `{"in":[1,"s"],"items":["a",1],"m":{"k":[1.5,"z"]}}`, func(t *testing.T, lang string) string {
		r := newLevelRun(t, boxedQuerySrc, lang)
		r.add(history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0))
		r.task()
		got, failed, message := QueryEvaluator{}.EvaluateQuery(context.Background(), r.wf, r.events, "q", map[string]any{"x": []any{1, "s"}})
		if failed {
			t.Fatalf("query failed: %s", message)
		}
		return mustJSON(t, got)
	})
}

const boxedUpdateSrc = `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

func W(ctx workflow.Context, input map[string]any) error {
	if err := workflow.SetUpdateHandler(ctx, "u", func(ctx workflow.Context, arg map[string]any) (map[string]any, error) {
		return map[string]any{"list": []any{arg["a"], "x", 2}, "m": map[string]any{"k": arg["b"]}}, nil
	}); err != nil {
		return err
	}
	var stop map[string]any
	return workflow.WaitSignal(ctx, "stop").Get(ctx, &stop)
}
`

// update handler 的参数含 any 容器（载荷解码按 descriptor 级别），返回装箱 map（结果经 EncodeUpdatePayloadValueAt 编码）。
func TestV2BoxingUpdateHandlerArgumentAndResult(t *testing.T) {
	bothLevels(t, true, `{"list":[[1,2],"x",2],"m":{"k":{"n":[true]}}}`, func(t *testing.T, lang string) string {
		r := newLevelRun(t, boxedUpdateSrc, lang)
		r.add(history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0))
		r.task()
		arg, err := protocol.NewJSONPayload(map[string]any{"a": []any{1, 2}, "b": map[string]any{"n": []any{true}}})
		if err != nil {
			t.Fatal(err)
		}
		r.add(acceptedArgsEvent(0, "u", "u-1", protocol.Payloads{arg}))
		complete := commandOfType(t, r.task(), history.CmdCompleteWorkflowUpdate)
		if complete.UpdateOutcome.Failure != nil {
			t.Fatalf("update failed: %+v", complete.UpdateOutcome.Failure)
		}
		var out map[string]any
		if err := complete.UpdateOutcome.Success.Decode(&out); err != nil {
			t.Fatal(err)
		}
		return mustJSON(t, out)
	})
}

const boxedSelectorSrc = `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	var got map[string]any
	sel := workflow.NewSelector(ctx)
	sel.AddSignalFuture(ctx, workflow.WaitSignal(ctx, "go"), func(f workflow.SignalFuture) {
		_ = f.Get(ctx, &got)
	})
	sel.Select(ctx)
	items := []any{}
	items = append(items, got["a"], 7, map[string]any{"k": got["b"]})
	if err := workflow.Await(ctx, func() bool { return len(items) == 3 }); err != nil {
		return nil, err
	}
	return map[string]any{"items": items, "got": got}, nil
}
`

// selector 回调里 Get 出含 any 容器的 Signal 载荷，再放进 []any、map[string]any；Await 的条件闭包返回 bool。
func TestV2BoxingSelectorCallbackAndAwait(t *testing.T) {
	bothLevels(t, true, `{"got":{"a":[1,{"q":2}],"b":"s"},"items":[[1,{"q":2}],7,{"k":"s"}]}`, func(t *testing.T, lang string) string {
		r := newLevelRun(t, boxedSelectorSrc, lang)
		r.add(history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0))
		r.add(history.NewWorkflowSignaledEvent("go", map[string]any{"a": []any{1, map[string]any{"q": 2}}, "b": "s"}))
		return mustJSON(t, commandOfType(t, r.task(), history.CmdCompleteWorkflow).Output)
	})
}

const boxedSideEffectSrc = `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	var v map[string]any
	if err := workflow.SideEffect(ctx, func(ctx workflow.Context) map[string]any {
		return map[string]any{"l": []any{1, "x", map[string]any{"k": 2.5}}, "m": map[string]any{"n": []any{true}}}
	}).Get(ctx, &v); err != nil {
		return nil, err
	}
	return map[string]any{"v": v}, nil
}
`

// SideEffect 的闭包返回含 any 容器的 map：marker 里持久化的值与 Get 回来的值都要拆箱。
func TestV2BoxingSideEffectResult(t *testing.T) {
	bothLevels(t, true, `{"marker":{"value":{"l":[1,"x",{"k":2.5}],"m":{"n":[true]}}},"out":{"v":{"l":[1,"x",{"k":2.5}],"m":{"n":[true]}}}}`,
		func(t *testing.T, lang string) string {
			r := newLevelRun(t, boxedSideEffectSrc, lang)
			r.add(history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0))
			commands := r.task()
			marker := commandOfType(t, commands, history.CmdRecordMarker)
			out := commandOfType(t, commands, history.CmdCompleteWorkflow)
			return mustJSON(t, map[string]any{"marker": marker.Input, "out": out.Output})
		})
}

const boxedActivitySrc = `package flows

import (
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

func W(ctx workflow.Context, input map[string]any) error {
	list := []any{1, "a", map[string]any{"k": []any{true, 2.5}}}
	return workflow.ExecuteActivity(ctx, "act", map[string]any{"list": list, "m": map[string]any{"x": list[2]}}, workflow.ActivityOptions{StartToCloseTimeout: time.Minute}).Get(ctx, nil)
}
`

// ExecuteActivity 的 any 入参：registry 对宿主参数自动拆箱，mustRecordToMap 收到的是 v1 形态的载体。
func TestV2BoxingExecuteActivityInput(t *testing.T) {
	bothLevels(t, true, `{"list":[1,"a",{"k":[true,2.5]}],"m":{"x":{"k":[true,2.5]}}}`, func(t *testing.T, lang string) string {
		r := newLevelRun(t, boxedActivitySrc, lang)
		r.add(history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0))
		return mustJSON(t, commandOfType(t, r.task(), history.CmdScheduleActivity).Input)
	})
}
