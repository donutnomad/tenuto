package interpreter

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/internal/executor"
	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/wlang/capability"
	wlregistry "github.com/donutnomad/wlang/registry"
	"github.com/donutnomad/wlang/types"
)

// jsonCarrierConfigs 按语义级别生成 testdata/jsoncarrier/flows；生成会切换工作目录，只做一次。
var jsonCarrierConfigs = sync.OnceValues(func() (map[string]*program.WorkflowConfig, error) {
	plan, err := sdkgen.Scan("testdata/jsoncarrier/flows")
	if err != nil {
		return nil, err
	}
	result, err := sdkgen.Generate(plan)
	if err != nil {
		return nil, err
	}
	configs := map[string]*program.WorkflowConfig{}
	for _, config := range result.Workflows {
		configs[config.Type] = config
	}
	return configs, nil
})

func jsonCarrierConfig(t *testing.T, workflowType string) *program.WorkflowConfig {
	t.Helper()
	configs, err := jsonCarrierConfigs()
	if err != nil || configs[workflowType] == nil {
		t.Fatalf("generate %s: %v", workflowType, err)
	}
	return configs[workflowType]
}

// startJSONCarrier 跑首个 Workflow Task。
func startJSONCarrier(t *testing.T, workflowType string, input map[string]any) *historySim {
	t.Helper()
	s := &historySim{t: t, wf: jsonCarrierConfig(t, workflowType)}
	s.add(history.NewWorkflowStartedEvent(input, "", "", "", "", 0))
	s.wft(true)
	return s
}

// decide 跑一个 Workflow Task，返回命令与让它失败的错误。
func (s *historySim) decide() ([]history.Command, error) {
	s.add(history.Event{WorkflowTaskScheduled: &history.WorkflowTaskScheduledEvent{}})
	s.add(history.NewWorkflowTaskStartedEvent(int64(len(s.events)), "w", "b", 0))
	return NewWorkflowExecutor(s.wf, s.events).Execute()
}

func (s *historySim) lastActivityID() string {
	for i := len(s.events) - 1; i >= 0; i-- {
		if e := s.events[i].ActivityScheduled; e != nil {
			return e.ActivityID
		}
	}
	s.t.Fatal("no activity was scheduled")
	return ""
}

func (s *historySim) completeWith(output map[string]any) {
	id := s.lastActivityID()
	s.add(history.NewActivityCompletedEvent(history.ActivityCompletedEvent{ActivityID: id, ScheduledEventID: s.scheduled(id), Output: output}))
}

// wantDataFailure 要求坏载荷让 Run 失败，而不是让 Workflow Task 反复失败。
func wantDataFailure(t *testing.T, commands []history.Command, err error, text string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), "decode ") || !strings.Contains(err.Error(), text) {
		t.Fatalf("commands %s, error %v; want a decode error about %q", formatCommands(commands), err, text)
	}
	if cause := executor.WorkflowTaskBlockedCause(err); cause != "" {
		t.Fatalf("the Workflow Task is blocked (%s): %v", cause, err)
	}
}

func wantCompleted(t *testing.T, commands []history.Command, err error, texts ...string) {
	t.Helper()
	got := formatCommands(commands)
	if err != nil || !strings.Contains(got, "CompleteWorkflow") {
		t.Fatalf("commands %s, error %v; want a completed Workflow", got, err)
	}
	for _, text := range texts {
		if !strings.Contains(got, text) {
			t.Fatalf("commands %s; want %q", got, text)
		}
	}
}

func TestBadActivityResultIsGetError(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		output map[string]any
		want   []string
	}{
		"decimal":      {map[string]any{"d": "abc"}, []string{"decimal.Decimal", `"kept":"0"`}},
		"big":          {map[string]any{"b": "12"}, []string{"big.Int", `"kept":"0"`}},
		"valid":        {map[string]any{"d": "1.50", "b": 7}, []string{`"sum":"3"`}},
		"over limit":   {map[string]any{"d": "1e20000"}, nil},
		"long garbage": {map[string]any{"d": strings.Repeat("1", 20000) + "x"}, []string{"decimal.Decimal"}},
	} {
		t.Run(name, func(t *testing.T) {
			s := startJSONCarrier(t, "activity", map[string]any{})
			s.completeWith(tc.output)
			commands, err := s.decide()
			if tc.want == nil {
				// 超限的值只看写法，到调用方法时才拒绝。
				if err == nil || !strings.Contains(err.Error(), "exponent beyond") {
					t.Fatalf("commands %s, error %v", formatCommands(commands), err)
				}
				return
			}
			wantCompleted(t, commands, err, tc.want...)
		})
	}
}

// 只传递不运算的值同样核对：核对不能取决于 Program 调不调用方法。
func TestBadPayloadFailsWithoutMethodCall(t *testing.T) {
	t.Parallel()
	s := &historySim{t: t, wf: jsonCarrierConfig(t, "pass")}
	s.add(history.NewWorkflowStartedEvent(map[string]any{"d": "abc"}, "", "", "", "", 0))
	commands, err := s.decide()
	wantDataFailure(t, commands, err, "decimal.Decimal")
}

func TestBadChildResultIsGetError(t *testing.T) {
	t.Parallel()
	s := startJSONCarrier(t, "child", map[string]any{})
	var child string
	for _, e := range s.events {
		if started := e.ChildWorkflowStarted; started != nil {
			child = started.ChildID
		}
	}
	s.add(history.NewChildWorkflowCompletedEvent(child, "run-"+child, 0, map[string]any{"d": true}))
	commands, err := s.decide()
	wantCompleted(t, commands, err, "decimal.Decimal")
}

func TestBadSignalFailsRun(t *testing.T) {
	t.Parallel()
	s := startJSONCarrier(t, "signal", map[string]any{})
	s.add(history.NewWorkflowSignaledEvent("s", map[string]any{"b": 1.5}))
	commands, err := s.decide()
	wantDataFailure(t, commands, err, "big.Int")
}

func TestBadUpdateArgumentFailsUpdate(t *testing.T) {
	t.Parallel()
	s := startJSONCarrier(t, "update", map[string]any{})
	payload, err := protocol.NewJSONPayload(map[string]any{"d": "abc"})
	if err != nil {
		t.Fatal(err)
	}
	s.add(history.NewWorkflowUpdateAcceptedEvent("u", "u1", protocol.Payloads{payload}))
	commands, err := s.decide()
	if got := formatCommands(commands); err != nil || !strings.Contains(got, "DataConversionError") || !strings.Contains(got, "decimal.Decimal") {
		t.Fatalf("commands %s, error %v", got, err)
	}
}

func TestWholeJSONResult(t *testing.T) {
	t.Parallel()
	s := startJSONCarrier(t, "whole", map[string]any{"n": "kept"})
	last := s.events[len(s.events)-1].WorkflowCompleted
	if last == nil || last.Output["n"] != "kept" {
		t.Fatalf("events %+v", s.events)
	}
}

func TestBadErrorDetailIsError(t *testing.T) {
	t.Parallel()
	s := startJSONCarrier(t, "detail", map[string]any{})
	last := s.events[len(s.events)-1].WorkflowCompleted
	if last == nil || !strings.Contains(fmt.Sprint(last.Output["err"]), "decimal.Decimal") {
		t.Fatalf("events %+v", s.events)
	}
}

func TestMutableSideEffectComparesJSONValues(t *testing.T) {
	t.Parallel()
	s := startJSONCarrier(t, "mutable", map[string]any{})
	last := s.events[len(s.events)-1].WorkflowCompleted
	markers := 0
	for _, e := range s.events {
		if e.MarkerRecorded != nil {
			markers++
		}
	}
	if last == nil || last.Output["d"] != "14" || markers != 1 {
		t.Fatalf("markers %d, events %+v", markers, s.events)
	}
}

func TestChannelKeepsJSONValues(t *testing.T) {
	t.Parallel()
	s := startJSONCarrier(t, "channel", map[string]any{})
	last := s.events[len(s.events)-1].WorkflowCompleted
	if last == nil || last.Output["sum"] != "9" {
		t.Fatalf("events %+v", s.events)
	}
}

// 只返回数据的 Workflow 走 executeWLang 里按载体类型分派的分支。
func TestSingleJSONResult(t *testing.T) {
	t.Parallel()
	result, err := sdkgen.GenerateFromSource([]byte(`package flows

import "github.com/donutnomad/tenuto/sdk/workflow"

type Box struct{ n int }

func (b Box) MarshalJSON() ([]byte, error)     { panic("never called") }
func (b *Box) UnmarshalJSON(data []byte) error { panic("never called") }

func W(ctx workflow.Context, in Box) Box { return in }
`), sdkgen.Options{WorkflowType: "single", FuncName: "W", Filename: "w.go"})
	if err != nil {
		t.Fatal(err)
	}
	s := &historySim{t: t, wf: result.Workflow}
	s.add(history.NewWorkflowStartedEvent(map[string]any{"n": "kept"}, "", "", "", "", 0))
	commands, err := s.decide()
	wantCompleted(t, commands, err, `"n":"kept"`)
}

func TestIsNilOfJSONCarrier(t *testing.T) {
	t.Parallel()
	api := &runtimeWorkflowAPI{}
	if !api.IsNil(types.NewValue("p.T", types.JSON{})) {
		t.Error("unset json value is not nil")
	}
	for name, j := range map[string]types.JSON{"text": types.JSONText(json.RawMessage(`null`)), "go value": types.JSONGoValue(1)} {
		if api.IsNil(types.NewValue("p.T", j)) {
			t.Errorf("%s is nil", name)
		}
	}
}

// 程序内 channel 把载体原样交给变量：编码会丢掉持有的 Go 值，没有 JSON 写法的值还会失败。
func TestChannelStoreMovesCarrier(t *testing.T) {
	t.Parallel()
	held := types.JSONGoValue(make(chan int))
	var slot types.OutTarget
	channelHandle{}.store(&slot, held)
	got, moved := slot.Moved()
	// types.JSON 不可比较，按持有的值比。
	j, ok := got.(types.JSON)
	if v, _ := j.GoValue(); !moved || !ok || v == nil {
		t.Fatalf("stored %#v, moved %v", got, moved)
	}
}

func TestJSONValueAtPersistenceBoundary(t *testing.T) {
	t.Parallel()
	reg := wlregistry.New()
	level := capability.V1
	if err := reg.BindDescriptorsAt(level, map[string]types.TypeDescriptor{
		"p.T": {ID: "p.T", LanguageName: "p.T", Kind: types.TypeKindAlias, Underlying: types.TJSON},
	}); err != nil {
		t.Fatal(err)
	}
	text := func(s string) types.JSON { return types.JSONText(json.RawMessage(s)) }
	// 整个值：对象按成员发出，null 与 nil 指针相同，其他形状不能换一个发出。
	if out, err := RecordToMap(level, reg, text(`{"a":9007199254740993}`)); err != nil || fmt.Sprint(out["a"]) != "9007199254740993" {
		t.Errorf("object: %v %v", out, err)
	}
	if out, err := RecordToMap(level, reg, text(`null`)); err != nil || out != nil {
		t.Errorf("null: %v %v", out, err)
	}
	if _, err := RecordToMap(level, reg, text(`"5"`)); err == nil || !strings.Contains(err.Error(), "JSON object") {
		t.Errorf("string: %v", err)
	}
	// 元素：没赋值与没有 JSON 写法的值都要报错，不能写成 null。
	for name, v := range map[string]types.JSON{"unset": {}, "no JSON form": types.JSONGoValue(make(chan int))} {
		if _, err := encodeHostPayload(level, reg, []any{v}); err == nil {
			t.Errorf("%s: encoded", name)
		}
	}
}
