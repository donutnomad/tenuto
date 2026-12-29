package bizprobe

import (
	"encoding/json"
	"github.com/donutnomad/tenuto/internal/bizprobe/semtest"
	"github.com/donutnomad/tenuto/internal/executor/interpreter"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/internal/jsonvalue"
	"github.com/donutnomad/tenuto/protocol/history"
)

// TestResultNullCollectionsDifferential：Activity 与子 Workflow 返回的结果里 null 的 slice、map 字段（Go 的
// encoding/json 把 nil slice、nil map 编码成 null）在解释器里与原生 Go 一样是 nil：len 为 0、range 不执行、
// 读 map 得到零值。冷重放与 sticky 会话两条路径的结果都与原生 Go 相同。结果解进 map[string]any 时 null 的键保留。
func TestResultNullCollectionsDifferential(t *testing.T) {
	t.Parallel()
	typed := func(raw string) string {
		var r DiffResult
		if err := json.Unmarshal([]byte(raw), &r); err != nil {
			t.Fatal(err)
		}
		return semtest.CanonicalJSON(summarizeResult(r))
	}
	untyped := func(raw string) string {
		var d map[string]any
		if err := json.Unmarshal([]byte(raw), &d); err != nil {
			t.Fatal(err)
		}
		return semtest.CanonicalJSON(summarizeRawResult(d))
	}
	mapped := func(raw string) string {
		var d map[string]any
		if err := json.Unmarshal([]byte(raw), &d); err != nil {
			t.Fatal(err)
		}
		return semtest.CanonicalJSON(summarizeMapNumbers(d))
	}
	mixed := func(raw string) string {
		var s DiffSnowflake
		var m map[string]any
		if err := json.Unmarshal([]byte(raw), &s); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(raw), &m); err != nil {
			t.Fatal(err)
		}
		return semtest.CanonicalJSON(summarizeMixedTargets(s, m))
	}
	nilResult, _ := json.Marshal(DiffResult{Inner: &DiffResult{}})
	for _, tc := range []struct {
		name   string
		result string
		native func(string) string
	}{
		{"DiffActivityResult", string(nilResult), typed},
		{"DiffActivityResult", `{"Tags": null, "Attrs": null, "Items": null}`, typed},
		{"DiffActivityResult", `{"Tags": ["a"], "Attrs": {"k": "v"}, "Items": [{"Name": "x", "Qty": 2}]}`, typed},
		{"DiffActivityResult", `{"Tags": [], "Attrs": {}}`, typed},
		{"DiffActivityResult", `{}`, typed},
		{"DiffChildResult", string(nilResult), typed},
		{"DiffChildResult", `{"Tags": ["a"], "Attrs": null}`, typed},
		{"DiffChildResult", `{"Attrs": {"k": "v"}, "Inner": {"Tags": null, "Attrs": {"x": "y"}}}`, typed},
		{"DiffActivityRawResult", `{"Tags": null, "Name": "a"}`, untyped},
		{"DiffActivityResult", `{"V": 1, "M": {"n": 1, "list": [2]}}`, typed},
		{"DiffActivityMixedTargets", `{"ID": 9007199254740993, "Name": "x"}`, mixed},
		{"DiffActivityMixedTargets", `{"ID": 18014398509481985, "Name": "y"}`, mixed},
		{"DiffActivityMapNumbers", `{"amount": 1, "list": [2], "nested": {"n": 3}}`, mapped},
		{"DiffActivityMapNumbers", `{"amount": 1.5, "list": []}`, mapped},
		{"DiffChildResult", `{"V": 2.5, "M": {"n": 1}}`, typed},
	} {
		result, err := generate(t, tc.name)
		if err != nil {
			t.Fatalf("%s: generate: %v", tc.name, err)
		}
		want := tc.native(tc.result)
		cold, sticky := runResultWorkflow(t, result, tc.result)
		if cold != want || sticky != want {
			t.Errorf("%s(%s): Go = %s, 冷重放 = %s, sticky = %s", tc.name, tc.result, want, cold, sticky)
		}
	}
}

// runResultWorkflow 执行一个调度一个 Activity 或子 Workflow 的 Workflow：第一个 Workflow Task 产出调度命令，结果
// （按存储读回 History 的方式解码：jsonvalue，整数是 int64）到达后第二个 Workflow Task 完成 Workflow。返回冷重放与 sticky
// 会话的结果。
func runResultWorkflow(t *testing.T, result sdkgen.Result, resultJSON string) (cold, sticky string) {
	t.Helper()
	output := decodeStored(t, resultJSON)
	return runTwoTasks(t, result, func(commands []history.Command) (committed, arrivals []history.Event) {
		if len(commands) != 1 {
			t.Fatalf("first workflow task: commands=%+v", commands)
		}
		// 调度事件是第一个命令事件，编号 5。
		switch command := commands[0]; command.Type {
		case history.CmdScheduleActivity:
			return []history.Event{history.NewActivityScheduledEvent(history.ActivityScheduledEvent{ActivityID: command.ActivityID, ActivityType: command.ActivityType})},
				[]history.Event{history.NewActivityCompletedEvent(history.ActivityCompletedEvent{ActivityID: command.ActivityID, ScheduledEventID: 5, Output: output})}
		case history.CmdStartChildWorkflow:
			return []history.Event{history.NewChildWorkflowStartedEvent(command.WorkflowType, command.ChildID, "child-run", "", nil)},
				[]history.Event{history.NewChildWorkflowCompletedEvent(command.ChildID, "child-run", 5, output)}
		}
		t.Fatalf("unexpected command %+v", commands[0])
		return nil, nil
	}, semtest.Outcome)
}

// TestUpdateArgumentAnyNumbersDifferential：Update 参数是结构体时，any 字段与 map[string]any 字段里的 JSON 数字
// 与 Go 的 encoding/json 一样是 float64。
func TestUpdateArgumentAnyNumbersDifferential(t *testing.T) {
	t.Parallel()
	result, err := generate(t, "DiffUpdateAny")
	if err != nil {
		t.Fatal(err)
	}
	for _, args := range []string{`{"V": 1, "M": {"n": 1}}`, `{"V": 1.5, "M": {"n": 2}}`, `{"V": "x"}`} {
		var in DiffInput
		if err := json.Unmarshal([]byte(args), &in); err != nil {
			t.Fatal(err)
		}
		want := semtest.CanonicalJSON(DiffOut{Sum: anyNumberFlags(in.V, in.M), Value: in.M})

		started := semtest.Event(1, history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0))
		if got := updateOutcome(interpreter.NewWorkflowExecutor(result.Workflow, []history.Event{started, semtest.Event(2, acceptedArgsEvent("probe", "u-1", args))}).Execute()); got != want {
			t.Errorf("update args %s: Go = %s, 解释器 = %s", args, want, got)
		}
	}
}

// TestMapPayloadNumbersDifferential：Signal 与 Update 参数直接解进 map[string]any 时，来自 JSON 的数字与 Go 的
// encoding/json 一样是 float64：`d["amount"].(float64)` 成立，`d["amount"] == 1` 为 false，再编码不变。
// 载荷按存储读回 History 的方式（jsonvalue，整数是 int64）进入解释器。
func TestMapPayloadNumbersDifferential(t *testing.T) {
	t.Parallel()
	generate := func(name string) sdkgen.Result {
		result, err := generate(t, name)
		if err != nil {
			t.Fatalf("%s: generate: %v", name, err)
		}
		return result
	}
	signalFlow, updateFlow := generate("DiffSignalNumbers"), generate("DiffUpdateMapNumbers")
	for _, payload := range []string{
		`{"amount": 1, "list": [2, "x"], "nested": {"n": 3}}`,
		`{"amount": 1.5}`,
		`{"amount": 9007199254740993}`,
	} {
		var native map[string]any
		if err := json.Unmarshal([]byte(payload), &native); err != nil {
			t.Fatal(err)
		}
		want := semtest.CanonicalJSON(summarizeMapNumbers(native))
		var stored map[string]any
		if err := jsonvalue.Unmarshal([]byte(payload), &stored); err != nil {
			t.Fatal(err)
		}

		events := []history.Event{
			semtest.Event(1, history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0)),
			semtest.Event(2, history.NewWorkflowTaskScheduledEvent(0)),
			semtest.Event(3, history.NewWorkflowTaskStartedEvent(2, "worker", "build", 0)),
			semtest.Event(4, history.NewWorkflowTaskCompletedEvent(2, "worker")),
			semtest.Event(5, history.NewWorkflowSignaledEvent("pay", stored)),
			semtest.Event(6, history.NewWorkflowTaskScheduledEvent(0)),
			semtest.Event(7, history.NewWorkflowTaskStartedEvent(6, "worker", "build", 0)),
		}
		commands, err := interpreter.NewWorkflowExecutor(signalFlow.Workflow, events).Execute()
		if got := semtest.Outcome(commands, err); got != want {
			t.Errorf("signal %s: Go = %s, 解释器 = %s", payload, want, got)
		}

		if got := updateOutcome(interpreter.NewWorkflowExecutor(updateFlow.Workflow, []history.Event{events[0], semtest.Event(2, acceptedArgsEvent("probe", "u-1", payload))}).Execute()); got != want {
			t.Errorf("update %s: Go = %s, 解释器 = %s", payload, want, got)
		}
	}
}

// TestSignalNestedPayloadDifferential：Signal 载荷里的嵌套数组与嵌套对象按 x.([]any)、x.(map[string]any) 与
// type switch 读取，结果与 Go 相同。
func TestSignalNestedPayloadDifferential(t *testing.T) {
	t.Parallel()
	result, err := generate(t, "DiffSignalNested")
	if err != nil {
		t.Fatal(err)
	}
	for _, payload := range []string{
		`{"items": [{"name": "a"}, {"name": "b"}, [1, 2, 3], "s", 2, null], "meta": {"n": 3}}`,
		`{"items": {"name": "a"}, "meta": [1, 2]}`,
		`{"items": [], "meta": {}}`,
	} {
		var native map[string]any
		if err := json.Unmarshal([]byte(payload), &native); err != nil {
			t.Fatal(err)
		}
		want := semtest.CanonicalJSON(summarizeNested(native))
		var stored map[string]any
		if err := jsonvalue.Unmarshal([]byte(payload), &stored); err != nil {
			t.Fatal(err)
		}
		events := []history.Event{
			semtest.Event(1, history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0)),
			semtest.Event(2, history.NewWorkflowTaskScheduledEvent(0)),
			semtest.Event(3, history.NewWorkflowTaskStartedEvent(2, "worker", "build", 0)),
			semtest.Event(4, history.NewWorkflowTaskCompletedEvent(2, "worker")),
			semtest.Event(5, history.NewWorkflowSignaledEvent("order", stored)),
			semtest.Event(6, history.NewWorkflowTaskScheduledEvent(0)),
			semtest.Event(7, history.NewWorkflowTaskStartedEvent(6, "worker", "build", 0)),
		}
		commands, err := interpreter.NewWorkflowExecutor(result.Workflow, events).Execute()
		if got := semtest.Outcome(commands, err); got != want {
			t.Errorf("signal %s: Go = %s, 解释器 = %s", payload, want, got)
		}
	}
}
