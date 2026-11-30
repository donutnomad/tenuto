package bizprobe

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/internal/executor/interpreter"
	"github.com/donutnomad/tenuto/internal/jsonvalue"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
)

// TestNamedBasicTypesInResults：Activity 与子 Workflow 的结果解进结构体，具名字符串、具名整数字段与常量比较、
// switch、有序比较的分支与 Go 相同。
func TestNamedBasicTypesInResults(t *testing.T) {
	for _, name := range []string{"SemActivityStatusBranch", "SemChildStatusBranch"} {
		result := mustGenerate(t, name)
		for _, payload := range []string{`{"Status": "paid"}`, `{"Status": "paid", "Prio": 2}`, `{"Status": "pending"}`, `{"Status": "void"}`, `{}`, `{"Status": null}`} {
			want := canonicalJSON(t, SemOut{Text: nativeRoute(t, payload)})
			cold, sticky := runResultWorkflow(t, result, payload)
			if cold != want || sticky != want {
				t.Errorf("%s 结果 %s：Go = %s，冷重放 = %s，sticky = %s", name, payload, want, cold, sticky)
			}
		}
	}
}

// TestNamedBasicTypesInSignal：Signal 解进结构体，具名类型字段的分支与 Go 相同。
func TestNamedBasicTypesInSignal(t *testing.T) {
	result := mustGenerate(t, "SemSignalStatusBranch")
	for _, payload := range []string{`{"Status": "paid", "Prio": 2}`, `{"Status": "pending"}`, `{}`} {
		want := canonicalJSON(t, SemOut{Text: nativeRoute(t, payload)})
		var signal map[string]any
		if err := jsonvalue.Unmarshal([]byte(payload), &signal); err != nil {
			t.Fatal(err)
		}
		cold, sticky := runSecondTask(t, result, []history.Event{history.NewWorkflowSignaledEvent("task", signal)}, func(commands []history.Command, err error) string {
			return terminalOutcome(t, commands, err)
		})
		if cold != want || sticky != want {
			t.Errorf("Signal %s：Go = %s，冷重放 = %s，sticky = %s", payload, want, cold, sticky)
		}
	}
}

// TestNamedBasicTypesInUpdate：Update 参数解进结构体，具名类型字段的分支与具名整数的算术与 Go 相同。
func TestNamedBasicTypesInUpdate(t *testing.T) {
	result := mustGenerate(t, "SemUpdateStatusBranch")
	for _, payload := range []string{`{"Status": "paid", "Prio": 2}`, `{"Status": "paid", "Prio": 1}`, `{"Status": "pending"}`, `{"Status": null}`} {
		var task SemTask
		if err := json.Unmarshal([]byte(payload), &task); err != nil {
			t.Fatal(err)
		}
		want := canonicalJSON(t, SemOut{Text: semRoute(task.Status, task.Prio), Count: int(task.Prio) + 1})
		accepted := acceptedArgsEvent(0, "route", "u-1", protocol.Payloads{{Encoding: protocol.PayloadEncodingJSONPlainV1, Data: []byte(payload)}})
		cold, sticky := runSecondTask(t, result, []history.Event{accepted}, func(commands []history.Command, err error) string {
			if err != nil {
				return "execute: " + err.Error()
			}
			completes := findUpdateCompletes(commands)
			if len(completes) != 1 {
				return "no update completion"
			}
			return canonicalJSON(t, updateOutcomeOutput(t, completes[0]))
		})
		if cold != want || sticky != want {
			t.Errorf("Update %s：Go = %s，冷重放 = %s，sticky = %s", payload, want, cold, sticky)
		}
	}
}

func nativeRoute(t *testing.T, payload string) string {
	t.Helper()
	var task SemTask
	if err := json.Unmarshal([]byte(payload), &task); err != nil {
		t.Fatal(err)
	}
	return semRoute(task.Status, task.Prio)
}

// runSecondTask 执行在第一个 Workflow Task 里阻塞、由 arrivals（Signal、Update 等外部事件）唤醒的 Workflow：
// arrivals 之后是第二个 Workflow Task。返回第二个 Workflow Task 在冷重放与 sticky 会话上经 outcome 得到的结果。
func runSecondTask(t *testing.T, result sdkgen.Result, arrivals []history.Event, outcome func([]history.Command, error) string) (cold, sticky string) {
	t.Helper()
	first := firstWorkflowTask(map[string]any{})
	if _, err := interpreter.NewWorkflowExecutor(result.Workflow, first).Execute(); err != nil {
		t.Fatalf("first workflow task: %v", err)
	}
	completed := []history.Event{executionSessionEvent(4, history.NewWorkflowTaskCompletedEvent(2, "worker"))}
	var second []history.Event
	for _, event := range arrivals {
		second = append(second, executionSessionEvent(int64(5+len(second)), event))
	}
	scheduled := int64(5 + len(second))
	second = append(second,
		executionSessionEvent(scheduled, history.NewWorkflowTaskScheduledEvent(0)),
		executionSessionEvent(scheduled+1, history.NewWorkflowTaskStartedEvent(scheduled, "worker", "build", 0)))

	all := append(append(append([]history.Event(nil), first...), completed...), second...)
	cold = outcome(interpreter.NewWorkflowExecutor(result.Workflow, all).Execute())

	session := interpreter.NewExecutionSession(context.Background(), result.Workflow, 1)
	defer session.Close()
	if _, err := session.Restore(context.Background(), interpreter.NewSliceHistoryIterator(nil)); err != nil {
		t.Fatal(err)
	}
	activation, err := session.Activate(context.Background(), history.WorkflowActivation{ActivationID: "first", ExecutionGeneration: 1, Events: first, ThroughEventID: 3})
	if err != nil {
		t.Fatal(err)
	}
	if err := session.Commit(history.WorkflowTaskCompletionAck{
		Accepted: true, CommittedThroughEventID: 4, CommittedEvents: completed,
		ActivationID: activation.ActivationID, CommandDigest: activation.CommandDigest, ExecutionGeneration: 1,
	}); err != nil {
		t.Fatal(err)
	}
	activation, err = session.Activate(context.Background(), history.WorkflowActivation{ActivationID: "second", ExecutionGeneration: 1, Events: second, ThroughEventID: scheduled + 1})
	sticky = outcome(activation.Commands, err)
	return cold, sticky
}

const sideEffectMapSrc = `package flows

import (
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type Out struct {
	Flags int
	Kind  string
}

func W(ctx workflow.Context, input map[string]any) (Out, error) {
	var v map[string]any
	if err := workflow.SideEffect(ctx, func(ctx workflow.Context) map[string]any {
		return map[string]any{"ratio": 1.0, "n": 2}
	}).Get(ctx, &v); err != nil {
		return Out{}, err
	}
	flags := 0
	if v["ratio"] == 1.0 {
		flags += 1
	}
	if v["n"] == 2.0 {
		flags += 10
	}
	if v["n"] == 2 {
		flags += 100
	}
	kind := "other"
	switch v["n"].(type) {
	case float64:
		kind = "float64"
	case int:
		kind = "int"
	case int64:
		kind = "int64"
	}
	if err := workflow.Sleep(ctx, time.Second); err != nil {
		return Out{}, err
	}
	return Out{Flags: flags, Kind: kind}, nil
}
`

// TestSideEffectMapValueLiveMatchesReplay：SideEffect 的值 Get 进 map[string]any 时，sticky（live 执行闭包）与
// 冷重放（读回持久化后的 marker）都与 Go 一样得到 float64（Temporal SDK 语义：值经 JSON 编码后由 Get 解码）。
func TestSideEffectMapValueLiveMatchesReplay(t *testing.T) {
	result, err := sdkgen.GenerateFromSource([]byte(sideEffectMapSrc), sdkgen.Options{WorkflowType: "W", FuncName: "W", Filename: "flows.go"})
	if err != nil {
		t.Fatal(err)
	}
	first := firstWorkflowTask(map[string]any{})
	commands, err := interpreter.NewWorkflowExecutor(result.Workflow, first).Execute()
	if err != nil {
		t.Fatal(err)
	}
	var marker, timer history.Command
	for _, c := range commands {
		switch c.Type {
		case history.CmdRecordMarker:
			marker = c
		case history.CmdScheduleTimer:
			timer = c
		}
	}
	// 持久化后读回：marker 的值按存储的方式（JSON → jsonvalue）解码。
	encoded, _ := json.Marshal(marker.Input)
	var stored map[string]any
	if err := jsonvalue.Unmarshal(encoded, &stored); err != nil {
		t.Fatal(err)
	}
	all := append(append([]history.Event(nil), first...),
		executionSessionEvent(4, history.NewWorkflowTaskCompletedEvent(2, "worker")),
		executionSessionEvent(5, history.NewMarkerRecordedEvent(marker.MarkerName, marker.MarkerID, stored)),
		executionSessionEvent(6, history.NewTimerScheduledEvent(timer.TimerID, map[string]any{"delay_ns": int64(timer.Delay)}, timer.Delay.Milliseconds())),
		executionSessionEvent(7, history.NewTimerFiredEvent(timer.TimerID, 6)),
		executionSessionEvent(8, history.NewWorkflowTaskScheduledEvent(0)),
		executionSessionEvent(9, history.NewWorkflowTaskStartedEvent(8, "worker", "build", 0)),
	)
	coldCommands, err := interpreter.NewWorkflowExecutor(result.Workflow, all).Execute()
	cold := terminalOutcome(t, coldCommands, err)

	session := interpreter.NewExecutionSession(context.Background(), result.Workflow, 1)
	defer session.Close()
	if _, err := session.Restore(context.Background(), interpreter.NewSliceHistoryIterator(nil)); err != nil {
		t.Fatal(err)
	}
	activation, err := session.Activate(context.Background(), history.WorkflowActivation{ActivationID: "first", ExecutionGeneration: 1, Events: first, ThroughEventID: 3})
	if err != nil {
		t.Fatal(err)
	}
	if err := session.Commit(history.WorkflowTaskCompletionAck{
		Accepted: true, CommittedThroughEventID: 6, CommittedEvents: all[3:6],
		ActivationID: activation.ActivationID, CommandDigest: activation.CommandDigest, ExecutionGeneration: 1,
	}); err != nil {
		t.Fatal(err)
	}
	activation, err = session.Activate(context.Background(), history.WorkflowActivation{ActivationID: "second", ExecutionGeneration: 1, Events: all[6:], ThroughEventID: 9})
	sticky := terminalOutcome(t, activation.Commands, err)
	want := canonicalJSON(t, map[string]any{"Flags": 11, "Kind": "float64"})
	if cold != sticky || cold != want {
		t.Errorf("Go = %s\n  sticky（live 执行闭包）= %s\n  冷重放（读回 marker）= %s", want, sticky, cold)
	}
}
