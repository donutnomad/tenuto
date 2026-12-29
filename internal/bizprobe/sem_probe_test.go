package bizprobe

import (
	"context"
	"encoding/json"
	"github.com/donutnomad/tenuto/internal/bizprobe/semtest"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/internal/executor/interpreter"
	"github.com/donutnomad/tenuto/internal/jsonvalue"
	"github.com/donutnomad/tenuto/protocol/history"
)

// TestNamedBasicTypesInResults：Activity 与子 Workflow 的结果解进结构体，具名字符串、具名整数字段与常量比较、
// switch、有序比较的分支与 Go 相同。
func TestNamedBasicTypesInResults(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"SemActivityStatusBranch", "SemChildStatusBranch"} {
		result := mustGenerate(t, name)
		for _, payload := range []string{`{"Status": "paid"}`, `{"Status": "paid", "Prio": 2}`, `{"Status": "pending"}`, `{"Status": "void"}`, `{}`, `{"Status": null}`} {
			want := semtest.CanonicalJSON(SemOut{Text: nativeRoute(t, payload)})
			cold, sticky := runResultWorkflow(t, result, payload)
			if cold != want || sticky != want {
				t.Errorf("%s 结果 %s：Go = %s，冷重放 = %s，sticky = %s", name, payload, want, cold, sticky)
			}
		}
	}
}

// TestNamedBasicTypesInSignal：Signal 解进结构体，具名类型字段的分支与 Go 相同。
func TestNamedBasicTypesInSignal(t *testing.T) {
	t.Parallel()
	result := mustGenerate(t, "SemSignalStatusBranch")
	for _, payload := range []string{`{"Status": "paid", "Prio": 2}`, `{"Status": "pending"}`, `{}`} {
		want := semtest.CanonicalJSON(SemOut{Text: nativeRoute(t, payload)})
		cold, sticky := runTwoTasks(t, result, arrive(history.NewWorkflowSignaledEvent("task", decodeStored(t, payload))), semtest.Outcome)
		if cold != want || sticky != want {
			t.Errorf("Signal %s：Go = %s，冷重放 = %s，sticky = %s", payload, want, cold, sticky)
		}
	}
}

// TestNamedBasicTypesInUpdate：Update 参数解进结构体，具名类型字段的分支与具名整数的算术与 Go 相同。
func TestNamedBasicTypesInUpdate(t *testing.T) {
	t.Parallel()
	result := mustGenerate(t, "SemUpdateStatusBranch")
	for _, payload := range []string{`{"Status": "paid", "Prio": 2}`, `{"Status": "paid", "Prio": 1}`, `{"Status": "pending"}`, `{"Status": null}`} {
		var task SemTask
		if err := json.Unmarshal([]byte(payload), &task); err != nil {
			t.Fatal(err)
		}
		want := semtest.CanonicalJSON(SemOut{Text: semRoute(task.Status, task.Prio), Count: int(task.Prio) + 1})
		cold, sticky := runTwoTasks(t, result, arrive(acceptedArgsEvent("route", "u-1", payload)), updateOutcome)
		if cold != want || sticky != want {
			t.Errorf("Update %s：Go = %s，冷重放 = %s，sticky = %s", payload, want, cold, sticky)
		}
	}
}

// TestUpdateHandlerErrorClassification：Update handler 里生成器接受、运行期报出的 E_TYPE 让 Workflow Task 以
// workflow_panic 失败（Run Blocked），不产生 Update 完成命令；参数解码失败是数据错误，Update 以 DataConversionError 失败、
// Workflow Task 正常完成。冷重放与 sticky 两条路径相同。
func TestUpdateHandlerErrorClassification(t *testing.T) {
	t.Parallel()
	result := mustGenerate(t, "SemUpdateDerefPointer")
	for _, tc := range []struct{ args, wantPrefix string }{
		{`{"N": 3}`, "defect: E_TYPE"},
		{`{"N": "x"}`, "failure DataConversionError: decode update argument 1"},
	} {
		cold, sticky := runTwoTasks(t, result, arrive(acceptedArgsEvent("deref", "u-1", tc.args)), updateOutcome)
		if !strings.HasPrefix(cold, tc.wantPrefix) || !strings.HasPrefix(sticky, tc.wantPrefix) {
			t.Errorf("Update %s：冷重放 = %s，sticky = %s，want prefix %q", tc.args, cold, sticky, tc.wantPrefix)
		}
	}
}

// TestActivityResultDecodeErrorFailsRun：Activity 结果解不进 Get 目标的声明类型（Prio 是 int）是数据错误，Run 失败。
func TestActivityResultDecodeErrorFailsRun(t *testing.T) {
	t.Parallel()
	cold, sticky := runResultWorkflow(t, mustGenerate(t, "SemActivityStatusBranch"), `{"Status": "paid", "Prio": "high"}`)
	for _, got := range []string{cold, sticky} {
		if !strings.HasPrefix(got, "run-failed: ") || !strings.Contains(got, "decode ") {
			t.Errorf("冷重放 = %s，sticky = %s，want run-failed payload decode error", cold, sticky)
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
	t.Parallel()
	result, err := sdkgen.GenerateFromSource([]byte(sideEffectMapSrc), sdkgen.Options{WorkflowType: "W", FuncName: "W", Filename: "flows.go"})
	if err != nil {
		t.Fatal(err)
	}
	first := semtest.FirstWorkflowTask(map[string]any{})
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
		semtest.Event(4, history.NewWorkflowTaskCompletedEvent(2, "worker")),
		semtest.Event(5, history.NewMarkerRecordedEvent(marker.MarkerName, marker.MarkerID, stored)),
		semtest.Event(6, history.NewTimerScheduledEvent(timer.TimerID, map[string]any{"delay_ns": int64(timer.Delay)}, timer.Delay.Milliseconds())),
		semtest.Event(7, history.NewTimerFiredEvent(timer.TimerID, 6)),
		semtest.Event(8, history.NewWorkflowTaskScheduledEvent(0)),
		semtest.Event(9, history.NewWorkflowTaskStartedEvent(8, "worker", "build", 0)),
	)
	coldCommands, err := interpreter.NewWorkflowExecutor(result.Workflow, all).Execute()
	cold := semtest.Outcome(coldCommands, err)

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
	sticky := semtest.Outcome(activation.Commands, err)
	want := semtest.CanonicalJSON(map[string]any{"Flags": 11, "Kind": "float64"})
	if cold != sticky || cold != want {
		t.Errorf("Go = %s\n  sticky（live 执行闭包）= %s\n  冷重放（读回 marker）= %s", want, sticky, cold)
	}
}
