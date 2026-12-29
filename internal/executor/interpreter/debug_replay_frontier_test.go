package interpreter

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/internal/executor"
	"github.com/donutnomad/tenuto/protocol/history"
	wlruntime "github.com/donutnomad/wlang/runtime"
)

// 只读调试回放在尚未提交的决策批里遇到还没有 marker 的调用时停在那里；已提交的批缺 marker 是非确定性错误。

const markerCallTemplate = `package flows
import (
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)
func W(ctx workflow.Context, input map[string]any) error {
	if err := workflow.Sleep(ctx, 1000000000); err != nil {
		return err
	}
	CALL
	after := true
	_ = after
	return workflow.WaitSignal(ctx, "after").Get(ctx, nil)
}
`

var markerCalls = map[string]string{
	"SideEffect": `var v int
	if err := workflow.SideEffect(ctx, func(ctx workflow.Context) any { return 1 }).Get(ctx, &v); err != nil {
		return err
	}`,
	"MutableSideEffect": `var v int
	if err := workflow.MutableSideEffect(ctx, "m", func(ctx workflow.Context) any { return 1 }, func(a, b any) bool { return true }).Get(ctx, &v); err != nil {
		return err
	}`,
	"GetVersion":          `_ = workflow.GetVersion(ctx, "change-a", 1, 2)`,
	"GetVersionNoDefault": `_ = workflow.GetVersion(ctx, "change-b", -1, 2)`,
	"RandomUUID":          `_ = workflow.RandomUUID(ctx)`,
	"RandomInt":           `_ = workflow.RandomInt(ctx, 10)`,
}

func debugReplay(t *testing.T, src string, events []history.Event) (executor.DebugReplayResult, bool, error) {
	t.Helper()
	wf := compileWLangSource(t, []byte(src), "probe-frontier", "W", "w.go")
	raw, err := json.Marshal(wf.Program)
	if err != nil {
		t.Fatal(err)
	}
	pastCall := false
	result, err := ReplayWLangForDebug(t.Context(), raw, events, func(info wlruntime.StepInfo) error {
		_, ok := info.Scope.AllVars()["after"]
		pastCall = pastCall || ok
		return nil
	})
	return result, pastCall, err
}

func waitsForWorkflowTask(result executor.DebugReplayResult) bool {
	return result.Waits[0].Kind == executor.DebugWaitWorkflowTask
}

// timerHistory 是「首个 Workflow Task 调度了 timer，timer 已触发」的历史。
func timerHistory() []history.Event {
	started := history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0)
	started.ID = 1
	return []history.Event{
		started,
		wftCompletedEvent(2),
		{ID: 3, Timestamp: time.Now(), TimerScheduled: &history.TimerScheduledEvent{TimerID: "#t1", DelayInput: map[string]any{"delay_ns": int64(time.Second)}}},
		{ID: 4, Timestamp: time.Now(), TimerFired: &history.TimerFiredEvent{TimerID: "#t1", ScheduledEventID: 3}},
	}
}

func TestDebugReplayStopsAtCallWithoutMarkerInTrailingBatch(t *testing.T) {
	t.Parallel()
	for name, call := range markerCalls {
		t.Run(name, func(t *testing.T) {
			src := strings.Replace(markerCallTemplate, "CALL", call, 1)
			result, pastCall, err := debugReplay(t, src, timerHistory())
			if err != nil {
				t.Fatalf("debug replay: %v", err)
			}
			if !waitsForWorkflowTask(result) || !result.Blocked || pastCall {
				t.Fatalf("result = %+v, past the call = %v", result, pastCall)
			}
		})
	}
}

// 首个 Workflow Task 还没有完成时同样停在调用处。
func TestDebugReplayStopsBeforeFirstWorkflowTask(t *testing.T) {
	t.Parallel()
	src := strings.Replace(markerCallTemplate, "workflow.Sleep(ctx, 1000000000)", "workflow.WaitSignal(ctx, \"go\").Get(ctx, nil)", 1)
	src = strings.Replace(src, "if err := workflow.WaitSignal", "_ = workflow.RandomUUID(ctx)\n\tif err := workflow.WaitSignal", 1)
	src = strings.Replace(src, "CALL", "", 1)
	started := history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0)
	started.ID = 1
	result, _, err := debugReplay(t, src, []history.Event{started})
	if err != nil || !waitsForWorkflowTask(result) {
		t.Fatalf("result = %+v, err = %v", result, err)
	}
}

// 已提交的批里缺 marker 是真实的分歧，照常报出。
func TestDebugReplayReportsMissingMarkerInCommittedBatch(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"SideEffect", "MutableSideEffect", "RandomUUID", "RandomInt"} {
		t.Run(name, func(t *testing.T) {
			src := strings.Replace(markerCallTemplate, "CALL", markerCalls[name], 1)
			events := append(timerHistory(),
				wftCompletedEvent(5),
				history.Event{ID: 6, Timestamp: time.Now(), WorkflowSignaled: &history.WorkflowSignaledEvent{Name: "other"}},
			)
			result, _, err := debugReplay(t, src, events)
			var nonDeterministic executor.NonDeterministicError
			if !errors.As(err, &nonDeterministic) || waitsForWorkflowTask(result) {
				t.Fatalf("result = %+v, err = %v", result, err)
			}
		})
	}
}

// Query 只重放已提交的批：同一段历史读到停在 timer 上的状态，不受尚无 marker 的调用影响。
func TestQueryIgnoresCallWithoutMarkerInTrailingBatch(t *testing.T) {
	t.Parallel()
	src := strings.Replace(markerCallTemplate, "CALL", markerCalls["SideEffect"], 1)
	src = strings.Replace(src, "	if err := workflow.Sleep", `	stage := "sleeping"
	workflow.SetQueryHandler(ctx, "stage", func(ctx workflow.Context, in map[string]any) map[string]any {
		return map[string]any{"stage": stage}
	})
	if err := workflow.Sleep`, 1)
	got := queryViaReplay(t, src, timerHistory(), "stage", map[string]any{})
	if got.replayErr != nil || got.rejected || got.result["stage"] != "sleeping" {
		t.Fatalf("query = %+v", got)
	}
}
