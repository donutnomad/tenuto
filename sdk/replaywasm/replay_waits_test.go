package replaywasm

import (
	"encoding/json"
	"maps"
	"slices"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/protocol/history"
)

// traceSource 编译 main 函数体为 body 的 Workflow，在 events（跟在 WorkflowStarted 之后）上做 Trace。
func traceSource(t *testing.T, body string, events ...history.Event) traceResult {
	t.Helper()
	src := "package flows\nimport (\n\t\"time\"\n\tworkflow \"github.com/donutnomad/tenuto/sdk/workflow\"\n)\n" +
		"func W(ctx workflow.Context, input map[string]any) error {\n\t_ = time.Second\n" + body + "\n}\n"
	generated, err := sdkgen.GenerateFromSource([]byte(src), sdkgen.Options{WorkflowType: "waits", FuncName: "W", Filename: "w.go"})
	if err != nil {
		t.Fatal(err)
	}
	program, err := json.Marshal(generated.Workflow.Program)
	if err != nil {
		t.Fatal(err)
	}
	started := history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0)
	all := append([]history.Event{started}, events...)
	for i := range all {
		all[i].ID = int64(i + 1)
	}
	encoded, err := json.Marshal(all)
	if err != nil {
		t.Fatal(err)
	}
	return mustTrace(t, string(program), string(encoded))
}

// frontiers 返回每条停住的 lane 的等待种类，键是 lane ID。
func frontiers(t *testing.T, result traceResult) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, lane := range result.Lanes {
		if lane.EndKind != "pending-frontier" {
			continue
		}
		if lane.WaitingActivity == nil {
			t.Fatalf("lane without waiting target: %+v", lane)
		}
		out[lane.LaneID] = lane.WaitingActivity.Kind
	}
	return out
}

// 主流程停在任何阻塞调用上，Run 都在运行中，main lane 标出在等什么。
func TestTraceMarksEveryKindOfWait(t *testing.T) {
	cases := []struct{ kind, name, body string }{
		{"activity", "charge", `return workflow.ExecuteActivity(ctx, "charge", input, workflow.ActivityOptions{StartToCloseTimeout: time.Minute}).Get(ctx, nil)`},
		{"timer", "", `return workflow.Sleep(ctx, time.Second)`},
		{"signal", "go", `return workflow.WaitSignal(ctx, "go").Get(ctx, nil)`},
		{"child", "sub", `return workflow.ExecuteChildWorkflow(ctx, "sub", input).Get(ctx, nil)`},
		{"external", "", `return workflow.SignalExternalWorkflow(ctx, "other", "", "go", input).Get(ctx, nil)`},
		{"channel", "", "ch := workflow.NewChannel(ctx)\n\tvar v string\n\tch.Receive(ctx, &v)\n\treturn nil"},
		{"channel", "", "ch := workflow.NewChannel(ctx)\n\tch.Send(ctx, \"v\")\n\treturn nil"},
		{"selector", "", "sel := workflow.NewSelector(ctx)\n\tsel.AddReceive(ctx, workflow.NewChannel(ctx), func(c workflow.Channel, more bool) {})\n\tsel.Select(ctx)\n\treturn nil"},
		{"await", "", `return workflow.Await(ctx, func() bool { return false })`},
		{"wait-group", "", "wg := workflow.NewWaitGroup(ctx)\n\twg.Add(ctx, 1)\n\twg.Wait(ctx)\n\treturn nil"},
	}
	for _, tc := range cases {
		result := traceSource(t, "\t"+tc.body)
		if result.Error != "" || result.RunKind != "running" {
			t.Errorf("%s: run kind = %q, error = %q", tc.kind, result.RunKind, result.Error)
		}
		if got := frontiers(t, result); !maps.Equal(got, map[string]string{"main": tc.kind}) {
			t.Errorf("%s: frontiers = %v", tc.kind, got)
			continue
		}
		if got := result.Lanes[0].WaitingActivity.Type; got != tc.name {
			t.Errorf("%s: name = %q, want %q", tc.kind, got, tc.name)
		}
	}
}

// workflow.Go 协程与 Update handler 各自成 lane，分别标出。
func TestTraceMarksWaitsOfRoutinesAndUpdateHandlers(t *testing.T) {
	body := `	if err := workflow.SetUpdateHandler(ctx, "u", func(ctx workflow.Context) error {
		return workflow.WaitSignal(ctx, "approve").Get(ctx, nil)
	}); err != nil {
		return err
	}
	workflow.Go(ctx, func(ctx workflow.Context) {
		_ = workflow.Sleep(ctx, time.Second)
	})
	return workflow.Await(ctx, func() bool { return false })`
	result := traceSource(t, body, history.NewWorkflowUpdateAcceptedEvent("u", "u-1", nil))
	kinds := slices.Sorted(maps.Values(frontiers(t, result)))
	if result.RunKind != "running" || !slices.Equal(kinds, []string{"await", "signal", "timer"}) || len(result.Lanes) != 3 {
		t.Fatalf("run kind = %q, error = %q, lanes = %+v", result.RunKind, result.Error, result.Lanes)
	}
}

// 主流程结束后 Run 就结束了：仍停着的协程只在自己的 lane 上标出。
func TestTraceOfFinishedRunKeepsUnfinishedRoutines(t *testing.T) {
	spawn := "\tworkflow.Go(ctx, func(ctx workflow.Context) {\n\t\t_ = workflow.Sleep(ctx, time.Second)\n\t})\n"
	for name, end := range map[string]string{
		"return":          "return nil",
		"continue-as-new": `return workflow.ContinueAsNew(ctx, "", input)`,
	} {
		result := traceSource(t, spawn+"\t"+end)
		got := slices.Collect(maps.Values(frontiers(t, result)))
		if result.RunKind != "completed" || !slices.Equal(got, []string{"timer"}) {
			t.Errorf("%s: run kind = %q, frontiers = %v, error = %q", name, result.RunKind, got, result.Error)
		}
	}
	result := traceSource(t, "\treturn nil")
	if result.RunKind != "completed" || len(frontiers(t, result)) != 0 {
		t.Errorf("plain return: %+v", result)
	}
}

// History 里有终态事件（例如被终止）时 Run 已经结束，主流程停在哪里仍然标出。
func TestTraceOfTerminatedRunIsNotRunning(t *testing.T) {
	result := traceSource(t, "\treturn workflow.Sleep(ctx, time.Second)",
		history.Event{WorkflowTerminated: &history.WorkflowTerminatedEvent{}})
	if result.RunKind != "completed" || !maps.Equal(frontiers(t, result), map[string]string{"main": "timer"}) {
		t.Fatalf("run kind = %q, lanes = %+v", result.RunKind, result.Lanes)
	}
}
