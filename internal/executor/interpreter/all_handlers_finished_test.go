package interpreter

import (
	"fmt"
	"slices"
	"testing"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol/history"
)

// 主流程返回之前等 Handler 全部返回：Handler 还在等 timer 时 Run 不结束，期间到达的第二个 Update 也算在内。
func TestAllHandlersFinishedWaitsForEveryHandler(t *testing.T) {
	t.Parallel()
	s := newHistorySim(t, `
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	total := 0
	_ = workflow.SetUpdateHandler(ctx, "u", func(ctx workflow.Context) error {
		err := workflow.Sleep(ctx, time.Second)
		total++
		return err
	})
	_ = workflow.WaitSignal(ctx, "go").Get(ctx, nil)
	if err := workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) }); err != nil {
		return nil, err
	}
	return map[string]any{"total": total}, nil
}`)
	step := func(want ...string) []history.Command {
		t.Helper()
		commands := s.wft()
		if got := commandIDs(commands); !slices.Equal(got, want) {
			t.Fatalf("commands = %v, want %v", got, want)
		}
		return commands
	}
	step()
	s.update("u", "u1")
	step("ScheduleTimer(update:u1#t1)")
	s.add(history.NewWorkflowSignaledEvent("go", map[string]any{}))
	s.update("u", "u2")
	step("ScheduleTimer(update:u2#t1)")
	s.add(history.Event{TimerFired: &history.TimerFiredEvent{TimerID: "update:u1#t1"}})
	step("CompleteWorkflowUpdate(u1)")
	s.add(history.Event{TimerFired: &history.TimerFiredEvent{TimerID: "update:u2#t1"}})
	commands := step("CompleteWorkflowUpdate(u2)", "CompleteWorkflow()")
	if got := workflowOutput(t, commands)["total"]; got != int64(2) {
		t.Fatalf("total = %#v, want 2", got)
	}
}

// Run 启动前就到达的 Update：登记 Handler 之后、Handler 开始运行之前，AllHandlersFinished 已经是 false，主流程因此等到它
// 完成，不需要 UpdatesFirst 记录。名称没有登记的 Update 不算在内，否则主流程会一直等它。
func TestAllHandlersFinishedCountsHandlersThatHaveNotStarted(t *testing.T) {
	t.Parallel()
	for _, lang := range []string{program.WLangLanguageV1, program.WLangLanguageV2} {
		t.Run(lang, func(t *testing.T) { testHandlersThatHaveNotStarted(t, lang) })
	}
}

func testHandlersThatHaveNotStarted(t *testing.T, lang string) {
	t.Parallel()
	s := newHistorySimOf(t, compileSimWorkflowAt(t, `
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	total := 0
	before := workflow.AllHandlersFinished(ctx)
	_ = workflow.SetUpdateHandler(ctx, "u", func(ctx workflow.Context) error {
		total++
		return nil
	})
	registered := workflow.AllHandlersFinished(ctx)
	_ = workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) })
	return map[string]any{"total": total, "before": before, "registered": registered}, nil
}`, lang))
	s.update("u", "u1")
	s.update("missing", "u2")
	commands := s.wft()
	want := []string{"CompleteWorkflowUpdate(u1)", "CompleteWorkflowUpdate(u2)", "CompleteWorkflow()"}
	if got := commandIDs(commands); !slices.Equal(got, want) {
		t.Fatalf("commands = %v, want %v", got, want)
	}
	out := workflowOutput(t, commands)
	if fmt.Sprint(out["total"]) != "1" || out["before"] != true || out["registered"] != false {
		t.Fatalf("output = %#v", out)
	}
}

// Handler 返回错误、参数解码失败时也算已经返回。
func TestAllHandlersFinishedAfterFailedHandlers(t *testing.T) {
	t.Parallel()
	s := newHistorySim(t, `
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	_ = workflow.SetUpdateHandler(ctx, "fails", func(ctx workflow.Context) error {
		return workflow.NewApplicationError("no", "Refused")
	})
	_ = workflow.SetUpdateHandler(ctx, "decodes", func(ctx workflow.Context, n int) error { return nil })
	_ = workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) })
	return map[string]any{}, nil
}`)
	s.update("fails", "u1")
	s.update("decodes", "u2")
	want := []string{"CompleteWorkflowUpdate(u1)", "CompleteWorkflowUpdate(u2)", "CompleteWorkflow()"}
	if got := commandIDs(s.wft()); !slices.Equal(got, want) {
		t.Fatalf("commands = %v, want %v", got, want)
	}
}

// Query 在重放结束、协程都已回收之后求值：还在等 timer 的 Handler 仍算没有返回，与主流程看到的相同。
func TestAllHandlersFinishedInQuery(t *testing.T) {
	t.Parallel()
	s := newHistorySim(t, `
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	_ = workflow.SetQueryHandler(ctx, "idle", func(ctx workflow.Context, in map[string]any) map[string]any {
		return map[string]any{"idle": workflow.AllHandlersFinished(ctx)}
	})
	_ = workflow.SetUpdateHandler(ctx, "u", func(ctx workflow.Context) error { return workflow.Sleep(ctx, time.Second) })
	_ = workflow.WaitSignal(ctx, "end").Get(ctx, nil)
	return map[string]any{}, nil
}`)
	expect := func(want bool) {
		t.Helper()
		result, rejected, message := QueryEvaluator{}.EvaluateQuery(t.Context(), s.wf, slices.Clone(s.events), "idle", nil)
		if rejected || result["idle"] != want {
			t.Fatalf("query = %v, rejected = %v %s, want %v", result, rejected, message, want)
		}
	}
	s.update("u", "u1")
	s.wft()
	expect(false)
	s.add(history.Event{TimerFired: &history.TimerFiredEvent{TimerID: "update:u1#t1"}})
	s.wft()
	expect(true)
}
