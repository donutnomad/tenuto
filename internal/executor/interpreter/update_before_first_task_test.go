package interpreter

import (
	"slices"
	"testing"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
)

// 首个 Workflow Task 之前到达的 Update（UpdateWithStart）：主流程先运行到阻塞点；它不阻塞就会结束时，handler 先执行到阻塞，
// 主流程才继续。

func (s *historySim) update(name, updateID string) {
	s.add(acceptedArgsEvent(0, name, updateID, protocol.Payloads{}))
}

// 主流程登记 handler 后立即返回：handler 已经执行过，它写的状态进入 Workflow 结果，Update 在 Run 结束之前得到结果。
func TestUpdateBeforeFirstTaskRunsBeforeMainReturns(t *testing.T) {
	s := newHistorySim(t, `
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	total := 0
	_ = workflow.SetUpdateHandler(ctx, "u", func(ctx workflow.Context) (string, error) {
		total++
		return "handled", nil
	})
	return map[string]any{"total": total}, nil
}`)
	s.update("u", "u1")
	commands := s.wft()
	want := []string{"CompleteWorkflowUpdate(u1)", "CompleteWorkflow()"}
	if got := commandIDs(commands); !slices.Equal(got, want) {
		t.Fatalf("commands = %v, want %v", got, want)
	}
	var out string
	if outcome := commands[0].UpdateOutcome; outcome == nil || outcome.Success == nil {
		t.Fatalf("outcome = %+v", outcome)
	} else if err := outcome.Success.Decode(&out); err != nil || out != "handled" {
		t.Fatalf("update result = %q, %v", out, err)
	}
	if got := workflowOutput(t, commands)["total"]; got != int64(1) {
		t.Fatalf("workflow total = %#v, want 1", got)
	}
}

// docs/develop/updates.md「执行顺序」的写法：handler 计数，主流程 Await 计数归零后返回。handler 执行到阻塞之后主流程才
// 求值条件，Run 等到 Update 完成才结束。
func TestUpdateBeforeFirstTaskIsAwaitedByMain(t *testing.T) {
	s := newHistorySim(t, `
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	inflight := 0
	_ = workflow.SetUpdateHandler(ctx, "u", func(ctx workflow.Context) error {
		inflight++
		err := workflow.Sleep(ctx, time.Second)
		inflight--
		return err
	})
	_ = workflow.Await(ctx, func() bool { return inflight == 0 })
	return map[string]any{}, nil
}`)
	s.update("u", "u1")
	if got := commandIDs(s.wft()); !slices.Equal(got, []string{"ScheduleTimer(update:u1#t1)"}) {
		t.Fatalf("first task = %v", got)
	}
	s.add(history.Event{TimerFired: &history.TimerFiredEvent{TimerID: "update:u1#t1"}})
	want := []string{"CompleteWorkflowUpdate(u1)", "CompleteWorkflow()"}
	if got := commandIDs(s.wft()); !slices.Equal(got, want) {
		t.Fatalf("second task = %v, want %v", got, want)
	}
}

// 主流程以 ContinueAsNew 结束：handler 写的状态进入下一代的输入。
func TestUpdateBeforeFirstTaskReachesContinueAsNewInput(t *testing.T) {
	s := newHistorySim(t, `
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	total := 0
	_ = workflow.SetUpdateHandler(ctx, "u", func(ctx workflow.Context) error {
		total++
		return nil
	})
	return nil, workflow.ContinueAsNew(ctx, "", map[string]any{"total": total})
}`)
	s.update("u", "u1")
	s.add(history.Event{WorkflowTaskScheduled: &history.WorkflowTaskScheduledEvent{}})
	s.add(history.NewWorkflowTaskStartedEvent(int64(len(s.events)), "w", "b", 0))
	commands, err := NewWorkflowExecutor(s.wf, s.events).Execute()
	if err != nil {
		t.Fatal(err)
	}
	if got := commandIDs(commands); len(got) != 2 || got[0] != "CompleteWorkflowUpdate(u1)" || commands[1].Type != history.CmdContinueAsNew {
		t.Fatalf("commands = %v", got)
	}
	if got := commands[1].Input["total"]; got != int64(1) {
		t.Fatalf("next run input total = %#v, want 1", got)
	}
}

// 主流程会阻塞时次序与 v1.2.7 相同：登记 handler 的主流程先运行到阻塞点，排队的 handler 在它之后。存量 Run 的 History 按这个
// 次序写成（internal/bizprobe/testdata/replay/cron-reconfigure.json 是 v1.2.7 录制的一份）。
func TestUpdateBeforeFirstTaskRunsAfterMainBlocks(t *testing.T) {
	s := newHistorySim(t, `
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	opts := workflow.ActivityOptions{StartToCloseTimeout: time.Hour}
	_ = workflow.SetUpdateHandler(ctx, "u", func(ctx workflow.Context) error {
		var out map[string]any
		return workflow.ExecuteActivity(ctx, "H", input, opts).Get(ctx, &out)
	})
	var out map[string]any
	if err := workflow.ExecuteActivity(ctx, "M", input, opts).Get(ctx, &out); err != nil {
		return nil, err
	}
	return map[string]any{"main": out["v"]}, nil
}`)
	s.update("u", "u1")
	want := []string{"ScheduleActivity(#a1)", "ScheduleActivity(update:u1#a1)"}
	if got := commandIDs(s.wft()); !slices.Equal(got, want) {
		t.Fatalf("first task = %v, want %v", got, want)
	}
	s.completeActivity("update:u1#a1")
	if got := commandIDs(s.wft()); !slices.Equal(got, []string{"CompleteWorkflowUpdate(u1)"}) {
		t.Fatalf("second task = %v", got)
	}
	s.completeActivity("#a1")
	if out := workflowOutput(t, s.wft()); out["main"] != "#a1" {
		t.Fatalf("output = %v", out)
	}
}

// 主流程按随机值决定立即返回还是继续阻塞：冷重放得到与首次执行相同的次序。
func TestUpdateBeforeFirstTaskOrderSurvivesRandomBranch(t *testing.T) {
	ended := 0
	const runs = 40
	for range runs {
		s := newHistorySim(t, `
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	opts := workflow.ActivityOptions{StartToCloseTimeout: time.Hour}
	_ = workflow.SetUpdateHandler(ctx, "u", func(ctx workflow.Context) error {
		var out map[string]any
		return workflow.ExecuteActivity(ctx, "H", input, opts).Get(ctx, &out)
	})
	if workflow.RandomInt(ctx, 2) == 0 {
		return map[string]any{"main": "ended"}, nil
	}
	var out map[string]any
	if err := workflow.ExecuteActivity(ctx, "M", input, opts).Get(ctx, &out); err != nil {
		return nil, err
	}
	return map[string]any{"main": out["v"]}, nil
}`)
		s.update("u", "u1")
		if _, completed := findCompleteCmd(s.wft(true)); completed {
			ended++
			continue
		}
		s.completeActivity("#a1")
		if out := workflowOutput(t, s.wft(true)); out["main"] != "#a1" {
			t.Fatalf("output = %v", out)
		}
	}
	if ended == 0 || ended == runs {
		t.Fatalf("ended %d of %d runs, want both branches covered", ended, runs)
	}
}

// handler 先运行时，主流程随后的 SideEffect 记下 handler 改写之后的状态。
func TestUpdateBeforeFirstTaskSideEffectSeesHandlerState(t *testing.T) {
	s := newHistorySim(t, `
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	total := 0
	_ = workflow.SetUpdateHandler(ctx, "u", func(ctx workflow.Context) error {
		total++
		return nil
	})
	var recorded int
	if err := workflow.SideEffect(ctx, func(ctx workflow.Context) any { return total }).Get(ctx, &recorded); err != nil {
		return nil, err
	}
	return map[string]any{"recorded": recorded}, nil
}`)
	s.update("u", "u1")
	if out := workflowOutput(t, s.wft()); out["recorded"] != int64(1) {
		t.Fatalf("output = %#v, want recorded = 1", out)
	}
}

// 没有排队的 Update 时 SetUpdateHandler 不让出：登记前用 workflow.Go 启动的协程仍排在主流程的下一条命令之后。
func TestSetUpdateHandlerWithoutQueuedUpdateKeepsCommandOrder(t *testing.T) {
	s := newHistorySim(t, `
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	opts := workflow.ActivityOptions{StartToCloseTimeout: time.Hour}
	workflow.Go(ctx, func(ctx workflow.Context) { _ = workflow.ExecuteActivity(ctx, "G", input, opts) })
	_ = workflow.SetUpdateHandler(ctx, "u", func(ctx workflow.Context) error { return nil })
	var out map[string]any
	_ = workflow.ExecuteActivity(ctx, "M", input, opts).Get(ctx, &out)
	return map[string]any{}, nil
}`)
	commands := s.wft()
	var types []string
	for _, c := range commands {
		if c.Type == history.CmdScheduleActivity {
			types = append(types, c.ActivityType)
		}
	}
	if !slices.Equal(types, []string{"M", "G"}) {
		t.Fatalf("activity order = %v, want [M G]: %s", types, formatCommands(commands))
	}
}
