package interpreter

import (
	"slices"
	"testing"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
)

// 首个 Workflow Task 之前到达的 Update（UpdateWithStart）：SetUpdateHandler 登记后 handler 先执行到阻塞，主流程才继续。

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

// handler 与主流程都调度命令时 handler 的命令在前；跨 Task 的冷重放与 sticky 产出相同命令。
func TestUpdateBeforeFirstTaskHandlerCommandsPrecedeMain(t *testing.T) {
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
	want := []string{"ScheduleActivity(update:u1#a1)", "ScheduleActivity(#a1)"}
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
