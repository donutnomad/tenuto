package interpreter

import (
	"slices"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/protocol/history"
)

// 另一条协程 cancel() 后，等在 Selector Future 上的协程在同一个 Workflow Task 里被唤醒。

// selectorCancelSrc 在 canceler 协程里取消 Selector 等待的操作。WAIT 是取消之前的等待，START 发起操作，ADD 把它的
// Future 加入 Selector。
const selectorCancelSrc = `
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	cctx, cancel := workflow.WithCancel(ctx)
	f := START
	got := ""
	sel := workflow.NewSelector(ctx)
	sel.ADD
	workflow.Go(ctx, func(ctx workflow.Context) {
		WAIT
		cancel()
	})
	sel.Select(ctx)
	return map[string]any{"got": got}, nil
}`

func TestCancelFromAnotherCoroutineWakesSelectorFuture(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, start, add string
		firstTaskOnly    bool // historySim 不模拟外部操作的事件，只看第一个 Task 的命令
	}{
		{
			name:  "activity",
			start: `workflow.ExecuteActivity(cctx, "A", input, workflow.ActivityOptions{StartToCloseTimeout: time.Hour})`,
			add:   `AddFuture(ctx, f, func(x workflow.ActivityFuture) { var m map[string]any; if x.Get(ctx, &m) != nil { got = "canceled" } })`,
		},
		{
			name:  "child workflow",
			start: `workflow.ExecuteChildWorkflow(cctx, "child", input)`,
			add:   `AddChildFuture(ctx, f, func(x workflow.ChildWorkflowFuture) { var m map[string]any; if x.Get(ctx, &m) != nil { got = "canceled" } })`,
		},
		{
			name:          "external workflow",
			start:         `workflow.UpdateWithStartWorkflow(cctx, workflow.UpdateWithStartWorkflowOptions{WorkflowID: "w", WorkflowType: "t"}, "u")`,
			add:           `AddExternalFuture(ctx, f, func(x workflow.ExternalWorkflowFuture) { if x.Get(ctx, nil) != nil { got = "canceled" } })`,
			firstTaskOnly: true,
		},
	}
	for _, tc := range cases {
		source := func(wait string) string {
			return strings.NewReplacer("START", tc.start, "ADD", tc.add, "WAIT", wait).Replace(selectorCancelSrc)
		}
		// 发起与取消落在同一个 Task：之后没有事件唤醒它，本 Task 就要结束。
		t.Run(tc.name+" canceled in the task that started it", func(t *testing.T) {
			s := newHistorySim(t, source(""))
			commands, err := NewWorkflowExecutor(s.wf, slices.Clone(s.events)).Execute()
			if err != nil {
				t.Fatal(err)
			}
			if out := workflowOutput(t, commands); out["got"] != "canceled" {
				t.Fatalf("output = %v", out)
			}
		})
		if tc.firstTaskOnly {
			continue
		}
		// 命令已提交，之后的 Signal 触发取消：处理 Signal 的 Task 结束 Workflow。
		t.Run(tc.name+" canceled after it was committed", func(t *testing.T) {
			s := newHistorySim(t, source(`var v map[string]any; _ = workflow.WaitSignal(ctx, "stop").Get(ctx, &v)`))
			if commands := s.wft(); len(commands) != 1 {
				t.Fatalf("first task = %s", formatCommands(commands))
			}
			s.signal("stop")
			if out := workflowOutput(t, s.wft()); out["got"] != "canceled" {
				t.Fatalf("output = %v", out)
			}
		})
	}
}

// Activity 完成早于取消请求且两者落在同一个 Workflow Task：先加入的 Activity Future 胜过 ctx.Done()。
func TestSelectorPrefersActivityCompletedBeforeCancellationRequest(t *testing.T) {
	t.Parallel()
	s := newHistorySim(t, `
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	f := workflow.ExecuteActivity(ctx, "A", input, workflow.ActivityOptions{StartToCloseTimeout: time.Hour, WaitForCancellation: true})
	got := ""
	sel := workflow.NewSelector(ctx)
	sel.AddFuture(ctx, f, func(x workflow.ActivityFuture) { got = "future" })
	sel.AddReceive(ctx, ctx.Done(), func(c workflow.Channel, more bool) { got = "canceled" })
	sel.Select(ctx)
	return map[string]any{"got": got}, nil
}`)
	s.wft()
	s.completeActivity("#a1")
	s.add(history.NewWorkflowCancellationRequestedEvent("test"))
	if out := workflowOutput(t, s.wft()); out["got"] != "future" {
		t.Fatalf("output = %v, want the completed activity", out)
	}
}

// 显式 ActivityID 撤回后在同一个 Task 复用：调度事件归第二次调用，冷重放与 sticky 一致并能完成。
func TestWithdrawnExplicitActivityIDReusedInSameTask(t *testing.T) {
	t.Parallel()
	s := newHistorySim(t, `
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	opts := workflow.ActivityOptions{ActivityID: "pay", StartToCloseTimeout: time.Hour}
	cctx, cancel := workflow.WithCancel(ctx)
	_ = workflow.ExecuteActivity(cctx, "A", input, opts)
	cancel()
	var out map[string]any
	_ = workflow.ExecuteActivity(ctx, "A", input, opts).Get(ctx, &out)
	return map[string]any{"v": out["v"]}, nil
}`)
	if got := commandIDs(s.wft()); !slices.Equal(got, []string{"ScheduleActivity(pay)"}) {
		t.Fatalf("first task = %v", got)
	}
	s.completeActivity("pay")
	if out := workflowOutput(t, s.wft()); out["v"] != "pay" {
		t.Fatalf("output = %v", out)
	}
}
