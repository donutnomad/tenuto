package interpreter

// 取消请求与 Timer 触发落在同一个决策批（Timer 先触发）时，Sleep 得到 Timer 的结果返回 nil，条件已满足的 Await 也返回
// nil（对标 Temporal：Await 先求值条件，Future.Get 不看 ctx）。代码随后照常 ContinueAsNew 时取消请求不带进接续 Run
// （Temporal 同样只在有缓冲事件时拒绝 ContinueAsNew，不传播取消请求）：接续 Run 从未取消的状态开始。代码在切换前
// 检查 ctx.Err() 才能看到这次取消。r5 端到端里 acct 链的接续 Run 因此一直 running（见 cmd/tenuto-cluster/workload/r5acct）。

import (
	"slices"
	"testing"

	"github.com/donutnomad/tenuto/protocol/history"
)

const sleepThenContinueSrc = `package flows

import (
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

func W(ctx workflow.Context, input map[string]any) (string, error) {
	if err := workflow.Sleep(ctx, time.Second); err != nil {
		return "", err
	}
	if err := workflow.Await(ctx, func() bool { return true }); err != nil {
		return "", err
	}
	return "", workflow.ContinueAsNew(ctx, "cancel-wf", input)
}
`

const sleepThenCheckedContinueSrc = `package flows

import (
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

func W(ctx workflow.Context, input map[string]any) (string, error) {
	if err := workflow.Sleep(ctx, time.Second); err != nil {
		return "", err
	}
	if err := workflow.Await(ctx, func() bool { return true }); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return "", workflow.ContinueAsNew(ctx, "cancel-wf", input)
}
`

// timerFiredThenCancelled 落下第一个决策（ScheduleTimer），再追加 TimerFired 与取消请求，返回第二个决策的命令。
func timerFiredThenCancelled(t *testing.T, src string) []history.Command {
	t.Helper()
	sim := newCancelSim(t, src)
	sim.add(history.NewWorkflowTaskScheduledEvent(0), history.NewWorkflowTaskStartedEvent(2, "worker-a", "", 0))
	commands := sim.decide()
	if len(commands) != 1 || commands[0].Type != history.CmdScheduleTimer {
		t.Fatalf("first decision = %+v, want ScheduleTimer", commands)
	}
	timerScheduled := sim.events[len(sim.events)-1].ID
	sim.add(history.NewTimerFiredEvent(commands[0].TimerID, timerScheduled))
	sim.add(history.NewWorkflowTaskScheduledEvent(0))
	sim.add(history.NewWorkflowTaskStartedEvent(sim.events[len(sim.events)-1].ID, "worker-a", "", 0))
	sim.add(history.NewWorkflowCancellationRequestedEvent("test"))
	commands, err := NewWorkflowExecutor(sim.wf, slices.Clone(sim.events)).Execute()
	if err != nil {
		t.Fatal(err)
	}
	return commands
}

// Edge Case: Timer 先触发、取消请求随后到达，代码不检查 ctx 时照常 ContinueAsNew，取消请求不带进接续 Run。
func TestCancellationAfterTimerFiredInOneBatchDoesNotStopContinueAsNew(t *testing.T) {
	t.Parallel()
	commands := timerFiredThenCancelled(t, sleepThenContinueSrc)
	if len(commands) != 1 || commands[0].Type != history.CmdContinueAsNew {
		t.Fatalf("commands = %+v, want ContinueAsNew", commands)
	}
}

// Happy Path: 切换前检查 ctx.Err() 的代码看到同一批里的取消请求，以取消结束。
func TestCancellationAfterTimerFiredInOneBatchSeenByCtxErr(t *testing.T) {
	t.Parallel()
	commands := timerFiredThenCancelled(t, sleepThenCheckedContinueSrc)
	if len(commands) != 1 || commands[0].Type != history.CmdCancelWorkflow {
		t.Fatalf("commands = %+v, want CancelWorkflow", commands)
	}
}
