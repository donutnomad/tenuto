package interpreter

// SignalFuture 在第一次被消费时（Get 返回或 Selector 回调执行）才取走该名称的下一条 Signal：Selector 循环里每轮
// 重新调用 WaitSignal，上一轮没被选中的 Future 不占序号，之后到达的 Signal 由新一轮的 Future 收到。

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/protocol/history"
)

const signalSelectorLoopSrc = `package flows

import (
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type Out struct {
	Ticks    int
	Approved bool
}

func W(ctx workflow.Context, input map[string]any) (Out, error) {
	ticks := 0
	approved := false
	for round := 0; round < 100 && !approved; round++ {
		sel := workflow.NewSelector(ctx)
		sel.AddSignalFuture(ctx, workflow.WaitSignal(ctx, "approve"), func(f workflow.SignalFuture) {
			var v map[string]any
			_ = f.Get(ctx, &v)
			approved = true
		})
		sel.AddSignalFuture(ctx, workflow.WaitSignal(ctx, "tick"), func(f workflow.SignalFuture) {
			var v map[string]any
			_ = f.Get(ctx, &v)
			ticks++
		})
		sel.Select(ctx)
	}
	return Out{Ticks: ticks, Approved: approved}, nil
}
`

func TestSignalSelectorLoopReissuingWaitSignalReceivesLaterSignal(t *testing.T) {
	t.Parallel()
	add, wft := signalHistory(t, signalSelectorLoopSrc)
	add(history.NewWorkflowStartedEvent(nil, "", "", "", "", 0))
	wft()
	add(history.NewWorkflowSignaledEvent("tick", map[string]any{}))
	wft() // 第一轮 Select 取到 tick；第二轮重新调用 WaitSignal("approve")
	add(history.NewWorkflowSignaledEvent("approve", map[string]any{}))
	commands := wft() // History 里第一条也是唯一一条 approve 已到达
	for _, command := range commands {
		if command.Type == history.CmdCompleteWorkflow {
			return
		}
	}
	t.Fatalf("approve is in History but the workflow is still waiting (commands=%+v)", commands)
}

// signalHistory 编译 src，返回追加事件与执行一个 Workflow Task 的函数。每个 Workflow Task 都从头重放整份 History。
func signalHistory(t *testing.T, src string) (add func(history.Event), wft func() []history.Command) {
	t.Helper()
	nodes := compileSource(t, src)
	now := time.Date(2026, 11, 10, 8, 0, 0, 0, time.UTC)
	var events []history.Event
	add = func(e history.Event) {
		e.ID = int64(len(events) + 1)
		now = now.Add(time.Second)
		e.Timestamp = now
		events = append(events, e)
	}
	wft = func() []history.Command {
		t.Helper()
		add(history.Event{WorkflowTaskScheduled: &history.WorkflowTaskScheduledEvent{}})
		add(history.Event{WorkflowTaskStarted: &history.WorkflowTaskStartedEvent{ScheduledEventID: int64(len(events))}})
		commands, err := NewWorkflowExecutor(nodes, events).Execute()
		if err != nil {
			t.Fatal(err)
		}
		add(history.Event{WorkflowTaskCompleted: &history.WorkflowTaskCompletedEvent{}})
		return commands
	}
	return add, wft
}

const signalConsumeOrderSrc = `package flows

import (
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type Out struct {
	First  string
	Second string
	Again  string
}

func W(ctx workflow.Context, input map[string]any) (Out, error) {
	early := workflow.WaitSignal(ctx, "x")
	late := workflow.WaitSignal(ctx, "x")
	var a, b, c map[string]any
	_ = late.Get(ctx, &a)
	_ = early.Get(ctx, &b)
	_ = late.Get(ctx, &c)
	return Out{First: a["v"].(string), Second: b["v"].(string), Again: c["v"].(string)}, nil
}
`

// Signal 按消费顺序分配：先 Get 的 Future 取第一条，与创建顺序无关；同一个 Future 再 Get 返回同一条。
func TestSignalFutureConsumesInGetOrder(t *testing.T) {
	t.Parallel()
	add, wft := signalHistory(t, signalConsumeOrderSrc)
	add(history.NewWorkflowStartedEvent(nil, "", "", "", "", 0))
	add(history.NewWorkflowSignaledEvent("x", map[string]any{"v": "one"}))
	wft()
	add(history.NewWorkflowSignaledEvent("x", map[string]any{"v": "two"}))
	for _, command := range wft() {
		if command.Type == history.CmdCompleteWorkflow {
			if command.Output["First"] != "one" || command.Output["Second"] != "two" || command.Output["Again"] != "one" {
				t.Fatalf("output = %v, want First=one Second=two Again=one", command.Output)
			}
			return
		}
	}
	t.Fatal("workflow did not complete")
}

// 同一份 History 在 sticky 会话里逐个 Activation 执行，与每次冷重放得到相同的结果。
func TestSignalSelectorLoopInExecutionSession(t *testing.T) {
	t.Parallel()
	activate := sessionActivator(t, signalSelectorLoopSrc)
	activate()
	activate("tick")
	for _, command := range activate("approve") {
		if command.Type == history.CmdCompleteWorkflow {
			if command.Output["Approved"] != true || fmt.Sprint(command.Output["Ticks"]) != "1" {
				t.Fatalf("output = %v, want Approved=true Ticks=1", command.Output)
			}
			return
		}
	}
	t.Fatal("approve is in History but the session is still waiting")
}

// sessionActivator 在 sticky 会话里执行 src：每次调用把给定的 Signal 与一个 Workflow Task 作为一次 Activation
// 交给会话并提交，返回这次的命令。第一次调用带上 WorkflowStarted。
func sessionActivator(t *testing.T, src string) func(signals ...string) []history.Command {
	t.Helper()
	session := NewExecutionSession(context.Background(), compileSource(t, src), 1)
	t.Cleanup(func() { _ = session.Close() })
	if _, err := session.Restore(context.Background(), NewSliceHistoryIterator(nil)); err != nil {
		t.Fatal(err)
	}
	next := int64(1)
	return func(signals ...string) []history.Command {
		t.Helper()
		var events []history.Event
		if next == 1 {
			events = append(events, executionSessionEvent(next, history.NewWorkflowStartedEvent(nil, "", "", "", "", 0)))
			next++
		}
		for _, signal := range signals {
			name, value, _ := strings.Cut(signal, "=")
			events = append(events, executionSessionEvent(next, history.NewWorkflowSignaledEvent(name, map[string]any{"v": value})))
			next++
		}
		events = append(events,
			executionSessionEvent(next, history.Event{WorkflowTaskScheduled: &history.WorkflowTaskScheduledEvent{}}),
			executionSessionEvent(next+1, history.NewWorkflowTaskStartedEvent(next, "worker", "build", 0)))
		next += 2
		result, err := session.Activate(context.Background(), history.WorkflowActivation{
			ActivationID: fmt.Sprintf("activation-%d", next), ExecutionGeneration: 1, Events: events, ThroughEventID: next - 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := session.Commit(history.WorkflowTaskCompletionAck{
			Accepted: true, CommittedThroughEventID: next,
			CommittedEvents:     []history.Event{executionSessionEvent(next, history.NewWorkflowTaskCompletedEvent(0, "worker"))},
			ActivationID:        result.ActivationID,
			CommandDigest:       result.CommandDigest,
			ExecutionGeneration: 1,
		}); err != nil {
			t.Fatal(err)
		}
		next++
		return result.Commands
	}
}

// coldActivator 与 sessionActivator 相同，但每个 Workflow Task 都从头重放整份 History。
func coldActivator(t *testing.T, src string) func(signals ...string) []history.Command {
	t.Helper()
	add, wft := signalHistory(t, src)
	started := false
	return func(signals ...string) []history.Command {
		t.Helper()
		if !started {
			add(history.NewWorkflowStartedEvent(nil, "", "", "", "", 0))
			started = true
		}
		for _, signal := range signals {
			name, value, _ := strings.Cut(signal, "=")
			add(history.NewWorkflowSignaledEvent(name, map[string]any{"v": value}))
		}
		return wft()
	}
}

func completedOutput(commands []history.Command) (map[string]any, bool) {
	for _, command := range commands {
		if command.Type == history.CmdCompleteWorkflow {
			return command.Output, true
		}
	}
	return nil, false
}

// 同一个 Selector 里两个同名 SignalFuture、只到了一条 Signal：第一次 Select 选中一个并取走它；第二次 Select
// 阻塞，直到第二条 Signal 到达才选中另一个。ready 不锁存：另一个 Future 不会在没有 Signal 时被选中。
const sameSelectorTwoFuturesSrc = `package flows

import (
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type Out struct {
	Order string
}

func W(ctx workflow.Context, input map[string]any) (Out, error) {
	f1 := workflow.WaitSignal(ctx, "x")
	f2 := workflow.WaitSignal(ctx, "x")
	order := ""
	sel := workflow.NewSelector(ctx)
	sel.AddSignalFuture(ctx, f1, func(f workflow.SignalFuture) { order = order + "1" })
	sel.AddSignalFuture(ctx, f2, func(f workflow.SignalFuture) { order = order + "2" })
	sel.Select(ctx)
	sel.Select(ctx)
	return Out{Order: order}, nil
}
`

// 两个兄弟协程各自用一个 Selector 等同名 Signal：一条 Signal 只让其中一个协程的 Select 返回。回调不取值，
// Select 返回后再 Get，Workflow 的完成只取决于两个 Select 是否都返回。
const siblingSelectorsSrc = `package flows

import (
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type Out struct {
	Values string
}

func W(ctx workflow.Context, input map[string]any) (Out, error) {
	done := 0
	values := map[string]string{}
	for _, lane := range []string{"a", "b"} {
		name := lane
		workflow.Go(ctx, func(ctx workflow.Context) {
			sel := workflow.NewSelector(ctx)
			f := workflow.WaitSignal(ctx, "x")
			sel.AddSignalFuture(ctx, f, func(f workflow.SignalFuture) {})
			sel.Select(ctx)
			done++
			var v map[string]any
			_ = f.Get(ctx, &v)
			values[name] = v["v"].(string)
		})
	}
	_ = workflow.Await(ctx, func() bool { return done == 2 })
	return Out{Values: values["a"] + "," + values["b"]}, nil
}
`

func TestSignalSelectorDoesNotLatchReadyAcrossFutures(t *testing.T) {
	t.Parallel()
	for _, mode := range []struct {
		name      string
		activator func(*testing.T, string) func(...string) []history.Command
	}{{"cold replay", coldActivator}, {"sticky session", sessionActivator}} {
		t.Run(mode.name+"/same selector", func(t *testing.T) {
			activate := mode.activator(t, sameSelectorTwoFuturesSrc)
			activate()
			if out, done := completedOutput(activate("x=one")); done {
				t.Fatalf("second Select returned with only one Signal: output = %v", out)
			}
			out, done := completedOutput(activate("x=two"))
			if !done || out["Order"] != "12" {
				t.Fatalf("output = %v (completed=%v), want Order=12", out, done)
			}
		})
		t.Run(mode.name+"/sibling selectors", func(t *testing.T) {
			activate := mode.activator(t, siblingSelectorsSrc)
			activate()
			if out, done := completedOutput(activate("x=one")); done {
				t.Fatalf("both lanes' Select returned with only one Signal: output = %v", out)
			}
			out, done := completedOutput(activate("x=two"))
			if !done || out["Values"] != "one,two" {
				t.Fatalf("output = %v (completed=%v), want Values=one,two", out, done)
			}
		})
		t.Run(mode.name+"/both signals in one batch", func(t *testing.T) {
			activate := mode.activator(t, siblingSelectorsSrc)
			activate()
			out, done := completedOutput(activate("x=one", "x=two"))
			if !done || out["Values"] != "one,two" {
				t.Fatalf("output = %v (completed=%v), want Values=one,two", out, done)
			}
		})
	}
}

// Signal 的 Get 目标是 map[string]any 时，按载荷字段与字面量比较分支，结果与 Go 相同。
const signalPayloadBranchSrc = `package flows

import (
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type Out struct {
	Decision string
}

func W(ctx workflow.Context, input map[string]any) (Out, error) {
	var d map[string]any
	if err := workflow.WaitSignal(ctx, "approval-result").Get(ctx, &d); err != nil {
		return Out{}, err
	}
	if d["approved"] == true {
		return Out{Decision: "ship"}, nil
	}
	if d["action"] == "cancel" {
		return Out{Decision: "cancel"}, nil
	}
	return Out{Decision: "refund"}, nil
}
`

func TestSignalPayloadComparisonFollowsGoSemantics(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		payload map[string]any
		want    string
	}{
		{map[string]any{"approved": true}, "ship"},
		{map[string]any{"approved": false, "action": "cancel"}, "cancel"},
		{map[string]any{"approved": "true"}, "refund"},
	} {
		add, wft := signalHistory(t, signalPayloadBranchSrc)
		add(history.NewWorkflowStartedEvent(nil, "", "", "", "", 0))
		wft()
		add(history.NewWorkflowSignaledEvent("approval-result", tc.payload))
		out, ok := completedOutput(wft())
		if !ok {
			t.Fatalf("payload %v: workflow did not complete", tc.payload)
		}
		if out["Decision"] != tc.want {
			t.Errorf("Signal 载荷 %v：Decision = %q, Go 里是 %q", tc.payload, out["Decision"], tc.want)
		}
	}
}
