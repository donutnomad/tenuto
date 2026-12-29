package interpreter

import (
	"fmt"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol/history"
)

// 同时挂起的协程数与 WLang 调用深度（MaxCallDepth=128）无关：每条 lane 与 update handler 协程
// 独占一个 WLang executor，挂起协程冻结在宿主调用里的调用深度只计在自己的 executor 上。
// 共用一个 executor 时，约 60 个同时 Await 的 handler 就让 Workflow Task 以 E_BUDGET 失败。

const manyCoroutines = 1000

func compileManyCoroutines(t *testing.T, src string) *program.WorkflowConfig {
	t.Helper()
	result, err := sdkgen.GenerateFromSource([]byte(src), sdkgen.Options{WorkflowType: "many-coroutines", FuncName: "W", Filename: "w.go"})
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	return result.Workflow
}

// executeAndReplay 执行 events 得到 live 命令，再把这些命令落成历史后整段重放，重放必须与 live 一致。
func executeAndReplay(t *testing.T, wf *program.WorkflowConfig, events []history.Event) []history.Command {
	t.Helper()
	commands, err := NewWorkflowExecutor(wf, events).Execute()
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	replayEvents := append([]history.Event(nil), events...)
	nextID := events[len(events)-1].ID + 1
	replayEvents = append(replayEvents, executionSessionEvent(nextID, history.NewWorkflowTaskCompletedEvent(0, "worker")))
	nextID++
	for _, command := range commands {
		var event history.Event
		switch command.Type {
		case history.CmdCompleteWorkflowUpdate:
			event = history.Event{WorkflowUpdateCompleted: &history.WorkflowUpdateCompletedEvent{
				UpdateID: command.UpdateID, Outcome: command.UpdateOutcome,
			}}
		case history.CmdCompleteWorkflow:
			event = history.Event{WorkflowCompleted: &history.WorkflowCompletedEvent{Output: command.Output}}
		default:
			t.Fatalf("unexpected command %+v", command)
		}
		replayEvents = append(replayEvents, executionSessionEvent(nextID, event))
		nextID++
	}
	if _, err := NewWorkflowExecutor(wf, replayEvents).Execute(); err != nil {
		t.Fatalf("replay: %v", err)
	}
	return commands
}

func mustCompleteOutput(t *testing.T, commands []history.Command) map[string]any {
	t.Helper()
	output, ok := completedOutput(commands)
	if !ok {
		t.Fatalf("workflow not completed: %d commands", len(commands))
	}
	return output
}

// 1000 个 update handler 同时 Await 同一个条件，信号放行后全部完成；main 等它们都完成后返回。
func TestManyAwaitingUpdateHandlersDoNotExhaustCallDepth(t *testing.T) {
	t.Parallel()
	wf := compileManyCoroutines(t, fmt.Sprintf(`package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	released := false
	done := 0
	if err := workflow.SetUpdateHandler(ctx, "wait", func(ctx workflow.Context, v string) (string, error) {
		if err := workflow.Await(ctx, func() bool { return released }); err != nil {
			return "", err
		}
		done++
		return v, nil
	}); err != nil {
		return nil, err
	}
	var s map[string]any
	if err := workflow.WaitSignal(ctx, "release").Get(ctx, &s); err != nil {
		return nil, err
	}
	released = true
	if err := workflow.Await(ctx, func() bool { return done == %d }); err != nil {
		return nil, err
	}
	return map[string]any{"done": done}, nil
}
`, manyCoroutines))
	events := []history.Event{
		executionSessionEvent(1, history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0)),
		executionSessionEvent(2, history.NewWorkflowTaskCompletedEvent(0, "worker")),
	}
	id := int64(3)
	for i := 0; i < manyCoroutines; i++ {
		events = append(events, executionSessionEvent(id, acceptedEvent(id, "wait", fmt.Sprintf("u-%d", i), nil)))
		id++
	}
	// 第二个 Workflow Task 里所有 handler 都停在 Await，没有命令。
	waiting, err := NewWorkflowExecutor(wf, events).Execute()
	if err != nil {
		t.Fatalf("handlers awaiting: %v", err)
	}
	if len(waiting) != 0 {
		t.Fatalf("awaiting handlers produced commands: %d", len(waiting))
	}
	events = append(events, executionSessionEvent(id, history.NewWorkflowTaskCompletedEvent(0, "worker")))
	id++
	events = append(events, executionSessionEvent(id, history.NewWorkflowSignaledEvent("release", map[string]any{})))

	commands := executeAndReplay(t, wf, events)
	completes := findUpdateCompletes(commands)
	if len(completes) != manyCoroutines {
		t.Fatalf("update completions = %d, want %d", len(completes), manyCoroutines)
	}
	for i, command := range completes {
		if want := fmt.Sprintf("u-%d", i); command.UpdateID != want || command.UpdateOutcome.Failure != nil {
			t.Fatalf("completion %d = %+v, want success of %s", i, command, want)
		}
	}
	if got := mustCompleteOutput(t, commands)["done"]; fmt.Sprint(got) != fmt.Sprint(manyCoroutines) {
		t.Fatalf("done = %v, want %d", got, manyCoroutines)
	}
}

// 1000 对 workflow.Go lane 分别停在 Await 与 Selector 上：信号放行 Await，Await 的 lane 再向配对 lane
// 的 Selector 发送，全部完成。
func TestManyParkedLanesDoNotExhaustCallDepth(t *testing.T) {
	t.Parallel()
	wf := compileManyCoroutines(t, fmt.Sprintf(`package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	released := false
	awaited := 0
	selected := 0
	for i := 0; i < %[1]d; i++ {
		ch := workflow.NewBufferedChannel(ctx, 1)
		workflow.Go(ctx, func(ctx workflow.Context) {
			if err := workflow.Await(ctx, func() bool { return released }); err == nil {
				awaited++
				ch.Send(ctx, awaited)
			}
		})
		workflow.Go(ctx, func(ctx workflow.Context) {
			sel := workflow.NewSelector(ctx)
			sel.AddReceive(ctx, ch, func(c workflow.Channel, more bool) {
				var v int
				c.Receive(ctx, &v)
				selected++
			})
			sel.Select(ctx)
		})
	}
	var s map[string]any
	if err := workflow.WaitSignal(ctx, "release").Get(ctx, &s); err != nil {
		return nil, err
	}
	released = true
	if err := workflow.Await(ctx, func() bool { return awaited == %[1]d && selected == %[1]d }); err != nil {
		return nil, err
	}
	return map[string]any{"awaited": awaited, "selected": selected}, nil
}
`, manyCoroutines))
	events := []history.Event{
		executionSessionEvent(1, history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0)),
		executionSessionEvent(2, history.NewWorkflowTaskCompletedEvent(0, "worker")),
		executionSessionEvent(3, history.NewWorkflowSignaledEvent("release", map[string]any{})),
	}
	output := mustCompleteOutput(t, executeAndReplay(t, wf, events))
	if fmt.Sprint(output["awaited"]) != fmt.Sprint(manyCoroutines) || fmt.Sprint(output["selected"]) != fmt.Sprint(manyCoroutines) {
		t.Fatalf("output = %+v, want %d awaited and selected", output, manyCoroutines)
	}
}
