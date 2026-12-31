package interpreter

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/donutnomad/tenuto/internal/executor"
	"github.com/donutnomad/tenuto/internal/jsonvalue"
	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol/history"
)

// EarlyReturnError 表示 Run 在某个 Workflow Task 之后还在继续，重放时代码在那里已经返回。运行中的 Run，Worker 重放它不
// 报错，下一个 Workflow Task 按这个返回结束 Run，代码原来还在等的事情不再发生。
type EarlyReturnError struct {
	WorkflowTask     int
	CompletedEventID int64
	// Returned 描述返回的内容：a result、an error 或 a cancellation error。
	Returned string
}

func (e *EarlyReturnError) Error() string {
	return fmt.Sprintf("the Workflow code returns %s in Workflow Task %d (completed at event %d), but the run went on after it",
		e.Returned, e.WorkflowTask, e.CompletedEventID)
}

// ReplayHistory 用 config 重放一个 Run 的完整 History，返回 Worker 处理它时会遇到的错误。
//
// 运行中的 History 按 Worker 冷启动执行，还没处理的末批产出的命令丢弃，末批事件引起的返回是正常推进。已结束的
// History 把最后一个 Workflow Task 的命令与它的命令事件、关闭事件对照：不能直接 Execute，终态事件会让它什么都不执行就
// 返回成功。两种 History 里，代码在 Run 还继续着的 Workflow Task 就返回时报 *EarlyReturnError。
// Server 自己关闭的 Run（终止、超时、History 超限）末尾没有对应的命令，不要求有。
func (h Host) ReplayHistory(ctx context.Context, config *program.WorkflowConfig, events []history.Event) error {
	if len(events) == 0 {
		return errors.New("history is empty")
	}
	closing := events[len(events)-1]
	if closing.WorkflowCompleted == nil && closing.WorkflowFailed == nil && closing.WorkflowCancelled == nil &&
		closing.WorkflowTerminated == nil && closing.WorkflowContinuedAsNew == nil {
		return h.NewExecutor(ctx, config, events).replayRunning()
	}
	return h.NewExecutor(ctx, config, events[:len(events)-1]).replayClosed(config.Type, closing)
}

// replayRunning 执行运行中的 Run。不直接用 Execute：代码提前返回时它照常执行末批、不报错。
func (e *WorkflowExecutor) replayRunning() error {
	batches := executor.SplitBatches(e.events)
	live := len(batches) - 1
	e.startScheduler()
	defer e.sched.Reclaim()
	if err := e.restoreUnreturned(batches[:live]); err != nil {
		return err
	}
	return e.activate(batches[live])
}

// replayClosed 执行已结束的 Run，e.events 不含关闭事件 closing。关闭它的 Workflow Task 同样按重放执行：GetVersion、
// SideEffect、RandomUUID 因此读到它记下的 marker，按 live 执行会生成新值。
func (e *WorkflowExecutor) replayClosed(workflowType string, closing history.Event) error {
	batches := executor.SplitBatches(e.events)
	// 末元素是最后一个 Workflow Task 之后的事件，没有代码处理过它们。
	last := len(batches) - 2
	if last < 0 {
		return nil
	}
	e.startScheduler()
	defer e.sched.Reclaim()
	if err := e.restoreUnreturned(batches[:last]); err != nil {
		return err
	}
	// History 超限时 Server 丢掉整批命令、只写终态事件：marker 没有落库，只能按 live 执行，也没有记录可对照。
	if failed := closing.WorkflowFailed; failed != nil && failed.Failure != nil && failed.Failure.Type == "HistoryLimitExceeded" {
		return e.activate(batches[last])
	}
	e.runDecisionBatch(batches[last], true)
	if err := e.executionError(); err != nil {
		// 没有 cause 的错误（例如载荷解码失败）由 Worker 提交 FailWorkflow，与记录的失败一致。
		if failed := closing.WorkflowFailed; failed != nil && failed.TimeoutType == "" && executor.WorkflowTaskBlockedCause(err) == "" {
			return nil
		}
		return err
	}
	e.emitConvergedCommand()
	var terminal *history.Command
	var rest []history.Command
	for _, command := range e.replayCommands[e.replayBatchStart:] {
		switch {
		case !command.Type.ClosesWorkflow():
			rest = append(rest, command)
		// 多个协程各自 ContinueAsNew 时 Server 记下第一条。
		case terminal == nil:
			terminal = &command
		}
	}
	if err := executor.MatchReplayWithHistory(rest, commandEvents(batches[last])); err != nil {
		return err
	}
	return matchClosing(workflowType, terminal, closing)
}

// restoreUnreturned 与 restore 相同，用在这些 Workflow Task 之后 Run 还在继续的场合：代码在其中返回时报
// *EarlyReturnError。
func (e *WorkflowExecutor) restoreUnreturned(committed [][]history.Event) error {
	if err := e.restore(committed); err != nil {
		return err
	}
	if e.returnedTask == 0 {
		return nil
	}
	returned := "a result"
	switch {
	case e.workflowReturnCanceled:
		returned = "a cancellation error"
	case e.workflowReturnFailed:
		returned = fmt.Sprintf("an error (%s)", e.workflowReturnErr)
	}
	return &EarlyReturnError{WorkflowTask: e.returnedTask, CompletedEventID: e.returnedEventID, Returned: returned}
}

// matchClosing 对照关闭事件与重放产出的关闭命令 terminal（可能为 nil）。Server 自己写的关闭事件（终止、超时）没有对应
// 的命令。workflowType 是 ContinueAsNew 没写类型时沿用的当前类型。
func matchClosing(workflowType string, terminal *history.Command, closing history.Event) error {
	var want history.CommandType
	switch {
	case closing.WorkflowCompleted != nil:
		want = history.CmdCompleteWorkflow
	case closing.WorkflowFailed != nil && closing.WorkflowFailed.TimeoutType == "":
		want = history.CmdFailWorkflow
	case closing.WorkflowCancelled != nil:
		want = history.CmdCancelWorkflow
	case closing.WorkflowContinuedAsNew != nil:
		want = history.CmdContinueAsNew
	default:
		return nil
	}
	if terminal == nil || terminal.Type != want {
		produced := "no closing command"
		if terminal != nil {
			produced = string(terminal.Type)
		}
		return executor.NewNonDeterministicError(fmt.Sprintf("history closes with %s, replay produced %s", closing.EventType(), produced))
	}
	if completed := closing.WorkflowCompleted; completed != nil {
		return matchPayload(closing.EventType(), "output", terminal.Output, completed.Output)
	}
	if continued := closing.WorkflowContinuedAsNew; continued != nil {
		if next := cmp.Or(terminal.WorkflowType, workflowType); next != continued.Name {
			return executor.NewNonDeterministicError(fmt.Sprintf("replay continues as workflow type %q, history records %q", next, continued.Name))
		}
		return matchPayload(closing.EventType(), "input", terminal.Input, continued.Input)
	}
	return nil
}

// matchPayload 比较关闭命令与关闭事件里的载荷；空对象在事件里省略，读回来是 nil。
func matchPayload(event history.EventType, field string, replayed, recorded map[string]any) error {
	if len(replayed) == 0 && len(recorded) == 0 {
		return nil
	}
	got, want := canonicalJSON(replayed), canonicalJSON(recorded)
	if bytes.Equal(got, want) {
		return nil
	}
	return executor.NewNonDeterministicError(fmt.Sprintf("replayed %s %s differs from %s %s %s", field, got, event, field, want))
}

// canonicalJSON 让结构体与从 History 解出的 map 得到同样的文本：键排序，数字保持精确值。
func canonicalJSON(value any) []byte {
	data, err := json.Marshal(value)
	if err != nil {
		return []byte(err.Error())
	}
	var tree any
	if err := jsonvalue.Unmarshal(data, &tree); err != nil {
		return data
	}
	if data, err = json.Marshal(tree); err != nil {
		return []byte(err.Error())
	}
	return data
}
