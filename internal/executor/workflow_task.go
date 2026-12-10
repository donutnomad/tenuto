package executor

import (
	"context"
	"errors"
	"fmt"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
)

// WorkflowTaskBackend is the Run runtime used by a workflow worker. Queue
// settlement stays with the caller, after the runtime has accepted the result.
type WorkflowTaskBackend interface {
	GetEvents(runID string) ([]history.Event, error)
	// GetWorkflowConfig 读取 task.ProgramVersion 这一版 Program 的配置：AutoUpgrade 在 WFT 边界选定版本后，
	// 它就是本次任务的一致快照。
	GetWorkflowConfig(ctx context.Context, runID, programVersion string) (*program.WorkflowConfig, error)
	HandleWorkflowTaskCompleted(ctx context.Context, runID string, scheduledEventID int64, commands []history.Command, workerIdentity string) error
	HandleWorkflowTaskTimedOut(ctx context.Context, runID string, scheduledEventID int64, errMsg string) error
	HandleWorkflowTaskFailed(ctx context.Context, runID string, scheduledEventID int64, cause, reason string) error
}

type workflowTaskContextReader interface {
	GetEventsContext(ctx context.Context, runID string) ([]history.Event, error)
}

type WorkflowTaskOptions struct {
	Capabilities []string
	Execute      func(context.Context, *program.WorkflowConfig, []history.Event) ([]history.Command, error)
	// BlockedCause 返回让 Workflow Task 失败（Run 保持 Running）的执行错误的 cause；返回空串的错误让 Workflow 失败。
	BlockedCause func(error) string
}

type WorkflowTaskResult struct {
	Outcome   string
	Error     error
	ReportErr error
	// fullHistory 表示增量路径没有执行这个任务，ExecuteWorkerWorkflowTask 改走 full-history 路径。
	fullHistory bool
}

// RunWorkflowTask handles the full-history execution path. The caller owns
// the task deadline, incremental-cache choice, telemetry, and queue lease.
func RunWorkflowTask(taskCtx, runtimeCtx context.Context, task protocol.Task, backend WorkflowTaskBackend, opts WorkflowTaskOptions) WorkflowTaskResult {
	if opts.Execute == nil {
		err := errors.New("workflow task executor is required")
		return WorkflowTaskResult{Outcome: "error", Error: err, ReportErr: err}
	}
	events, err := ReadWorkflowEvents(taskCtx, backend, task.RunID)
	if err != nil {
		return workflowReadFailure(taskCtx, runtimeCtx, task, backend, err)
	}
	if workflowTaskClosed(events, task.ScheduledEventID) {
		return WorkflowTaskResult{Outcome: "skipped"}
	}
	events = eventsThroughStarted(events, task.ScheduledEventID)
	wfConfig, err := backend.GetWorkflowConfig(taskCtx, task.RunID, task.ProgramVersion)
	if err != nil {
		return workflowReadFailure(taskCtx, runtimeCtx, task, backend, err)
	}
	if err := wfConfig.Program.ValidateCapabilities(opts.Capabilities); err != nil {
		return WorkflowTaskResult{Outcome: "error", Error: err, ReportErr: err}
	}

	type executionResult struct {
		commands []history.Command
		err      error
	}
	resultCh := make(chan executionResult, 1)
	go func() {
		commands, executeErr := opts.Execute(taskCtx, wfConfig, events)
		resultCh <- executionResult{commands: commands, err: executeErr}
	}()

	select {
	case result := <-resultCh:
		if workflowTaskTimedOut(taskCtx, result.err) {
			return reportWorkflowTimeout(taskCtx, runtimeCtx, task, backend, result.err)
		}
		if result.err != nil {
			if cause := opts.blockedCause(result.err); cause != "" {
				err = backend.HandleWorkflowTaskFailed(runtimeCtx, task.RunID, task.ScheduledEventID, cause, result.err.Error())
			} else {
				err = backend.HandleWorkflowTaskCompleted(runtimeCtx, task.RunID, task.ScheduledEventID,
					[]history.Command{{Type: history.CmdFailWorkflow, Error: result.err.Error()}}, task.WorkerIdentity)
			}
			return WorkflowTaskResult{Outcome: "failed", Error: result.err, ReportErr: err}
		}
		if err := CheckServerCommands(task, result.commands); err != nil {
			return reportServerUnsupported(runtimeCtx, task, backend, err)
		}
		err = protocol.CheckWorkflowTaskCommandsSize(result.commands)
		if err == nil {
			err = backend.HandleWorkflowTaskCompleted(runtimeCtx, task.RunID, task.ScheduledEventID, result.commands, task.WorkerIdentity)
		}
		if errors.Is(err, protocol.ErrPayloadTooLarge) {
			return reportCommandsTooLarge(runtimeCtx, task, backend, err)
		}
		return WorkflowTaskResult{ReportErr: err}
	case <-taskCtx.Done():
		return reportWorkflowTimeout(taskCtx, runtimeCtx, task, backend, taskCtx.Err())
	}
}

func workflowReadFailure(taskCtx, runtimeCtx context.Context, task protocol.Task, backend WorkflowTaskBackend, err error) WorkflowTaskResult {
	if workflowTaskTimedOut(taskCtx, err) {
		return reportWorkflowTimeout(taskCtx, runtimeCtx, task, backend, err)
	}
	return WorkflowTaskResult{Outcome: "error", Error: err, ReportErr: err}
}

func reportWorkflowTimeout(taskCtx, runtimeCtx context.Context, task protocol.Task, backend WorkflowTaskBackend, err error) WorkflowTaskResult {
	if errors.Is(taskCtx.Err(), context.Canceled) {
		// 取消而不是到期：Worker 停止的宽限期已过。放弃这个任务、不上报，
		// 由 Server 的 Workflow Task 超时重新调度。
		return WorkflowTaskResult{Outcome: "abandoned", Error: context.Cause(taskCtx)}
	}
	message := context.DeadlineExceeded.Error()
	if taskCtx.Err() != nil {
		message = taskCtx.Err().Error()
	} else if err != nil {
		message = err.Error()
	}
	reportErr := backend.HandleWorkflowTaskTimedOut(context.WithoutCancel(runtimeCtx), task.RunID, task.ScheduledEventID, message)
	return WorkflowTaskResult{Outcome: "timeout", Error: errors.New(message), ReportErr: reportErr}
}

func workflowTaskTimedOut(taskCtx context.Context, err error) bool {
	return taskCtx.Err() != nil || errors.Is(err, context.DeadlineExceeded)
}

func workflowTaskClosed(events []history.Event, scheduledEventID int64) bool {
	for _, event := range events {
		if event.WorkflowTaskCompleted != nil && event.WorkflowTaskCompleted.ScheduledEventID == scheduledEventID {
			return true
		}
		if event.WorkflowTaskTimedOut != nil && event.WorkflowTaskTimedOut.ScheduledEventID == scheduledEventID {
			return true
		}
	}
	return false
}

// eventsThroughStarted 截到本次 Workflow Task 的 WorkflowTaskStarted 为止。全量路径的决策只看这个前缀，
// Server 把这个事件 ID 记为 WorkflowTaskCompleted.SeenThroughEventID；读取时已在它之后落库的事实归下一个
// Workflow Task，重放分批（SplitBatches）与这次决策看到的事件一致。没有找到时原样返回。
func eventsThroughStarted(events []history.Event, scheduledEventID int64) []history.Event {
	for i := len(events) - 1; i >= 0; i-- {
		if started := events[i].WorkflowTaskStarted; started != nil && started.ScheduledEventID == scheduledEventID {
			return events[:i+1]
		}
	}
	return events
}

// ReadWorkflowEvents 读取 Run 的完整 History；backend 提供带 context 的读取时用它传递取消。
func ReadWorkflowEvents(ctx context.Context, backend WorkflowTaskBackend, runID string) ([]history.Event, error) {
	if reader, ok := backend.(workflowTaskContextReader); ok {
		return reader.GetEventsContext(ctx, runID)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return backend.GetEvents(runID)
}

// reportCommandsTooLarge 把超过大小上限的提交（Worker 提交前的总量检查，或 Server 应答 413）改报为
// payload_size_limit_exceeded 失败：同样的命令重新提交只会再次超限，等 Workflow Task 超时只会无退避地循环。
// Server 按 WFT 失败退避重试，Run 显示为 Blocked。
func reportCommandsTooLarge(runtimeCtx context.Context, task protocol.Task, backend WorkflowTaskBackend, err error) WorkflowTaskResult {
	reportErr := backend.HandleWorkflowTaskFailed(runtimeCtx, task.RunID, task.ScheduledEventID,
		history.WorkflowTaskFailedCausePayloadSizeLimitExceeded, err.Error())
	return WorkflowTaskResult{Outcome: "failed", Error: err, ReportErr: reportErr}
}

// ErrServerUnsupportedCommand 表示决策里有派发这个 Workflow Task 的 Server 不认识的命令（Server 版本早于命令）。
var ErrServerUnsupportedCommand = errors.New("server does not support the workflow command")

// CheckServerCommands 拒绝提交 task 的派发方没有声明支持的命令：更早的 Server 不认识 SignalExternalWorkflow 与
// UpdateWithStartWorkflow，会不写任何事件地丢掉它们。
func CheckServerCommands(task protocol.Task, commands []history.Command) error {
	for _, command := range commands {
		switch command.Type {
		case history.CmdSignalExternalWorkflow, history.CmdUpdateWithStartWorkflow:
			if !task.HasServerCapability(protocol.ServerCapabilityExternalWorkflowV1) {
				return fmt.Errorf("%w: %s requires a Tenuto Server that declares %q; upgrade every Server replica before deploying workflow code that uses it",
					ErrServerUnsupportedCommand, command.Type, protocol.ServerCapabilityExternalWorkflowV1)
			}
		}
	}
	return nil
}

// reportServerUnsupported 以 workflow_panic 报告 Server 不支持的命令（更早的 Server 只接受 Worker 上报这几种 cause）：
// Run 保持 Running、显示为 Blocked，原因写明需要升级 Server；升级之后按 WFT 失败退避重试即可继续。
func reportServerUnsupported(runtimeCtx context.Context, task protocol.Task, backend WorkflowTaskBackend, err error) WorkflowTaskResult {
	reportErr := backend.HandleWorkflowTaskFailed(runtimeCtx, task.RunID, task.ScheduledEventID,
		history.WorkflowTaskFailedCauseWorkflowPanic, err.Error())
	return WorkflowTaskResult{Outcome: "failed", Error: err, ReportErr: reportErr}
}

func (o WorkflowTaskOptions) blockedCause(err error) string {
	if o.BlockedCause == nil {
		return ""
	}
	return o.BlockedCause(err)
}
