package executor

import (
	"context"
	"errors"
	"testing"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/program/programtest"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
)

func externalSignalCommand() []history.Command {
	return []history.Command{{Type: history.CmdSignalExternalWorkflow, ExternalID: "#ext1", TargetWorkflowID: "w", Name: "s"}}
}

// 派发 task 的 Server 没有声明 external-workflow-v1（升级前的 Server）：Worker 不提交外部 Workflow 命令，以 workflow_panic
// 让这次 Workflow Task 失败并写明需要升级 Server，不让旧 Server 无声丢弃命令。
func TestRunWorkflowTaskRejectsExternalCommandsOnOldServer(t *testing.T) {
	t.Parallel()
	backend := &workflowTaskBackendStub{config: programtest.Workflow("wf")}
	result := RunWorkflowTask(context.Background(), context.Background(), protocol.Task{RunID: "run-1", ScheduledEventID: 12}, backend, WorkflowTaskOptions{
		Capabilities: program.CurrentWLangCapabilities(),
		Execute: func(context.Context, *program.WorkflowConfig, []history.Event) ([]history.Command, error) {
			return externalSignalCommand(), nil
		},
	})
	if backend.completedCalls != 0 || backend.failedCause != history.WorkflowTaskFailedCauseWorkflowPanic ||
		!errors.Is(result.Error, ErrServerUnsupportedCommand) || result.ReportErr != nil {
		t.Fatalf("result=%+v completed=%d cause=%q", result, backend.completedCalls, backend.failedCause)
	}
}

// 声明了能力的 Server 正常提交。
func TestRunWorkflowTaskSubmitsExternalCommandsOnNewServer(t *testing.T) {
	t.Parallel()
	backend := &workflowTaskBackendStub{config: programtest.Workflow("wf")}
	task := protocol.Task{RunID: "run-1", ScheduledEventID: 12, ServerCapabilities: []string{protocol.ServerCapabilityExternalWorkflowV1}}
	result := RunWorkflowTask(context.Background(), context.Background(), task, backend, WorkflowTaskOptions{
		Capabilities: program.CurrentWLangCapabilities(),
		Execute: func(context.Context, *program.WorkflowConfig, []history.Event) ([]history.Command, error) {
			return externalSignalCommand(), nil
		},
	})
	if backend.completedCalls != 1 || result.Error != nil {
		t.Fatalf("result=%+v completed=%d", result, backend.completedCalls)
	}
}

// 增量路径同样在提交前拒绝。
func TestIncrementalTaskRejectsExternalCommandsOnOldServer(t *testing.T) {
	t.Parallel()
	session := &incrementalTestSession{commands: externalSignalCommand()}
	opts := incrementalTestOptions(t, session)
	completes := 0
	opts.Complete = func(context.Context, protocol.Task, history.ActivationResult) (history.WorkflowTaskCompletionAck, error) {
		completes++
		return history.WorkflowTaskCompletionAck{}, nil
	}
	task := protocol.Task{RunID: "run-1", ScheduledEventID: 12}
	incremental := RunIncrementalTask(context.Background(), context.Background(), task, opts)
	if completes != 0 || incremental.Failure != IncrementalTaskCompletionFailure {
		t.Fatalf("incremental=%+v completes=%d", incremental, completes)
	}
	backend := &workflowTaskBackendStub{}
	result := reportIncrementalTaskResult(context.Background(), context.Background(), task, backend, incremental, WorkflowTaskOptions{})
	if backend.failedCause != history.WorkflowTaskFailedCauseWorkflowPanic || result.ReportErr != nil {
		t.Fatalf("result=%+v cause=%q", result, backend.failedCause)
	}
}
