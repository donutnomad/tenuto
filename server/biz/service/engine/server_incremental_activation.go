package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/domain/sticky"
)

type workflowCompletionCaptureContextKey struct{}

type workflowCompletionCapture struct {
	activation history.WorkflowTaskCompletionRequest
	ack        history.WorkflowTaskCompletionAck
	captured   bool
}

func (s *Server) GetWorkflowActivation(ctx context.Context, request history.WorkflowActivationRequest) (history.WorkflowActivation, error) {
	if err := ctx.Err(); err != nil {
		return history.WorkflowActivation{}, err
	}
	if request.Task.RunID == "" || request.ActivationID == "" {
		return history.WorkflowActivation{}, protocol.InvalidRequestf("workflow activation request is incomplete")
	}
	generation := request.ExecutionGeneration
	state, err := s.mgr.GetWorkflowExecutionState(request.Task.RunID)
	if err != nil {
		return history.WorkflowActivation{}, err
	}
	if state.ExecutionGeneration != generation {
		return history.WorkflowActivation{}, &history.ColdRestoreRequiredError{Reason: "execution generation changed"}
	}
	if request.AfterEventID > state.LastEventID {
		return history.WorkflowActivation{}, &history.ColdRestoreRequiredError{Reason: "worker cursor is ahead of server history"}
	}
	events, err := s.mgr.GetEventsRange(request.Task.RunID, request.AfterEventID, 0)
	if err != nil {
		return history.WorkflowActivation{}, err
	}
	if len(events) == 0 {
		return history.WorkflowActivation{}, &history.ColdRestoreRequiredError{Reason: "activation delta is empty"}
	}
	if err := history.ValidateEventSequence(request.AfterEventID, events); err != nil {
		return history.WorkflowActivation{}, &history.ColdRestoreRequiredError{Reason: err.Error()}
	}
	return history.WorkflowActivation{
		ActivationID:        request.ActivationID,
		ExecutionGeneration: generation,
		Events:              events,
		ThroughEventID:      events[len(events)-1].ID,
	}, nil
}

func (s *Server) CompleteWorkflowActivation(ctx context.Context, request history.WorkflowTaskCompletionRequest) (history.WorkflowTaskCompletionAck, error) {
	if request.Task.RunID == "" || request.Task.ScheduledEventID == 0 {
		return history.WorkflowTaskCompletionAck{}, protocol.InvalidRequestf("workflow completion task identity is incomplete")
	}
	if request.Activation.ActivationID == "" || request.Activation.ActivationID != history.WorkflowActivationID(request.Task) {
		return history.WorkflowTaskCompletionAck{Accepted: false}, protocol.InvalidRequestf("workflow completion activation identity is invalid")
	}
	digest, err := history.DigestCommands(request.Commands)
	if err != nil {
		return history.WorkflowTaskCompletionAck{}, err
	}
	if digest != request.Activation.CommandDigest {
		return history.WorkflowTaskCompletionAck{Accepted: false}, protocol.InvalidRequestf("workflow completion command digest is invalid")
	}
	if request.Activation.ExecutionGeneration != request.Task.ExecutionGeneration {
		return history.WorkflowTaskCompletionAck{Accepted: false}, protocol.InvalidRequestf("workflow completion execution generation is invalid")
	}

	capture := &workflowCompletionCapture{activation: request}
	ctx = context.WithValue(ctx, workflowCompletionCaptureContextKey{}, capture)
	if err := s.HandleWorkflowTaskCompleted(ctx, request.Task.RunID, request.Task.ScheduledEventID, request.Commands, request.Task.WorkerIdentity); err != nil {
		return history.WorkflowTaskCompletionAck{}, err
	}
	if !capture.captured {
		return history.WorkflowTaskCompletionAck{
			Accepted:            false,
			ActivationID:        request.Activation.ActivationID,
			CommandDigest:       request.Activation.CommandDigest,
			ExecutionGeneration: request.Activation.ExecutionGeneration,
			StickyGeneration:    request.Task.StickyGeneration,
		}, nil
	}
	return capture.ack, nil
}

// stickyWorker 返回 ctx 里这次完成要绑定 sticky 会话的 Worker：增量路径、ABI v1 且带 Worker 标识时是完成它的 Worker；
// 全量路径返回空，完成事务清除已有的绑定。
func stickyWorker(ctx context.Context) (identity, buildID string) {
	capture, ok := ctx.Value(workflowCompletionCaptureContextKey{}).(*workflowCompletionCapture)
	if !ok || capture == nil {
		return "", ""
	}
	task := capture.activation.Task
	if task.ExecutorABIVersion != history.ExecutorABIVersionV1 || task.WorkerIdentity == "" {
		return "", ""
	}
	return task.WorkerIdentity, task.WorkerBuildID
}

func hasTerminalCommand(commands []history.Command) bool {
	return slices.ContainsFunc(commands, func(command history.Command) bool {
		switch command.Type {
		case history.CmdCompleteWorkflow, history.CmdFailWorkflow, history.CmdCancelWorkflow, history.CmdContinueAsNew:
			return true
		}
		return false
	})
}

// activatedThroughEventID 返回增量激活路径上 Worker 已看到的最后一个事件 ID；全量路径返回 0。
func activatedThroughEventID(ctx context.Context) int64 {
	capture, ok := ctx.Value(workflowCompletionCaptureContextKey{}).(*workflowCompletionCapture)
	if !ok || capture == nil {
		return 0
	}
	return capture.activation.Activation.ActivatedThroughEventID
}

func (s *Server) captureWorkflowTaskCompletion(
	ctx context.Context,
	result execution.WorkflowTaskCompletionResult,
	closeEvent history.Event,
	commandEvents []history.Event,
	commands []history.Command,
	boundSession *sticky.Session,
) error {
	capture, ok := ctx.Value(workflowCompletionCaptureContextKey{}).(*workflowCompletionCapture)
	if !ok || capture == nil || !result.ClosedInserted {
		return nil
	}
	if result.ClosedEventID == 0 {
		return errors.New("workflow completion store omitted authoritative close event ID")
	}
	closeEvent.ID = result.ClosedEventID
	committed := []history.Event{closeEvent}
	for index, eventResult := range result.CommandEvents {
		if index >= len(commandEvents) {
			return fmt.Errorf("workflow completion command result %d has no source event", index)
		}
		if !eventResult.Inserted {
			continue
		}
		event := commandEvents[index]
		event.ID = eventResult.EventID
		committed = append(committed, event)
	}
	// 提交事件 ID 连续，排在 Worker 看到的位置之后；中间可能隔着 Workflow Task 进行期间到达的事实。
	if committed[0].ID <= capture.activation.Activation.ActivatedThroughEventID {
		return fmt.Errorf("workflow completion close event %d is not after activated event %d", committed[0].ID, capture.activation.Activation.ActivatedThroughEventID)
	}
	if err := history.ValidateEventSequence(committed[0].ID-1, committed); err != nil {
		return fmt.Errorf("workflow completion store returned non-contiguous authoritative tail: %w", err)
	}
	terminal := hasTerminalCommand(commands)
	capture.ack = history.WorkflowTaskCompletionAck{
		Accepted:                true,
		CommittedThroughEventID: committed[len(committed)-1].ID,
		CommittedEvents:         committed,
		ActivationID:            capture.activation.Activation.ActivationID,
		CommandDigest:           capture.activation.Activation.CommandDigest,
		ExecutionGeneration:     capture.activation.Activation.ExecutionGeneration,
		StickyGeneration:        capture.activation.Task.StickyGeneration,
		Terminal:                terminal,
	}
	// sticky 会话已随完成事务绑定给这个 Worker：回执带上它的代数，Worker 记进缓存元数据。
	if boundSession != nil {
		capture.ack.StickyGeneration = boundSession.Generation
	}
	capture.captured = true
	return nil
}
