package client

import (
	"context"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/runtimeapi"
)

// SignalWorkflowOptions 是 SignalWorkflowWithOptions 的参数。
type SignalWorkflowOptions struct {
	// WorkflowID 与 RunID 寻址目标 Run；RunID 为空时发给 Workflow ID 的当前 Run。
	WorkflowID string
	RunID      string
	// SignalName 是 workflow.WaitSignal 等待的名字。
	SignalName string
	// Arg 编码成 JSON 对象，可以为 nil。
	Arg any
	// RequestID 是 Signal 的幂等键：Server 在同一个 Run 上对同一个 RequestID 只记一条 WorkflowSignaled，重复的请求
	// 照常返回成功。至多 protocol.MaxRequestIDLength（128）字节的合法 UTF-8；为空时 SDK 生成一个，只覆盖这一次调用的
	// 传输层重试。把 MQ 消息 ID 之类的业务键传进来，重投的消息就不会再记一条 Signal。
	RequestID string
}

// SignalWithStartWorkflowOptions 是 SignalWithStartWorkflowWithOptions 的参数。
type SignalWithStartWorkflowOptions struct {
	// WorkflowID 是目标 Workflow ID；为空时 SDK 生成一个 UUID。
	WorkflowID string
	// SignalName 与 SignalArg 是发送的 Signal，SignalArg 编码成 JSON 对象，可以为 nil。
	SignalName string
	SignalArg  any
	// StartWorkflowOptions、WorkflowType 与 WorkflowArgs 是没有运行中的 Run 时启动用的规格，同 SignalWithStartWorkflow。
	StartWorkflowOptions StartWorkflowOptions
	WorkflowType         string
	WorkflowArgs         []any
	// RequestID 是启动与 Signal 共用的幂等键，长度与字符要求同 SignalWorkflowOptions.RequestID；为空时 SDK 生成一个。
	// 重复的请求在 Workflow ID 的当前 Run（含已结束的）或它的链首已记过这个 RequestID 的 Signal 时返回那个 Run，不再
	// 启动、不再记 Signal。
	RequestID string
}

func (c *workflowClient) SignalWorkflow(ctx context.Context, workflowID, runID, signalName string, arg any) error {
	return c.SignalWorkflowWithOptions(ctx, SignalWorkflowOptions{WorkflowID: workflowID, RunID: runID, SignalName: signalName, Arg: arg})
}

func (c *workflowClient) SignalWorkflowWithOptions(ctx context.Context, options SignalWorkflowOptions) error {
	if options.SignalName == "" {
		return errors.New("client: signal name is required")
	}
	requestID, err := signalRequestID(options.RequestID)
	if err != nil {
		return err
	}
	input, err := encodeObject("signal argument", []any{options.Arg})
	if err != nil {
		return err
	}
	// request ID 在发送之前确定：传输层重试的重发在 Server 上只记一条 Signal。
	return mapError(callOther, c.workflows().SignalWorkflow(ctx, runtimeapi.WorkflowRuntimeInteractionRequest{
		Namespace: c.namespace, WorkflowID: options.WorkflowID, RunID: options.RunID, Name: options.SignalName,
		Input: input, RequestID: requestID,
	}))
}

func (c *workflowClient) SignalWithStartWorkflow(ctx context.Context, workflowID, signalName string, signalArg any,
	options StartWorkflowOptions, workflowType string, workflowArgs ...any,
) (WorkflowRun, error) {
	return c.SignalWithStartWorkflowWithOptions(ctx, SignalWithStartWorkflowOptions{
		WorkflowID: workflowID, SignalName: signalName, SignalArg: signalArg,
		StartWorkflowOptions: options, WorkflowType: workflowType, WorkflowArgs: workflowArgs,
	})
}

func (c *workflowClient) SignalWithStartWorkflowWithOptions(ctx context.Context, options SignalWithStartWorkflowOptions) (WorkflowRun, error) {
	if options.SignalName == "" {
		return nil, errors.New("client: signal name is required")
	}
	if options.WorkflowType == "" {
		return nil, errors.New("client: workflow type is required")
	}
	workflowID, start := options.WorkflowID, options.StartWorkflowOptions
	if start.ID != "" && start.ID != workflowID {
		return nil, errors.New("client: StartWorkflowOptions.ID must be empty or equal to workflowID")
	}
	if start.WorkflowIDConflictPolicy != WorkflowIDConflictPolicyUnspecified {
		return nil, errors.New("client: SignalWithStartWorkflow always signals the running execution; leave WorkflowIDConflictPolicy unspecified")
	}
	requestID, err := signalRequestID(options.RequestID)
	if err != nil {
		return nil, err
	}
	signalInput, err := encodeObject("signal argument", []any{options.SignalArg})
	if err != nil {
		return nil, err
	}
	startInput, err := encodeObject("workflow input", options.WorkflowArgs)
	if err != nil {
		return nil, err
	}
	header, err := c.header(ctx)
	if err != nil {
		return nil, err
	}
	if workflowID == "" {
		workflowID = newID()
	}
	resp, err := c.workflows().SignalWithStart(ctx, runtimeapi.WorkflowRuntimeSignalWithStartRequest{
		Namespace: c.namespace, WorkflowType: options.WorkflowType, WorkflowID: workflowID,
		StartInput: startInput, SignalName: options.SignalName, SignalInput: signalInput, RequestID: requestID,
		Header: header,
	})
	if err != nil {
		return nil, mapError(callStart, err)
	}
	return &workflowRun{client: c, workflowID: resp.WorkflowID, runID: resp.RunID}, nil
}

// signalRequestID 校验调用方给出的 Signal 幂等键（Server 只限制长度；JSON 传输会把非法 UTF-8 换成 U+FFFD，不同的
// 键可能变成同一个，这里一并拒绝），为空时生成一个。
func signalRequestID(requestID string) (string, error) {
	if requestID == "" {
		return newID(), nil
	}
	if len(requestID) > protocol.MaxRequestIDLength {
		return "", fmt.Errorf("client: request ID is longer than %d bytes", protocol.MaxRequestIDLength)
	}
	if !utf8.ValidString(requestID) {
		return "", errors.New("client: request ID is not valid UTF-8")
	}
	return requestID, nil
}

func (c *workflowClient) CancelWorkflow(ctx context.Context, workflowID, runID string) error {
	return mapError(callOther, c.workflows().CancelWorkflow(ctx, runtimeapi.WorkflowRuntimeCancelRequest{
		Namespace: c.namespace, WorkflowID: workflowID, RunID: runID,
	}))
}

func (c *workflowClient) TerminateWorkflow(ctx context.Context, workflowID, runID, reason string) error {
	return mapError(callOther, c.workflows().TerminateWorkflow(ctx, runtimeapi.WorkflowRuntimeTerminateRequest{
		Namespace: c.namespace, WorkflowID: workflowID, RunID: runID, Reason: reason,
	}))
}

func (c *workflowClient) QueryWorkflow(ctx context.Context, workflowID, runID, queryType string, args ...any) (EncodedValue, error) {
	if queryType == "" {
		return nil, errors.New("client: query type is required")
	}
	input, err := encodeObject("query argument", args)
	if err != nil {
		return nil, err
	}
	result, err := c.workflows().QueryWorkflow(ctx, runtimeapi.WorkflowRuntimeInteractionRequest{
		Namespace: c.namespace, WorkflowID: workflowID, RunID: runID, Name: queryType, Input: input,
	})
	if err != nil {
		return nil, mapError(callOther, err)
	}
	if result.QueryRejected {
		return nil, &QueryFailedError{QueryType: queryType, Message: result.QueryError}
	}
	return objectValue{value: result.QueryResult, unmarshalers: c.unmarshalers}, nil
}
