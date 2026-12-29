package interpreter

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
)

// Signal 不带参数（arg 为 nil）时照常发出并完成。
func TestSignalExternalWorkflowNilArg(t *testing.T) {
	t.Parallel()
	sim := newExtSim(t, `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	if err := workflow.SignalExternalWorkflow(ctx, "t", "", "ping", nil).Get(ctx, nil); err != nil {
		return nil, err
	}
	return map[string]any{"result": "sent"}, nil
}
`)
	commands := sim.decide()
	if len(commands) != 1 || commands[0].Type != history.CmdSignalExternalWorkflow {
		t.Fatalf("commands = %+v", commands)
	}
	sim.signaled(commands[0].ExternalID)
	complete, ok := findCompleteCmd(sim.decide())
	if !ok || complete.Output["result"] != "sent" {
		t.Fatalf("complete = %+v", complete)
	}
	assertReplayStable(t, sim.cancelSim)
}

// Update 名放在变量里；整数类型的结果参与比较与运算。
const updateVarNameSrc = `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

type Res struct {
	Count int64 ` + "`json:\"count\"`" + `
}

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	name := input["business"].(string)
	var out Res
	if err := workflow.UpdateWithStartWorkflow(ctx, workflow.UpdateWithStartWorkflowOptions{WorkflowID: "c", WorkflowType: "counter"}, name).Get(ctx, &out); err != nil {
		return map[string]any{"result": "error", "message": err.Error()}, nil
	}
	if out.Count == 7 {
		return map[string]any{"result": "seven", "next": out.Count + 1}, nil
	}
	return map[string]any{"result": "other"}, nil
}
`

func TestUpdateWithStartResultNonConstName(t *testing.T) {
	t.Parallel()
	sim := newExtSim(t, updateVarNameSrc)
	commands := sim.decide()
	sim.updated(commands[0].ExternalID, successOutcome(t, json.RawMessage(`{"count":7}`)))
	complete, ok := findCompleteCmd(sim.decide())
	if !ok || complete.Output["result"] != "seven" || fmt.Sprint(complete.Output["next"]) != "8" {
		t.Fatalf("complete = %+v", complete)
	}
}

// 同一个 Update 名在两处调用、结果类型不同。
const updateTwoTypesSrc = `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

type A struct {
	Count int64 ` + "`json:\"count\"`" + `
}

type B struct {
	Count string ` + "`json:\"count\"`" + `
}

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	var a A
	if err := workflow.UpdateWithStartWorkflow(ctx, workflow.UpdateWithStartWorkflowOptions{WorkflowID: "c1", WorkflowType: "counter"}, "get").Get(ctx, &a); err != nil {
		return map[string]any{"result": "error-a", "message": err.Error()}, nil
	}
	var b B
	if err := workflow.UpdateWithStartWorkflow(ctx, workflow.UpdateWithStartWorkflowOptions{WorkflowID: "c2", WorkflowType: "other"}, "get").Get(ctx, &b); err != nil {
		return map[string]any{"result": "error-b", "message": err.Error()}, nil
	}
	return map[string]any{"result": "ok", "a": a.Count + 1, "b": b.Count + "!"}, nil
}
`

func TestUpdateWithStartSameNameDifferentResultTypes(t *testing.T) {
	t.Parallel()
	sim := newExtSim(t, updateTwoTypesSrc)
	commands := sim.decide()
	sim.updated(commands[0].ExternalID, successOutcome(t, json.RawMessage(`{"count":7}`)))
	commands = sim.decide()
	if len(commands) != 1 {
		t.Fatalf("commands = %+v", commands)
	}
	sim.updated(commands[0].ExternalID, successOutcome(t, json.RawMessage(`{"count":"x"}`)))
	complete, ok := findCompleteCmd(sim.decide())
	if !ok || complete.Output["result"] != "ok" || fmt.Sprint(complete.Output["a"]) != "8" || complete.Output["b"] != "x!" {
		t.Fatalf("complete = %+v", complete)
	}
}

// SDK 的 ErrorType 常量直接出现在表达式里。
func TestSDKErrorTypeConstantsInExpressions(t *testing.T) {
	t.Parallel()
	sim := newExtSim(t, `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	kinds := []string{workflow.ErrorTypeExternalWorkflowNotFound, workflow.ErrorTypeExternalWorkflowClosed, workflow.ErrorTypeExternalWorkflowRequestRejected, workflow.ErrorTypeAcceptedUpdateCompletedWorkflow, workflow.ErrorTypeUnknownUpdate}
	const local = "UnknownUpdate"
	return map[string]any{"k": kinds, "l": local}, nil
}
`)
	complete, ok := findCompleteCmd(sim.decide())
	if !ok || fmt.Sprint(complete.Output["k"]) != "[ExternalWorkflowNotFound ExternalWorkflowClosed ExternalWorkflowRequestRejected AcceptedUpdateCompletedWorkflow UnknownUpdate]" || complete.Output["l"] != "UnknownUpdate" {
		t.Fatalf("complete = %+v", complete)
	}
}

// 包级常量取 SDK 常量的值（v1.0.0 写法）：单文件生成也要折叠，不能留成运行时找不到的变量引用。
func TestPackageConstOfSDKErrorType(t *testing.T) {
	t.Parallel()
	sim := newExtSim(t, `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

const notFound = workflow.ErrorTypeExternalWorkflowNotFound

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	err := workflow.SignalExternalWorkflow(ctx, "t", "", "ping", map[string]any{}).Get(ctx, nil)
	return map[string]any{"nf": workflow.IsApplicationError(err, notFound)}, nil
}
`)
	command := sim.decide()[0]
	sim.add(history.NewSignalExternalWorkflowFailedEvent(history.SignalExternalWorkflowFailedEvent{
		ExternalID: command.ExternalID, ScheduledEventID: sim.initiated(command.ExternalID),
		Failure: &protocol.Failure{Message: "nf", Type: "ExternalWorkflowNotFound", NonRetryable: true},
	}))
	complete, ok := findCompleteCmd(sim.decide())
	if !ok || complete.Output["nf"] != true {
		t.Fatalf("complete = %+v", complete)
	}
}

// 函数内的常量取 SDK 常量的值。
func TestLocalConstOfSDKErrorType(t *testing.T) {
	t.Parallel()
	sim := newExtSim(t, `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	const notFound = workflow.ErrorTypeExternalWorkflowNotFound
	err := workflow.SignalExternalWorkflow(ctx, "t", "", "ping", map[string]any{}).Get(ctx, nil)
	return map[string]any{"nf": workflow.IsApplicationError(err, notFound)}, nil
}
`)
	command := sim.decide()[0]
	sim.add(history.NewSignalExternalWorkflowFailedEvent(history.SignalExternalWorkflowFailedEvent{
		ExternalID: command.ExternalID, ScheduledEventID: sim.initiated(command.ExternalID),
		Failure: &protocol.Failure{Message: "nf", Type: "ExternalWorkflowNotFound", NonRetryable: true},
	}))
	complete, ok := findCompleteCmd(sim.decide())
	if !ok || complete.Output["nf"] != true {
		t.Fatalf("complete = %+v", complete)
	}
}

// 常量的其他写法：经本包常量链、带相同类型、与 SDK 常量拼接、本包具名类型，都按 Go 的值执行。
func TestConstFormsDerivedFromSDKConstants(t *testing.T) {
	t.Parallel()
	sim := newExtSim(t, `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

type Kind string

const (
	base             = workflow.ErrorTypeUnknownUpdate
	chained          = base
	policy   workflow.ParentClosePolicy = workflow.ParentClosePolicyAbandon
	suffixed         = workflow.ErrorTypeUnknownUpdate + "!"
	kind     Kind    = Kind(workflow.ErrorTypeExternalWorkflowClosed)
	size     int64   = int64(len(workflow.ErrorTypeUnknownUpdate))
)

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	const local = chained
	return map[string]any{"c": local, "p": policy, "s": suffixed, "k": string(kind), "n": size + 1}, nil
}
`)
	complete, ok := findCompleteCmd(sim.decide())
	if !ok || complete.Output["c"] != "UnknownUpdate" || fmt.Sprint(complete.Output["p"]) != "abandon" ||
		complete.Output["s"] != "UnknownUpdate!" || complete.Output["k"] != "ExternalWorkflowClosed" || fmt.Sprint(complete.Output["n"]) != "14" {
		t.Fatalf("complete = %+v", complete)
	}
}
