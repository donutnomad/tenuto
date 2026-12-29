package interpreter

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
)

// ============================================
// 外部 Workflow 操作（SignalExternalWorkflow、UpdateWithStartWorkflow）在解释器里的行为
// ============================================
// - Happy Path: Signal 的命令带目标与参数；ExternalWorkflowSignaled 到达后 Get 返回 nil
// - Happy Path: Update 的命令带目标、启动输入与按 handler 参数编码的 args；结果按结构体解码，字段可比较分支
// - Happy Path: WaitGroup 的两条 lane 并发发起两个 Update，同一批产两条命令；Selector.AddExternalFuture 等第一个结果
// - Error Case: SignalExternalWorkflowFailed、Update 的失败 outcome 在 Get 返回带 type 的错误
// - Error Case: Update 结果是 JSON 标量或数组时，解码进结构体的 Get 返回 DataConversionError
// - Edge Case: Update 结果是 JSON 标量或数组时 Get(ctx, nil) 返回 nil
// - Edge Case: ctx 取消时 Future 以取消错误返回，不产新命令
// - Edge Case: 完整 History 重放两次命令一致，不报非确定性
// ============================================

type extSim struct {
	*cancelSim
}

func newExtSim(t *testing.T, src string) *extSim {
	t.Helper()
	result, err := sdkgen.GenerateFromSource([]byte(src), sdkgen.Options{WorkflowType: "ext-wf", FuncName: "W", Filename: "w.go"})
	if err != nil {
		t.Fatalf("translate: %v", err)
	}
	sim := &extSim{&cancelSim{t: t, wf: result.Workflow}}
	sim.add(history.NewWorkflowStartedEvent(map[string]any{"business": "b1"}, "", "", "", "", 0))
	return sim
}

// decide 执行一次 Workflow Task，把命令落成 Initiated 等命令事件（Server 的 PrepareWorkflowTask 的简化版）。
func (s *extSim) decide() []history.Command {
	s.t.Helper()
	commands, err := NewWorkflowExecutor(s.wf, slices.Clone(s.events)).Execute()
	if err != nil {
		s.t.Fatalf("execute: %v", err)
	}
	s.add(history.Event{WorkflowTaskCompleted: &history.WorkflowTaskCompletedEvent{}})
	for _, command := range commands {
		switch command.Type {
		case history.CmdSignalExternalWorkflow:
			s.add(history.NewSignalExternalWorkflowInitiatedEvent(history.SignalExternalWorkflowInitiatedEvent{
				ExternalID: command.ExternalID, WorkflowID: command.TargetWorkflowID, RunID: command.TargetRunID,
				SignalName: command.Name, Input: command.Input,
			}))
		case history.CmdUpdateWithStartWorkflow:
			s.add(history.NewExternalWorkflowUpdateInitiatedEvent(history.ExternalWorkflowUpdateInitiatedEvent{
				ExternalID: command.ExternalID, WorkflowID: command.TargetWorkflowID, WorkflowType: command.WorkflowType,
				Input: command.Input, UpdateName: command.Name, UpdateID: command.UpdateID, Args: command.UpdateArgs,
			}))
		case history.CmdCompleteWorkflow:
			s.add(history.NewWorkflowCompletedEvent(command.Output))
		case history.CmdCancelWorkflow:
			s.add(history.NewWorkflowCancelledEvent(command.Details))
		case history.CmdFailWorkflow:
			s.add(history.NewWorkflowFailedEvent(command.Error, ""))
		default:
			s.t.Fatalf("unexpected command %s", command.Type)
		}
	}
	return commands
}

func (s *extSim) initiated(externalID string) int64 {
	for _, event := range s.events {
		if e := event.SignalExternalWorkflowInitiated; e != nil && e.ExternalID == externalID {
			return event.ID
		}
		if e := event.ExternalWorkflowUpdateInitiated; e != nil && e.ExternalID == externalID {
			return event.ID
		}
	}
	s.t.Fatalf("external operation %s was never initiated", externalID)
	return 0
}

func (s *extSim) signaled(externalID string) {
	s.add(history.NewExternalWorkflowSignaledEvent(history.ExternalWorkflowSignaledEvent{
		ExternalID: externalID, ScheduledEventID: s.initiated(externalID), WorkflowID: "target", RunID: "target-run",
	}))
}

func (s *extSim) updated(externalID string, outcome protocol.UpdateOutcome) {
	s.add(history.NewExternalWorkflowUpdateCompletedEvent(history.ExternalWorkflowUpdateCompletedEvent{
		ExternalID: externalID, ScheduledEventID: s.initiated(externalID), WorkflowID: "target", RunID: "target-run", Outcome: &outcome,
	}))
}

func successOutcome(t *testing.T, value any) protocol.UpdateOutcome {
	t.Helper()
	payload, err := protocol.NewJSONPayload(value)
	if err != nil {
		t.Fatal(err)
	}
	return protocol.UpdateOutcome{Success: &payload}
}

const extSignalSrc = `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

type Approval struct {
	Approved bool   ` + "`json:\"approved\"`" + `
	By       string ` + "`json:\"by\"`" + `
}

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	id := "custodian.multisig-impl/" + input["business"].(string) + "/eth"
	if err := workflow.SignalExternalWorkflow(ctx, id, "", "approve", Approval{Approved: true, By: "ops"}).Get(ctx, nil); err != nil {
		return map[string]any{"result": "failed", "type": workflow.IsApplicationError(err, workflow.ErrorTypeExternalWorkflowNotFound)}, nil
	}
	return map[string]any{"result": "sent"}, nil
}
`

func TestSignalExternalWorkflowCommandAndResult(t *testing.T) {
	t.Parallel()
	t.Run("signaled", func(t *testing.T) {
		sim := newExtSim(t, extSignalSrc)
		commands := sim.decide()
		if len(commands) != 1 || commands[0].Type != history.CmdSignalExternalWorkflow {
			t.Fatalf("首批应只发 Signal: %+v", commands)
		}
		command := commands[0]
		if command.TargetWorkflowID != "custodian.multisig-impl/b1/eth" || command.TargetRunID != "" || command.Name != "approve" ||
			command.Input["approved"] != true || command.Input["by"] != "ops" || command.ExternalID != "#x1" {
			t.Fatalf("Signal 命令 = %+v", command)
		}
		if again := sim.decide(); len(again) != 0 {
			t.Fatalf("没有结果之前不应产新命令: %+v", again)
		}
		sim.signaled(command.ExternalID)
		done := sim.decide()
		complete, ok := findCompleteCmd(done)
		if !ok || complete.Output["result"] != "sent" {
			t.Fatalf("投递后应完成: %+v", done)
		}
		assertReplayStable(t, sim.cancelSim)
	})
	t.Run("failed", func(t *testing.T) {
		sim := newExtSim(t, extSignalSrc)
		command := sim.decide()[0]
		sim.add(history.NewSignalExternalWorkflowFailedEvent(history.SignalExternalWorkflowFailedEvent{
			ExternalID: command.ExternalID, ScheduledEventID: sim.initiated(command.ExternalID),
			Failure: &protocol.Failure{Message: "workflow not found", Type: "ExternalWorkflowNotFound", NonRetryable: true},
		}))
		complete, ok := findCompleteCmd(sim.decide())
		if !ok || complete.Output["result"] != "failed" || complete.Output["type"] != true {
			t.Fatalf("目标不存在时 Get 应返回带 type 的错误: %+v", complete)
		}
		assertReplayStable(t, sim.cancelSim)
	})
}

const extUpdateSrc = `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

type DeployInput struct {
	Business string ` + "`json:\"business\"`" + `
	Chain    string ` + "`json:\"chain\"`" + `
}

type DeployRequest struct {
	Requester string ` + "`json:\"requester\"`" + `
}

type DeployResult struct {
	Status  string ` + "`json:\"status\"`" + `
	Address string ` + "`json:\"address\"`" + `
	Block   int64  ` + "`json:\"block\"`" + `
}

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	business := input["business"].(string)
	var out DeployResult
	err := workflow.UpdateWithStartWorkflow(ctx, workflow.UpdateWithStartWorkflowOptions{
		WorkflowID:               "custodian.multisig-impl/" + business + "/eth",
		WorkflowType:             "custodian.multisig-impl",
		Input:                    DeployInput{Business: business, Chain: "eth"},
		WorkflowIDConflictPolicy: workflow.WorkflowIDConflictPolicyUseExisting,
	}, "await-deployed", DeployRequest{Requester: "payout"}, "eth").Get(ctx, &out)
	if err != nil {
		if workflow.IsApplicationError(err, "DeployFailed") {
			return map[string]any{"result": "deploy-failed"}, nil
		}
		return map[string]any{"result": "error", "message": err.Error()}, nil
	}
	if out.Status == "deployed" && out.Block > 9007199254740993 {
		return map[string]any{"result": "ok", "address": out.Address}, nil
	}
	return map[string]any{"result": "other", "status": out.Status}, nil
}
`

func TestUpdateWithStartWorkflowCommandAndResult(t *testing.T) {
	t.Parallel()
	start := func(t *testing.T) (*extSim, history.Command) {
		sim := newExtSim(t, extUpdateSrc)
		commands := sim.decide()
		if len(commands) != 1 || commands[0].Type != history.CmdUpdateWithStartWorkflow {
			t.Fatalf("首批应只发 Update-With-Start: %+v", commands)
		}
		command := commands[0]
		if command.TargetWorkflowID != "custodian.multisig-impl/b1/eth" || command.WorkflowType != "custodian.multisig-impl" ||
			command.Name != "await-deployed" || command.WorkflowIDConflictPolicy != protocol.WorkflowIDConflictPolicyUseExisting ||
			command.Input["business"] != "b1" || command.Input["chain"] != "eth" {
			t.Fatalf("Update 命令 = %+v", command)
		}
		if len(command.UpdateArgs) != 2 || string(command.UpdateArgs[0].Data) != `{"requester":"payout"}` || string(command.UpdateArgs[1].Data) != `"eth"` {
			t.Fatalf("Update 参数 = %s", command.UpdateArgs)
		}
		return sim, command
	}
	t.Run("struct result", func(t *testing.T) {
		sim, command := start(t)
		sim.updated(command.ExternalID, successOutcome(t, json.RawMessage(`{"status":"deployed","address":"0xabc","block":9007199254740995}`)))
		complete, ok := findCompleteCmd(sim.decide())
		if !ok || complete.Output["result"] != "ok" || complete.Output["address"] != "0xabc" {
			t.Fatalf("结果应按结构体解码并分支（大整数精确）: %+v", complete)
		}
		assertReplayStable(t, sim.cancelSim)
	})
	t.Run("handler failure", func(t *testing.T) {
		sim, command := start(t)
		sim.updated(command.ExternalID, protocol.UpdateOutcome{Failure: &protocol.Failure{Message: "out of gas", Type: "DeployFailed"}})
		complete, ok := findCompleteCmd(sim.decide())
		if !ok || complete.Output["result"] != "deploy-failed" {
			t.Fatalf("handler 失败应返回带 type 的错误: %+v", complete)
		}
	})
	t.Run("non-object result into a struct", func(t *testing.T) {
		sim, command := start(t)
		sim.updated(command.ExternalID, successOutcome(t, "plain"))
		complete, ok := findCompleteCmd(sim.decide())
		if !ok || complete.Output["result"] != "error" || !strings.Contains(complete.Output["message"].(string), "not an object") {
			t.Fatalf("非对象结果解码进结构体应返回错误: %+v", complete)
		}
	})
	t.Run("non-object result ignored by Get(ctx, nil)", func(t *testing.T) {
		for _, result := range []any{"plain", 42, []string{"a", "b"}} {
			sim := newExtSim(t, extUpdateIgnoreResultSrc)
			command := sim.decide()[0]
			sim.updated(command.ExternalID, successOutcome(t, result))
			complete, ok := findCompleteCmd(sim.decide())
			if !ok || complete.Output["result"] != "ok" {
				t.Fatalf("结果 %v：Get(ctx, nil) 应返回 nil: %+v", result, complete)
			}
			assertReplayStable(t, sim.cancelSim)
		}
	})
}

const extUpdateIgnoreResultSrc = `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	err := workflow.UpdateWithStartWorkflow(ctx, workflow.UpdateWithStartWorkflowOptions{
		WorkflowID:   "counter/" + input["business"].(string),
		WorkflowType: "counter",
	}, "increment").Get(ctx, nil)
	if err != nil {
		return map[string]any{"result": "error", "message": err.Error()}, nil
	}
	return map[string]any{"result": "ok"}, nil
}
`

const extConcurrentSrc = `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	results := map[string]any{}
	wg := workflow.NewWaitGroup(ctx)
	for _, chain := range []string{"eth", "tron"} {
		c := chain
		wg.Go(ctx, func(ctx workflow.Context) {
			var out map[string]any
			err := workflow.UpdateWithStartWorkflow(ctx, workflow.UpdateWithStartWorkflowOptions{
				WorkflowID: "impl/" + c, WorkflowType: "impl", Input: map[string]any{"chain": c},
			}, "await").Get(ctx, &out)
			if err != nil {
				results[c] = err.Error()
				return
			}
			results[c] = out["address"]
		})
	}
	wg.Wait(ctx)
	first := ""
	sig := workflow.SignalExternalWorkflow(ctx, "a", "", "go", map[string]any{})
	other := workflow.SignalExternalWorkflow(ctx, "b", "", "go", map[string]any{})
	sel := workflow.NewSelector(ctx)
	sel.AddExternalFuture(ctx, sig, func(f workflow.ExternalWorkflowFuture) { first = "a" })
	sel.AddExternalFuture(ctx, other, func(f workflow.ExternalWorkflowFuture) { first = "b" })
	sel.Select(ctx)
	results["first"] = first
	return results, nil
}
`

func TestExternalWorkflowConcurrentAndSelector(t *testing.T) {
	t.Parallel()
	sim := newExtSim(t, extConcurrentSrc)
	commands := sim.decide()
	if len(commands) != 2 || commands[0].Type != history.CmdUpdateWithStartWorkflow || commands[1].Type != history.CmdUpdateWithStartWorkflow ||
		commands[0].ExternalID == commands[1].ExternalID {
		t.Fatalf("两条 lane 应在同一批各发一个 Update: %+v", commands)
	}
	sim.updated(commands[1].ExternalID, successOutcome(t, map[string]any{"address": "T2"}))
	if again := sim.decide(); len(again) != 0 {
		t.Fatalf("一个 lane 未完成时不应继续: %+v", again)
	}
	sim.updated(commands[0].ExternalID, protocol.UpdateOutcome{Failure: &protocol.Failure{Message: "closed", Type: protocol.UpdateFailureTypeWorkflowClosed}})
	signals := sim.decide()
	if len(signals) != 2 || signals[0].Type != history.CmdSignalExternalWorkflow || signals[1].TargetWorkflowID != "b" {
		t.Fatalf("WaitGroup 之后应发两个 Signal: %+v", signals)
	}
	sim.signaled(signals[1].ExternalID)
	complete, ok := findCompleteCmd(sim.decide())
	if !ok || complete.Output["first"] != "b" || complete.Output[commands[1].Input["chain"].(string)] != "T2" ||
		complete.Output[commands[0].Input["chain"].(string)] != "closed" {
		t.Fatalf("output = %+v", complete.Output)
	}
	assertReplayStable(t, sim.cancelSim)
}

const extCancelSrc = `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

func W(ctx workflow.Context, input map[string]any) error {
	err := workflow.UpdateWithStartWorkflow(ctx, workflow.UpdateWithStartWorkflowOptions{
		WorkflowID: "impl/eth", WorkflowType: "impl", Input: map[string]any{},
	}, "await").Get(ctx, nil)
	return err
}
`

func TestUpdateWithStartWorkflowCallerCancelled(t *testing.T) {
	t.Parallel()
	sim := newExtSim(t, extCancelSrc)
	expectCommands(t, sim.decide(), "UpdateWithStartWorkflow()")
	sim.requestCancel()
	expectCommands(t, sim.decide(), "CancelWorkflow()")
	assertReplayStable(t, sim.cancelSim)
}
