package interpreter

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/donutnomad/tenuto/internal/executor"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/sdk/apperror"
	"github.com/donutnomad/tenuto/sdk/workflow"
	"github.com/donutnomad/wlang/capability"
	wlregistry "github.com/donutnomad/wlang/registry"
	"github.com/donutnomad/wlang/types"
)

// ============================================
// 外部 Workflow 操作：SignalExternalWorkflow 与 UpdateWithStartWorkflow
// ============================================
// 调用即产命令（与 ExecuteChildWorkflow 相同），命令与 History 里的 Initiated 事件按 ExternalID（调用在 lane 内的
// 确定性位置，kind "x"）配对。Server 在操作完成后把结果事件（ExternalWorkflowSignaled、SignalExternalWorkflowFailed、
// ExternalWorkflowUpdateCompleted）写回调用方，Future 查 externalResults 报告 ready。ctx 取消时 Future 立即以取消
// 错误结束，不发命令：已提交的操作照常执行，结果事件到达后不再被读取。
// ============================================

// externalResult 是一次外部 Workflow 操作的结果：failure 非 nil 是失败，否则 out 是 Update 的对象结果（Signal 与 null
// 结果为 nil）。nonObject 非空表示 Update 的结果是 JSON 标量或数组（值为它的 Go 类型描述）：Get(ctx, nil) 忽略它，
// 解码进结构体或 map 时报 DataConversionError。
type externalResult struct {
	out       map[string]any
	nonObject string
	failure   *protocol.Failure
}

// externalUpdateResult 把 Update 的 outcome 还原成 Future 的结果：成功载荷可以是任意 JSON，对象按 map 保存（数字按
// json.Number 保持精度），其余只记下类型，由 Get 按目标决定是否报错。
func externalUpdateResult(outcome *protocol.UpdateOutcome) (externalResult, error) {
	if outcome == nil || outcome.Validate() != nil {
		return externalResult{}, errors.New("update outcome is missing or invalid")
	}
	if outcome.Failure != nil {
		return externalResult{failure: outcome.Failure}, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(outcome.Success.Data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return externalResult{}, fmt.Errorf("decode update result: %w", err)
	}
	switch object := value.(type) {
	case nil:
		return externalResult{}, nil
	case map[string]any:
		return externalResult{out: object}, nil
	}
	return externalResult{nonObject: fmt.Sprintf("%T", value)}, nil
}

// SignalExternalWorkflow 产 CmdSignalExternalWorkflow；历史里已有它的 Initiated 时补 shadow 与之配对。
func (api *runtimeWorkflowAPI) SignalExternalWorkflow(ctx workflowContext, workflowID, runID, signalName string, arg any) types.Value {
	id := api.laneKey(ctx, "x")
	command := history.Command{
		Type: history.CmdSignalExternalWorkflow, ExternalID: id, Name: signalName,
		TargetWorkflowID: workflowID, TargetRunID: runID,
	}
	if !api.executor.externalInitiated[id] {
		command.Input = mustRecordToMap(api.level, api.registry, arg)
	}
	return api.startExternal(ctx, id, command)
}

// UpdateWithStartWorkflow 产 CmdUpdateWithStartWorkflow：args 按 handler 的业务参数顺序各编成一个 payload。
func (api *runtimeWorkflowAPI) UpdateWithStartWorkflow(ctx workflowContext, opts workflow.UpdateWithStartWorkflowOptions, updateName string, args ...any) types.Value {
	limit := protocol.MaxActivityIDLength
	if opts.UpdateID == "" {
		limit = maxRunScopedIDLength // Server 用 "<RunID>/<ExternalID>" 作 UpdateID
	}
	id := api.laneKeyWithin(ctx, "x", limit)
	command := history.Command{
		Type: history.CmdUpdateWithStartWorkflow, ExternalID: id, Name: updateName,
		TargetWorkflowID: opts.WorkflowID, WorkflowType: opts.WorkflowType,
		WorkflowIDConflictPolicy: opts.WorkflowIDConflictPolicy, UpdateID: opts.UpdateID,
	}
	if !api.executor.externalInitiated[id] {
		command.Input = mustRecordToMap(api.level, api.registry, opts.Input)
		command.UpdateArgs = make(protocol.Payloads, len(args))
		for i, arg := range args {
			payload, err := encodeHostPayload(api.level, api.registry, arg)
			if err != nil {
				panic(fmt.Errorf("encode argument %d of update %q: %w", i, updateName, err))
			}
			command.UpdateArgs[i] = payload
		}
	}
	return api.startExternal(ctx, id, command)
}

// startExternal 发出命令（历史已有 Initiated 时补 shadow），登记取消并返回 Future。ctx 已取消时不发命令，Future
// 直接以取消错误结束（对标 Temporal：创建即被取消的命令不发出）。
func (api *runtimeWorkflowAPI) startExternal(ctx workflowContext, id string, command history.Command) types.Value {
	e := api.executor
	future := ExternalWorkflowFuture{executor: e, id: id}
	switch {
	case e.externalInitiated[id]:
		e.emitShadow(command)
	case ctx.canceled():
		e.externalCanceled[id] = true
		return types.NewValue("workflow.ExternalWorkflowFuture", future)
	default:
		e.emitCommand(command)
	}
	ctx.onCancel(cancelOp{
		finished: func() bool {
			_, done := e.externalResults[id]
			return done || e.externalCanceled[id]
		},
		cancel: func() { e.externalCanceled[id] = true },
	})
	return types.NewValue("workflow.ExternalWorkflowFuture", future)
}

// ExternalWorkflowFuture 是一次外部 Workflow 操作的结果句柄。
type ExternalWorkflowFuture struct {
	executor *WorkflowExecutor
	id       string
}

// poll 查事实表报告 ready（纯查表），Get 与 selector 桥共用。
func (f ExternalWorkflowFuture) poll() (out map[string]any, failure error, ready bool) {
	if f.executor.externalCanceled[f.id] {
		return nil, workflow.ErrCanceled, true
	}
	result, ok := f.executor.externalResults[f.id]
	if !ok {
		return nil, nil, false
	}
	if result.failure != nil {
		return nil, f.executor.failureError(result.failure), true
	}
	return result.out, nil, true
}

// Get 检查-yield 循环（与 ChildWorkflowFuture.Get 相同）。
func (f ExternalWorkflowFuture) Get(ctx workflowContext, out *map[string]any) error {
	if f.executor == nil {
		return errors.New("workflow executor missing")
	}
	for {
		if output, failure, ready := f.poll(); ready {
			f.executor.progressed()
			if failure != nil {
				return failure
			}
			if out == nil {
				return nil
			}
			if kind := f.executor.externalResults[f.id].nonObject; kind != "" {
				return apperror.FromFailure(protocol.Failure{
					Message:      fmt.Sprintf("update result is a JSON %s, not an object: decode it into a struct or map, or pass nil to Get", kind),
					Type:         "DataConversionError",
					NonRetryable: true,
				}, apperror.JSONDecoder)
			}
			if output != nil {
				*out = output
			}
			return nil
		}
		f.executor.blocked = true
		f.executor.parkOn(executor.DebugWaitExternal, f.id, f.executor.externalUpdateNames[f.id])
	}
}

// AddExternalFuture 累积一个外部 Workflow future case，转调统一入口 addFuture。
func (h selectorHandle) AddExternalFuture(ctx workflowContext, fut any, f any) selectorHandle {
	return h.addFuture(fut, f)
}

// encodeHostPayload 把一个 Workflow 值编成 JSON payload：值里有 record 时按 registry 编出字段（JSON tag 生效），
// 其余直接编码。
func encodeHostPayload(level capability.Level, reg *wlregistry.Registry, v any) (protocol.Payload, error) {
	if level != capability.V1 {
		v = types.UnboxCarrier(v)
	}
	if reg != nil && containsRecord(v) {
		raw, err := reg.EncodeJSONValueAt(level, types.NewValue(types.TAny, v))
		if err != nil {
			return protocol.Payload{}, err
		}
		return protocol.NewJSONPayload(json.RawMessage(raw))
	}
	return protocol.NewJSONPayload(v)
}
