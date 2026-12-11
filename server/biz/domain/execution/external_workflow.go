package execution

import (
	"errors"
	"fmt"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
)

// ============================================
// 外部 Workflow 操作：SignalExternalWorkflow 与 UpdateWithStartWorkflow
// ============================================
// 命令落成调用方 History 里的 Initiated 事件（命令事件，事件 ID 即调度事件 ID），同一个 WFT 完成事务按 Initiated 写一行
// 投递意图（L3），种类与键：
//
//	种类             行的 run_id  scheduled_event_id   动作
//	external_signal  调用方 Run   Initiated 事件 ID     向目标写 Signal（RequestID 由调用方 Run 与事件 ID 确定），写回结果
//	external_update  调用方 Run   Initiated 事件 ID     对目标执行 Update-With-Start（UpdateID 记在 Initiated 里），等 Update
//	                                                    完成后写回结果
//
// Initiated 让 execution state 的 OpenWaits 记一项等待（WaitingExternalSignal / WaitingExternalUpdate），结果事件
// （ExternalWorkflowSignaled、SignalExternalWorkflowFailed、ExternalWorkflowUpdateCompleted）删除它：动作按它判断还有没有
// 事要做，不扫描 History。结果在写回它的事务里决定：写进 History 时随事件删除，调用方 WFT started、结果进缓冲区时由准入
// 立即删除（ApplyBufferedEvent），之后各执行者读到操作已结束，绑定与写回都不再发生。结果事件按调度事件 ID 去重
// （history.DedupeKey，跨 History 与缓冲区），快路径、扫描器与另一个副本重复写回只落一条。调用方 Run 结束时行随
// DeleteRunTasks 删除，尚未完成的操作不再写回（目标不受影响）。
//
// 动作需要的目标、名字与参数从 Initiated 事件读取（一次按事件 ID 的点读），Update 的结果从目标 Run 按 UpdateID 的去重键
// 索引读取；哪个 Run 接受了这次 Update 记在操作记录表里（见下）。
//
// 目标 Run 绑定（BindExternalTarget）：Signal 在投递之前、Update 在被接受之后把目标 Run ID 记在调用方 execution state
// 的这项等待上（OpenWaits 的 ChildRunID，与子 Workflow 记子 Run 相同），之后的重试只认这个 Run。绑定按执行者读到的旧值
// 比较后再写（调用方 state 的锁内），并发的执行者（快路径、扫描器、另一个副本）里后到的改认先到者的绑定。
//
// Signal 先查绑定的 Run 是否已按 RequestID 记下（已记下即已投递，不因它之后结束报 ExternalWorkflowClosed，也不再投给接续
// Run）。绑定的 Run 在投递前结束且没有记下时：按 Workflow ID 寻址的重新解析 current Run、重新绑定后投递，指定 Run ID 的
// 写回 ExternalWorkflowClosed。失败只在绑定仍是执行者读到的那个时写回（RecordExternalResultIfBound）。
//
// Update：接受它的事务同时按操作的 RequestID 写一行操作记录（RecordExternalUpdateRun，tenuto_external_update_runs），
// 同一次操作至多被一个 Run 接受；执行者先点读记录，有记录就绑定并在记录的 Run 上取结果。请求失败（没有被接受）的写回同样
// 在调用方的事务里以调用方 Run 写下这行记录（RecordExternalUpdateFailure）：失败与接受争同一个主键，先写下的生效，读快照
// 之后停顿的执行者不会在失败写回之后再让目标接受这次 Update，失败也不会写在一次已有的接受之后。绑定之后只在这个 Run 上
// 等结果，Run 结束而 Update 没有完成时按 AcceptedUpdateCompletedWorkflow 写回，不再对 Workflow ID 执行 Update-With-Start；例外是
// 绑定的 Run 被 Reset 终止、Reset 把同一次接受带进了新 Run：绑定按旧值比较后改到新 Run，在那里取 Handler 的结果。新 Run
// 只取 Reset 终止绑定的 Run 时写在 WorkflowTerminated 上的 ResetRunID（v1.2.4 起写入），一次走一步；同一次接受按
// WorkflowUpdateAccepted.RequestID 认（接受外部 Update 时写入操作的 RequestID，Reset 原样复制）：新 Run 上这条事件的
// RequestID 与绑定 Run 上的相同且非空才跟随。其余情况（不是被 Reset 终止、Reset 没带进这次接受、之后另一个请求用同一个
// UpdateID 被接受、接受事件没有 RequestID）按 AcceptedUpdateCompletedWorkflow 写回。记录随接受它的 Run 在保留期删除。
//
// Reset 同样把已投递的 Signal 搬到新 Run（带同一个 RequestID）：这是操作者发起的重放，不是重复投递，调用方的结果不变。
// ============================================

const (
	// RunTaskExternalSignal 与 RunTaskExternalUpdate 是外部 Workflow 操作的投递意图种类。
	RunTaskExternalSignal RunTaskKind = "external_signal"
	RunTaskExternalUpdate RunTaskKind = "external_update"
)

// IsExternalRunTask 报告 kind 是不是外部 Workflow 操作的种类。
func IsExternalRunTask(kind RunTaskKind) bool {
	return kind == RunTaskExternalSignal || kind == RunTaskExternalUpdate
}

const (
	WaitingExternalSignal WaitingType = "external_signal"
	WaitingExternalUpdate WaitingType = "external_update"
)

// ErrBadExternalWorkflowAttributes 表示 Workflow 发出的外部 Workflow 命令属性不合法（目标为空、名字为空、超长、
// 冲突策略不支持）。
var ErrBadExternalWorkflowAttributes = errors.New("bad external workflow attributes")

// WorkflowTaskFailedCauseBadExternalWorkflowAttributes 是外部 Workflow 命令被拒绝时 WorkflowTaskFailed 的 cause。
const WorkflowTaskFailedCauseBadExternalWorkflowAttributes = "bad_external_workflow_attributes"

// ExternalRequestID 是 Signal 投递的幂等键：同一次 SignalExternalWorkflow 重复投递只记一条 WorkflowSignaled。
func ExternalRequestID(callerRunID string, scheduledEventID int64) string {
	return fmt.Sprintf("external:%s:%d", callerRunID, scheduledEventID)
}

// ExternalUpdateID 是命令没有给出 UpdateID 时 Server 生成的幂等键：调用方 Run 与调用位置确定一个 Update。
func ExternalUpdateID(callerRunID, externalID string) string {
	return callerRunID + "/" + externalID
}

// BindExternalTarget 在调用方 Run 的事务里（持调用方 execution state 的锁）把 scheduledEventID 这次外部 Workflow 操作的
// 绑定从 expected 换成 targetRunID，返回换完之后的绑定。当前绑定不等于 expected（另一个执行者先绑定了）时不写，返回
// 当前绑定：调用方改认它，不向别的 Run 投递。调用方已结束或这次操作已有结果时不写，pending 为 false。
func BindExternalTarget(tx ExecutionTx, callerRunID string, scheduledEventID int64, expected, targetRunID string) (bound string, pending bool, err error) {
	state, err := tx.GetWorkflowExecutionStateForUpdate(callerRunID)
	if errors.Is(err, ErrRunNotFound) {
		return "", false, nil
	}
	if err != nil || !ExternalOperationPending(state, scheduledEventID) {
		return "", false, err
	}
	if current := ExternalTargetRunID(state, scheduledEventID); current != expected || current == targetRunID {
		return current, true, nil
	}
	return targetRunID, true, tx.SetExternalTargetRunID(callerRunID, scheduledEventID, targetRunID)
}

// ExternalUpdateRecordedError 表示这次外部 Update 操作已由另一个 Run 接受（RecordExternalUpdateRun 发现的记录）：
// 接受它的事务回滚，调用方改在 RunID 上取结果。
type ExternalUpdateRecordedError struct {
	RunID string
}

func (e *ExternalUpdateRecordedError) Error() string {
	return "external update already accepted by run " + e.RunID
}

// RecordExternalUpdateRun 在目标 Run 接受外部 Update 的同一个事务里记下「操作 requestID 由 runID 接受」
// （tenuto_external_update_runs，主键 request_id）。另一个 Run 已记下这次操作时返回 *ExternalUpdateRecordedError，
// 事务回滚：同一次操作至多被一个 Run 接受，与执行者是否停顿、调用方 state 上的绑定是否写成无关。
func RecordExternalUpdateRun(tx ExecutionTx, requestID, runID string) error {
	recorded, _, err := tx.InsertExternalUpdateRun(requestID, runID)
	if err != nil || recorded == runID {
		return err
	}
	return &ExternalUpdateRecordedError{RunID: recorded}
}

// ExternalTargetRunID 返回 scheduledEventID 这次外部 Workflow 操作绑定的目标 Run，没有绑定时为空。
func ExternalTargetRunID(state *WorkflowExecutionState, scheduledEventID int64) string {
	return state.OpenWaits[scheduledEventID].ChildRunID
}

// ExternalSignalDedupeKey 是目标 Run 上按 RequestID 记下的 WorkflowSignaled 的去重键。
func ExternalSignalDedupeKey(requestID string) string {
	event := history.NewWorkflowSignaledEvent("", nil)
	event.WorkflowSignaled.RequestID = requestID
	key, _ := history.DedupeKey(event)
	return key
}

// ExternalIntentKey 是调用方 Run 上一次外部 Workflow 操作的投递意图的键。
func ExternalIntentKey(runID string, kind RunTaskKind, scheduledEventID int64) RunTaskKey {
	return RunTaskKey{RunID: runID, Kind: kind, ScheduledEventID: scheduledEventID}
}

// validateExternalCommand 校验外部 Workflow 命令的属性。
func validateExternalCommand(runID string, command history.Command) error {
	if command.TargetWorkflowID == "" {
		return fmt.Errorf("%w: %s %s has an empty workflow id", ErrBadExternalWorkflowAttributes, command.Type, command.ExternalID)
	}
	if command.Name == "" {
		return fmt.Errorf("%w: %s %s has an empty signal or update name", ErrBadExternalWorkflowAttributes, command.Type, command.ExternalID)
	}
	errs := []error{
		protocol.CheckLength("external id", command.ExternalID, protocol.MaxActivityIDLength),
		protocol.CheckLength("workflow id", command.TargetWorkflowID, protocol.MaxWorkflowIDLength),
		protocol.CheckLength("run id", command.TargetRunID, protocol.MaxWorkflowIDLength),
	}
	if command.Type == history.CmdUpdateWithStartWorkflow {
		if command.WorkflowType == "" {
			errs = append(errs, errors.New("workflow type is empty"))
		}
		updateID := command.UpdateID
		if updateID == "" {
			updateID = ExternalUpdateID(runID, command.ExternalID)
		}
		_, policyErr := protocol.NormalizeWorkflowIDConflictPolicy(command.WorkflowIDConflictPolicy)
		errs = append(errs,
			protocol.CheckLength("workflow type", command.WorkflowType, protocol.MaxWorkflowTypeLength),
			protocol.CheckLength("update id", updateID, protocol.MaxUpdateIDLength),
			policyErr,
		)
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("%w: %s %s: %w", ErrBadExternalWorkflowAttributes, command.Type, command.ExternalID, err)
	}
	return nil
}

// externalInitiatedEvent 是外部 Workflow 命令的 Initiated 事件；Update 的参数按规范形式保存，UpdateID 为空时生成。
func externalInitiatedEvent(runID string, command history.Command) (history.Event, error) {
	if command.Type == history.CmdSignalExternalWorkflow {
		return history.NewSignalExternalWorkflowInitiatedEvent(history.SignalExternalWorkflowInitiatedEvent{
			ExternalID: command.ExternalID, WorkflowID: command.TargetWorkflowID, RunID: command.TargetRunID,
			SignalName: command.Name, Input: command.Input,
		}), nil
	}
	args := command.UpdateArgs
	if args == nil {
		args = protocol.Payloads{}
	}
	args, err := protocol.NormalizePayloads(args)
	if err != nil {
		return history.Event{}, fmt.Errorf("%w: update %q args: %w", ErrBadExternalWorkflowAttributes, command.Name, err)
	}
	updateID := command.UpdateID
	if updateID == "" {
		updateID = ExternalUpdateID(runID, command.ExternalID)
	}
	return history.NewExternalWorkflowUpdateInitiatedEvent(history.ExternalWorkflowUpdateInitiatedEvent{
		ExternalID: command.ExternalID, WorkflowID: command.TargetWorkflowID, WorkflowType: command.WorkflowType,
		Input: command.Input, UpdateName: command.Name, UpdateID: updateID, Args: args,
	}), nil
}

// externalRunTaskKind 是外部 Workflow 命令对应的投递意图种类。
func externalRunTaskKind(command history.Command) RunTaskKind {
	if command.Type == history.CmdSignalExternalWorkflow {
		return RunTaskExternalSignal
	}
	return RunTaskExternalUpdate
}

// ExternalOperationPending 报告调用方 Run 上 scheduledEventID 这次外部 Workflow 操作是否还要做：Run 未结束、操作仍在
// OpenWaits 里，即结果还没有写回。结果写进 History 或缓冲区的同一个事务把这项等待移出 OpenWaits（写进缓冲区时见
// closeExternalWait），此后各执行者读到它不再 pending，绑定（BindExternalTarget）与写回都不再发生。
func ExternalOperationPending(state *WorkflowExecutionState, scheduledEventID int64) bool {
	if state == nil || state.IsTerminal() {
		return false
	}
	wait, ok := state.OpenWaits[scheduledEventID]
	return ok && (wait.Type == WaitingExternalSignal || wait.Type == WaitingExternalUpdate)
}

// RecordExternalResult 在调用方 Run 的事务里写回外部 Workflow 操作的结果事件。调用方已结束、或这次操作已经有结果时不写；
// 结果事件按调度事件 ID 去重，重复写回只落一条。返回是否写入：写入时调用方在同一事务里调度 Workflow Task。
func RecordExternalResult(tx ExecutionTx, run *Run, treeID, branchID string, event history.Event) (bool, error) {
	state, err := tx.GetWorkflowExecutionStateForUpdate(run.ID)
	if err != nil {
		return false, err
	}
	if !ExternalOperationPending(state, event.FlatScheduledEventID()) {
		return false, nil
	}
	_, inserted, err := tx.AppendIdempotent(run.ID, treeID, branchID, event)
	return inserted, err
}

// RecordExternalUpdateFailure 在调用方 Run 的事务里写回外部 Update 的请求失败（Update-With-Start 没有被接受：类型没有
// 登记、Update 被拒绝等）。条件是这次操作还没有被任何 Run 接受：同一个事务以调用方 Run 写下操作记录
// （InsertExternalUpdateRun，与接受它的事务争同一个主键）。记录已存在时不写失败，返回记录里接受它的 Run，调用方改在那个
// Run 上取结果；写下之后，晚到的执行者的 Update-With-Start 在接受它的事务里撞上这条记录（RecordExternalUpdateRun）而回滚。
// 失败与接受因此只有一个生效。调用方已结束或这次操作已有结果时不写。
func RecordExternalUpdateFailure(tx ExecutionTx, run *Run, treeID, branchID string, event history.Event, requestID string) (acceptedBy string, inserted bool, err error) {
	state, err := tx.GetWorkflowExecutionStateForUpdate(run.ID)
	if err != nil || !ExternalOperationPending(state, event.FlatScheduledEventID()) {
		return "", false, err
	}
	recorded, decided, err := tx.InsertExternalUpdateRun(requestID, run.ID)
	if err != nil || !decided {
		return recorded, false, err
	}
	_, inserted, err = tx.AppendIdempotent(run.ID, treeID, branchID, event)
	return "", inserted, err
}

// RecordExternalResultIfBound 与 RecordExternalResult 相同，另要求这次操作的绑定仍是 bound（在调用方 state 的锁内核对）：
// 绑定已被另一个执行者改掉时不写，返回当前绑定。Signal 写回失败之前用它：另一个执行者可能已在新绑定的 Run 上投递。
func RecordExternalResultIfBound(tx ExecutionTx, run *Run, treeID, branchID string, event history.Event, bound string) (current string, inserted bool, err error) {
	state, err := tx.GetWorkflowExecutionStateForUpdate(run.ID)
	if err != nil {
		return "", false, err
	}
	scheduledEventID := event.FlatScheduledEventID()
	if !ExternalOperationPending(state, scheduledEventID) {
		return bound, false, nil
	}
	if current := ExternalTargetRunID(state, scheduledEventID); current != bound {
		return current, false, nil
	}
	_, inserted, err = tx.AppendIdempotent(run.ID, treeID, branchID, event)
	return bound, inserted, err
}

// CheckPendingExternalOperations 拒绝分叉点上尚未完成的外部 Workflow 操作：reset 出的 Run 没有它们的投递意图，结果不会
// 写回。与 CheckPendingChildWorkflows 一样按保留的 History 判定。
func CheckPendingExternalOperations(events []history.Event, resetNodeID int64) error {
	open := map[int64]bool{}
	for _, event := range events {
		if event.ID > resetNodeID {
			continue
		}
		switch {
		case event.SignalExternalWorkflowInitiated != nil, event.ExternalWorkflowUpdateInitiated != nil:
			open[event.ID] = true
		case history.IsExternalWorkflowResultEventType(event.EventType()):
			delete(open, event.FlatScheduledEventID())
		}
	}
	if len(open) > 0 {
		return protocol.InvalidRequestf("cannot reset: pending external workflow signals or updates exist at reset point")
	}
	return nil
}
