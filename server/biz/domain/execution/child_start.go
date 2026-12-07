package execution

import (
	"errors"
	"time"

	"github.com/donutnomad/tenuto/protocol/history"
)

type ChildStart struct {
	ParentRunID      string
	ChildID          string
	ChildRunID       string
	ScheduledEventID int64
	Namespace        string
	WorkflowType     string
	ConfigVersion    string
	Input            map[string]any
}

// ChildWorkflowID is the workflow ID of the child started by one parent Run
// under one child ID. Every child owns its ID, so children of one workflow
// type never compete for the current-run pointer of that type; restarting the
// same child start resolves to the same ID.
func ChildWorkflowID(parentRunID, childID string) string {
	return parentRunID + "/" + childID
}

// NewChildRun starts the child's first attempt on its own History branch.
// request.WorkflowType names the child's workflow type.
func NewChildRun(request ChildStart, now time.Time) *Run {
	return NewRun(NewRunOptions{
		ID: request.ChildRunID, Namespace: request.Namespace,
		WorkflowID:            ChildWorkflowID(request.ParentRunID, request.ChildID),
		WorkflowType:          request.WorkflowType,
		WorkflowConfigVersion: request.ConfigVersion, ParentRunID: request.ParentRunID,
		ParentChildID: request.ChildID, ParentScheduledEventID: request.ScheduledEventID,
		Input: request.Input, Attempt: 1, CreatedAt: now,
	})
}

// MarkStarted records that the child Run exists. A terminal child state stays
// authoritative during recovery races; the result reports whether the state
// changed.
func (s *ChildWorkflowState) MarkStarted(childRunID string, now time.Time) bool {
	if s.IsTerminal() {
		return false
	}
	s.setStatus(ChildWorkflowStatusEnums.Started)
	s.setChildRunID(childRunID)
	s.setUpdatedAt(now)
	return true
}

// MarkChildStarted advances the parent's child state inside the transaction
// that creates the child Run, so the child Run and the parent's Started state
// commit together. 父 Run 已终态时（子 Run 由慢的快路径或扫描器在父 Run 关闭之后才建好，父 Run 的策略处理看不到它）
// 同一事务写父 Run 的 parent_close_policy 行，崩溃窗口由这行承载，不再等审计。
func MarkChildStarted(tx ExecutionTx, request ChildStart, now time.Time) error {
	if err := enqueueLateChildPolicy(tx, request.ParentRunID, now); err != nil {
		return err
	}
	state, found, err := tx.GetChildWorkflowStateForUpdate(request.ParentRunID, request.ScheduledEventID)
	if err != nil {
		return err
	}
	if !found {
		state = &ChildWorkflowState{
			RunID: request.ParentRunID, ScheduledEventID: request.ScheduledEventID,
			ChildID: request.ChildID, WorkflowType: request.WorkflowType,
			WorkflowConfigVersion: request.ConfigVersion, Input: request.Input,
			CreatedAt: now,
		}
	}
	if !state.MarkStarted(request.ChildRunID, now) {
		return nil
	}
	return tx.UpsertChildWorkflowState(state)
}

// enqueueLateChildPolicy 在父 Run 已终态时写它的 parent_close_policy 行（同键已有行时改写 fire_at）。先取父 Run 的 L1
// 再读 state：与父 Run 的终态事务互斥，读到未终态时父 Run 的终态事务晚于本事务提交，它的策略处理看得到这个子 Run；
// 读到已终态时父 Run 的处理可能早于本事务提交而看不到它，由这行兜底。L1 先于子关联行（L2）与投递意图行（L3），
// 与关闭传播的先子后父一致，不是锁序例外。父 Run 已被保留期清理（不存在）时没有策略要做。
func enqueueLateChildPolicy(tx ExecutionTx, parentRunID string, now time.Time) error {
	if !childOutbox.Load() {
		return nil
	}
	parent, err := tx.GetRunForUpdate(parentRunID)
	if errors.Is(err, ErrRunNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if !history.IsTerminalStatus(parent.Status) {
		return nil
	}
	return tx.UpsertRunTask(&RunTask{RunTaskKey: ParentClosePolicyIntentKey(parentRunID), Namespace: parent.Namespace, FireAt: now.Add(RunTaskFastPathGrace)})
}
