package execution

import (
	"sync/atomic"
	"time"

	"github.com/donutnomad/tenuto/protocol/history"
)

// ============================================
// 子 Workflow 与 Run 关闭后的动作做成投递意图（D13）
// ============================================
// 四种种类（RunTaskKind），行与产生事实的事务同事务写入（锁层级 L3，叶子），事务外的动作由提交副本的快路径执行并在成功后
// 删行，快路径没有做完（进程退出、出错）时由扫描器按 fire_at 执行。行只存键，动作所需的数据在投递时从 state 与 History
// 重建；每个动作在目标 Run 的锁下按 state 判重，所以快路径与扫描器重复执行只生效一次。
//
//	种类                 行的 run_id  scheduled_event_id               写入事务                                    动作
//	child_start          父 Run       父 ChildWorkflowStarted 事件 ID  父 WFT 完成事务（StartChild 命令）          建子 Run 并回写父 Run 的子关联
//	child_cancel         父 Run       同上（子关联的主键）             父 WFT 完成事务（RequestCancelChild 命令）  对子 Workflow 的当前 Run 写取消请求
//	child_close          子 Run       子 Run 的 ParentScheduledEventID 子 Run 的终态事务                           在父 Run 事务里记子关闭并调度父 WFT
//	parent_close_policy  父 Run       0（一个 Run 只关闭一次）         父 Run 的终态事务（含 continue-as-new、重试） 按子关联的策略处理仍在运行的子 Run
//
// 行在 Run 终态时随 closePendingStates 的 DeleteRunTasks 一并删除（父 Run 已终态：未建的子 Run 不再建、取消请求不再发），
// 所以 child_close 与 parent_close_policy 在它之后写入。
//
// 版本：N 具备读取与执行，不写这些行；本版本（N+1）写入（childOutboxDefault 为 true）。行只在全部副本都已是 N 之后写入：
// N 之前的扫描器遇到不认识的种类只记 WARN 并推后，不执行也不删除。恢复路径（recoverParentLinks、recoverChildWorkflows、
// reconcileClosedRun 与子 Run 的 recoverParentClosePolicy）降为审计：找到仍要做的动作时补做、记 WARN 与计数
// tenuto.recovery.child_repairs，正常恒为 0。
// ============================================

// childOutboxDefault 是生产的写入开关：版本 N 为 false，N+1（本版本）为 true。测试用 SetChildOutboxForTest(false)
// 模拟 N 版副本。
const childOutboxDefault = true

var childOutbox atomic.Bool

func init() { childOutbox.Store(childOutboxDefault) }

// SetChildOutboxForTest 打开或关闭四种种类的写入，返回恢复函数。它改的是进程级开关，调用它的测试不能并行。
func SetChildOutboxForTest(enabled bool) (restore func()) {
	previous := childOutbox.Swap(enabled)
	return func() { childOutbox.Store(previous) }
}

// ChildOutboxEnabled 报告产生事实的事务是否写这四种行；快路径据此决定成功后是否删行。
func ChildOutboxEnabled() bool { return childOutbox.Load() }

// ChildStartIntentKey 是父 Run 上 scheduledEventID 这个子关联的 child_start 行的键。
func ChildStartIntentKey(parentRunID string, scheduledEventID int64) RunTaskKey {
	return RunTaskKey{RunID: parentRunID, Kind: RunTaskChildStart, ScheduledEventID: scheduledEventID}
}

// ChildCancelIntentKey 是父 Run 上 scheduledEventID 这个子关联的 child_cancel 行的键。
func ChildCancelIntentKey(parentRunID string, scheduledEventID int64) RunTaskKey {
	return RunTaskKey{RunID: parentRunID, Kind: RunTaskChildCancel, ScheduledEventID: scheduledEventID}
}

// ChildCloseIntentKey 是子 Run 的 child_close 行的键。
func ChildCloseIntentKey(child *Run) RunTaskKey {
	return RunTaskKey{RunID: child.ID, Kind: RunTaskChildClose, ScheduledEventID: child.ParentScheduledEventID}
}

// ParentClosePolicyIntentKey 是 Run 的 parent_close_policy 行的键。
func ParentClosePolicyIntentKey(runID string) RunTaskKey {
	return RunTaskKey{RunID: runID, Kind: RunTaskParentClosePolicy}
}

// IsChildRunTask 报告 kind 是不是四种子 Workflow 与关闭后动作的种类。
func IsChildRunTask(kind RunTaskKind) bool {
	switch kind {
	case RunTaskChildStart, RunTaskChildCancel, RunTaskChildClose, RunTaskParentClosePolicy:
		return true
	}
	return false
}

// enqueueChildIntent 写父 Run run 的 child_start 或 child_cancel 行，开关关闭时什么也不写。
func enqueueChildIntent(tx ExecutionTx, key RunTaskKey, run *Run, now time.Time) error {
	if !childOutbox.Load() {
		return nil
	}
	return tx.UpsertRunTask(&RunTask{RunTaskKey: key, Namespace: run.Namespace, FireAt: now.Add(RunTaskFastPathGrace)})
}

// enqueueRunClosed 在 Run 终态事务里、closePendingStates 之后写它的关闭后动作：
//   - parent_close_policy：Run 仍有未结束的子 Workflow 等待（execution state 的 OpenWaits）时写；continue-as-new、重试与 reset
//     终止同样写，子 Workflow 属于关闭的那个 Run；
//   - child_close：notifyParent 为真、Run 是子 Workflow 的 Run 且状态不是 ContinuedAsNew（接续 Run 的终态才向父 Run 传播）时写。
//     失败后由重试 Run 接续、reset 终止的 Run 不向父 Run 传播，调用方传 false。
//
// FireAt 取存储时钟加快路径宽限（RunTask.FireAt 的零值）。
func enqueueRunClosed(tx ExecutionTx, run *Run, status history.Status, notifyParent bool) error {
	if !childOutbox.Load() {
		return nil
	}
	state, err := tx.GetWorkflowExecutionStateForUpdate(run.ID)
	if err != nil {
		return err
	}
	for _, wait := range state.OpenWaits {
		if wait.Type == WaitingChildWorkflow {
			if err := tx.UpsertRunTask(&RunTask{RunTaskKey: ParentClosePolicyIntentKey(run.ID), Namespace: run.Namespace}); err != nil {
				return err
			}
			break
		}
	}
	if notifyParent && run.ParentRunID != "" && run.ParentScheduledEventID != 0 && status != history.StatusContinuedAsNew {
		return tx.UpsertRunTask(&RunTask{RunTaskKey: ChildCloseIntentKey(run), Namespace: run.Namespace})
	}
	return nil
}
