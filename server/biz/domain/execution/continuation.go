package execution

import (
	"time"

	"github.com/donutnomad/tenuto/protocol/history"
)

// NewContinuedRun starts a new History branch while preserving the pinned
// definition and execution deadline. ContinueAsNew resets the attempt.
func NewContinuedRun(old *Run, newID, namespace, workflowType, configVersion string, input map[string]any, now time.Time) *Run {
	next := NewRun(NewRunOptions{
		ID: newID, Namespace: namespace, WorkflowID: old.WorkflowID,
		WorkflowType: workflowType, WorkflowConfigVersion: configVersion,
		FirstRunID: old.FirstRunID, ContinuedRunID: old.ID, Input: input,
		SearchAttributes: old.SearchAttributes, Header: old.Header, DeadlineAt: old.DeadlineAt,
		Attempt: 1,
		// 子工作流 continue-as-new 后沿用父关联：接续链最后一个 run 的终态才传播给父 run。
		ParentRunID: old.ParentRunID, ParentChildID: old.ParentChildID,
		ParentScheduledEventID: old.ParentScheduledEventID,
		CreatedAt:              now,
	})
	inheritRunUpgradeState(next, old)
	return next
}

// CommitContinuedRun 建接续 Run next（经 CommitStartedRun，current 从旧 Run 切到它）并把旧 Run 置为 ContinuedAsNew。
// 调用方在写入 WorkflowContinuedAsNew 的同一个事务里调用它：终态事件、旧 Run 的状态与接续 Run 一起提交。
// 旧 Run 用 GetRunForUpdate 在锁下重读，next 的有效策略取旧 Run 此刻的值。
func CommitContinuedRun(tx ExecutionTx, oldRunID string, next *Run, treeID, branchID string, started history.Event) error {
	old, err := tx.GetRunForUpdate(oldRunID)
	if err != nil {
		return err
	}
	next.inheritPolicy(old)
	if err := CommitStartedRun(tx, next, oldRunID, treeID, branchID, started); err != nil {
		return err
	}
	return closeRun(tx, old, history.StatusContinuedAsNew, nil, false)
}

// inheritPolicy 让派生 Run 采用 old 的有效策略与来源，返回是否有改动。派生 Run 在事务之前按旧 Run 的读取结果构造，
// 提交它的事务用锁下读到的旧 Run 调用它，期间提交的 set-policy 因此不会丢失。
func (r *Run) inheritPolicy(old *Run) bool {
	if !r.inheritsPolicyOf(old) || r.Policy == old.Policy && r.PolicySource == old.PolicySource {
		return false
	}
	r.setPolicy(old.Policy)
	r.setPolicySource(old.PolicySource)
	return true
}

// inheritsPolicyOf 报告派生 Run 是否沿用 old 的策略：set-policy 写入的策略沿用到任何类型，取自定义的策略只沿用到
// 同一 Workflow Type。
func (r *Run) inheritsPolicyOf(old *Run) bool {
	return old.Policy != "" && (r.WorkflowType == old.WorkflowType || old.PolicySource == PolicySourceRunOverride)
}

// inheritRunUpgradeState 让 CAN/retry/reset 派生 Run 继承内容策略与固定路由快照。
// original 保留整条 lineage 的启动来源；target 不因新内容版本或新配置而改变。continue-as-new 换 Workflow Type 时
// original、target 与取自定义的策略描述的是旧类型的程序，留空，由 ApplyStartPolicy 按新类型的定义写入。
func inheritRunUpgradeState(next, old *Run) {
	if next.inheritsPolicyOf(old) {
		next.Policy = old.Policy
		next.PolicySource = old.PolicySource
	}
	if next.WorkflowType == old.WorkflowType {
		next.OriginalWorkflowConfigVersion = old.OriginalWorkflowConfigVersion
		next.TargetWorkerIdentity = old.TargetWorkerIdentity
	}
}
