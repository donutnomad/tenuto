package protocol

// WorkflowIDConflictPolicy 是 Workflow 代码里 Update-With-Start 遇到目标 Workflow ID 已有运行中的 Run 时的处理。
// 只有 UseExisting：在运行中的 Run 上执行 Update，与客户端 UpdateWithStartWorkflow 相同。
type WorkflowIDConflictPolicy string

// WorkflowIDConflictPolicyUseExisting 使用运行中的 Run；空值按它处理。
const WorkflowIDConflictPolicyUseExisting WorkflowIDConflictPolicy = "UseExisting"

// NormalizeWorkflowIDConflictPolicy 把空值归一成 UseExisting，拒绝其他取值。
func NormalizeWorkflowIDConflictPolicy(policy WorkflowIDConflictPolicy) (WorkflowIDConflictPolicy, error) {
	switch policy {
	case "", WorkflowIDConflictPolicyUseExisting:
		return WorkflowIDConflictPolicyUseExisting, nil
	}
	return "", InvalidRequestf("unsupported workflow id conflict policy %q: update-with-start uses %q", policy, WorkflowIDConflictPolicyUseExisting)
}

// ServerCapabilityExternalWorkflowV1 是 Server 在 Workflow Task 上声明的能力：它处理 SignalExternalWorkflow 与
// UpdateWithStartWorkflow 命令。没有这项声明的 Server（更早的版本）不认识这两种命令，Worker 不把它们提交给它，
// 而是以 WorkflowTaskFailed 报告需要先升级 Server。
const ServerCapabilityExternalWorkflowV1 = "external-workflow-v1"

// HasServerCapability 报告任务的派发方是否声明了 capability。
func (t Task) HasServerCapability(capability string) bool {
	for _, c := range t.ServerCapabilities {
		if c == capability {
			return true
		}
	}
	return false
}
