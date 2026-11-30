package execution

import (
	"github.com/donutnomad/tenuto/protocol"
)

// ValidateWorkflowTaskToken 校验 token 与请求一致，并按 execution state 的执行代数与激活做 fence。sticky 会话只决定
// 路由，不参与 fence（对标 Temporal RespondWorkflowTaskCompleted 只校验 scheduled / started event ID、attempt 与 stamp）：
// 激活 ID 已唯一标识开始的那次执行，持有陈旧缓存的 Worker 由增量的连续性校验与按 Workflow Task 分批追赶保证正确。
func ValidateWorkflowTaskToken(task protocol.Task, runID string, scheduledEventID int64, states interface {
	GetWorkflowExecutionState(runID string) (*WorkflowExecutionState, error)
}) error {
	if task.Type != protocol.TaskTypeWorkflow {
		return protocol.InvalidRequestf("task token type %s is invalid for workflow task", task.Type)
	}
	if task.RunID != runID || task.ScheduledEventID != scheduledEventID {
		return protocol.InvalidRequestf("workflow task token does not match request")
	}
	if task.ExecutionGeneration <= 0 {
		return protocol.InvalidRequestf("workflow task token has no execution generation")
	}
	state, err := states.GetWorkflowExecutionState(runID)
	if err != nil {
		return err
	}
	if state.ExecutionGeneration != task.ExecutionGeneration {
		return protocol.InvalidRequestf("workflow task token generation fence is stale")
	}
	if task.ActivationID != "" && state.CurrentActivationID != task.ActivationID {
		return protocol.InvalidRequestf("workflow task activation fence is stale")
	}
	return nil
}
