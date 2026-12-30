package interpreter

import (
	"context"

	executor2 "github.com/donutnomad/tenuto/internal/executor"
	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/sdk/workflowtype"
)

// Host 带着进程登记的声明类型创建执行器。零值只有内置类型。
type Host struct{ Types *workflowtype.Set }

// NewExecutor 同 NewWorkflowExecutorWithContext。
func (h Host) NewExecutor(ctx context.Context, workflow *program.WorkflowConfig, events []history.Event) *WorkflowExecutor {
	executor := NewWorkflowExecutorWithContext(ctx, workflow, events)
	executor.types = h.Types
	return executor
}

// NewExecutionSession 同包函数 NewExecutionSession。
func (h Host) NewExecutionSession(lifetimeCtx context.Context, workflow *program.WorkflowConfig, executionGeneration int64) executor2.ExecutionSession {
	session := NewExecutionSession(lifetimeCtx, workflow, executionGeneration)
	session.(*workflowExecutionSession).executor.types = h.Types
	return session
}
