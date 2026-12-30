package client

import (
	"context"
	"fmt"
)

// ContextPropagator 把调用方 ctx 里的值带进每个 Activity 的 ctx，例如租户与操作人，对应 Temporal Go SDK 的
// workflow.ContextPropagator。
//
// 值在启动 Workflow（ExecuteWorkflow、SignalWithStartWorkflow、UpdateWithStartWorkflow）与创建 Schedule 时取一次，随 Run
// 保存，重试、continue-as-new、reset 的 Run 与子 Workflow 继承它；Signal、Update 投给运行中的 Run 时不改变它。值以明文存在 Server 的
// 数据库与 WorkflowStarted 事件里，JSON 编码后合计不超过 Server 的载荷上限（缺省 2 MiB）。每个 Activity
// Task 都带着它们。
//
// 启动 Workflow 的 Client 与执行 Activity 的 Worker 所用的 Client 都要配置。方法会被并发调用。
type ContextPropagator interface {
	// Inject 从 ctx 取值写进 header。返回错误时这次调用失败，不启动 Workflow。
	Inject(ctx context.Context, header map[string]string) error
	// Extract 返回带上 header 里的值的 ctx，Activity 函数得到它。Workflow 启动时没有写入的键不在 header 里。
	// 返回错误时这次 attempt 失败，按 Activity 的重试策略处理。
	Extract(ctx context.Context, header map[string]string) (context.Context, error)
}

// header 依次调用各个 ContextPropagator 的 Inject，返回随 Run 保存的值。
func (c *workflowClient) header(ctx context.Context) (map[string]string, error) {
	if len(c.propagators) == 0 {
		return nil, nil
	}
	header := map[string]string{}
	for _, propagator := range c.propagators {
		if err := propagator.Inject(ctx, header); err != nil {
			return nil, fmt.Errorf("client: context propagator: %w", err)
		}
	}
	return header, nil
}
