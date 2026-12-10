// Package waiter 是等待方 Workflow slots.waiter：经 UpdateWithStartWorkflow 等实体 Workflow 的结果。
package waiter

import (
	"github.com/donutnomad/tenuto/docs/examples/shared-entity/entity"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// Input 是等待方的输入。
type Input struct {
	EntityID string `json:"entity_id"`
	Name     string `json:"name"`
}

// Output 是等待方拿到的结果。
type Output struct {
	Name   string `json:"name"`
	Result string `json:"result"`
}

// Waiter 在实体没有运行时先启动它，已在运行时复用；结果持久写进 Waiter 的 History，Server 重启、Worker 更换之后照样送达。
//
// 实体在 Handler 完成之前结束（被终止、失败、Continue-As-New）时 Get 返回 AcceptedUpdateCompletedWorkflow：再调用一次
// UpdateWithStartWorkflow，Handler 在运行中或新启动的实体 Run 上再执行一次，所以 Handler 必须幂等。
//
// @Workflow(type="slots.waiter")
func Waiter(ctx workflow.Context, in Input) (Output, error) {
	var got entity.WaitResult
	var err error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		err = workflow.UpdateWithStartWorkflow(ctx, workflow.UpdateWithStartWorkflowOptions{
			WorkflowID:   in.EntityID,
			WorkflowType: entity.Type,
			Input:        entity.Input{ID: in.EntityID},
		}, "wait-result").Get(ctx, &got)
		entityClosed := workflow.IsApplicationError(err, workflow.ErrorTypeAcceptedUpdateCompletedWorkflow)
		if !entityClosed {
			break
		}
	}
	if err != nil {
		return Output{}, err
	}
	return Output{Name: in.Name, Result: got.Result}, nil
}

// maxAttempts 是实体在 Handler 完成前结束时调用方最多尝试的次数。
const maxAttempts = 3
