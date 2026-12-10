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
// @Workflow(type="slots.waiter")
func Waiter(ctx workflow.Context, in Input) (Output, error) {
	var got entity.WaitResult
	err := workflow.UpdateWithStartWorkflow(ctx, workflow.UpdateWithStartWorkflowOptions{
		WorkflowID:   in.EntityID,
		WorkflowType: entity.Type,
		Input:        entity.Input{ID: in.EntityID},
	}, "wait-result").Get(ctx, &got)
	if err != nil {
		return Output{}, err
	}
	return Output{Name: in.Name, Result: got.Result}, nil
}
