// Package releaser 是释放方 Workflow slots.releaser：经 SignalExternalWorkflow 让实体 Workflow 给出结果。
package releaser

import (
	"github.com/donutnomad/tenuto/docs/examples/shared-entity/entity"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// Input 是释放方的输入。
type Input struct {
	EntityID string `json:"entity_id"`
	Result   string `json:"result"`
}

// Output 报告 Signal 已送达。
type Output struct {
	Delivered bool `json:"delivered"`
}

// Releaser 的 Get 返回时 Signal 已写进实体的 History；实体不存在或已结束时 Get 返回错误。
//
// @Workflow(type="slots.releaser")
func Releaser(ctx workflow.Context, in Input) (Output, error) {
	err := workflow.SignalExternalWorkflow(ctx, in.EntityID, "", "finish", entity.FinishSignal{Result: in.Result}).Get(ctx, nil)
	if err != nil {
		return Output{}, err
	}
	return Output{Delivered: true}, nil
}
