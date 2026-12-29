package riskscreens

import (
	"context"

	"github.com/donutnomad/tenuto/docs/examples/shared-flow/approvalflow"
)

// CreateInput 是新建名单的输入。
type CreateInput struct {
	Order approvalflow.Order `json:"order"`
	Name  string             `json:"name"`
}

// UpdateInput 是修改名单的输入。
type UpdateInput struct {
	Order    approvalflow.Order `json:"order"`
	ScreenID string             `json:"screen_id"`
}

// @Activity(type="shared-flow.risk-screen.prepare-create")
func PrepareCreate(_ context.Context, in CreateInput) (approvalflow.PrepareOutput, error) {
	return approvalflow.PrepareOutput{Ticket: "create-" + in.Order.ID}, nil
}

// ApproveCreate 让名单生效。空名称是业务失败，流程随后撤回准备结果。
//
// @Activity(type="shared-flow.risk-screen.approve-create")
func ApproveCreate(_ context.Context, in CreateInput) (approvalflow.StepOutput, error) {
	if in.Name == "" {
		return approvalflow.StepOutput{Failure: "name is required"}, nil
	}
	return approvalflow.StepOutput{}, nil
}

// @Activity(type="shared-flow.risk-screen.reject-create")
func RejectCreate(_ context.Context, _ CreateInput) (approvalflow.StepOutput, error) {
	return approvalflow.StepOutput{}, nil
}

// @Activity(type="shared-flow.risk-screen.prepare-update")
func PrepareUpdate(_ context.Context, in UpdateInput) (approvalflow.PrepareOutput, error) {
	return approvalflow.PrepareOutput{Ticket: "update-" + in.Order.ID}, nil
}

// @Activity(type="shared-flow.risk-screen.approve-update")
func ApproveUpdate(_ context.Context, _ UpdateInput) (approvalflow.StepOutput, error) {
	return approvalflow.StepOutput{}, nil
}

// @Activity(type="shared-flow.risk-screen.reject-update")
func RejectUpdate(_ context.Context, _ UpdateInput) (approvalflow.StepOutput, error) {
	return approvalflow.StepOutput{}, nil
}
