package addressbooks

import (
	"context"

	"github.com/donutnomad/tenuto/docs/examples/shared-flow/approvalflow"
)

// AddInput 是新增地址的输入。
type AddInput struct {
	Order   approvalflow.Order `json:"order"`
	Address string             `json:"address"`
}

// @Activity(type="shared-flow.address-book.prepare-add")
func PrepareAdd(_ context.Context, in AddInput) (approvalflow.PrepareOutput, error) {
	return approvalflow.PrepareOutput{Ticket: "add-" + in.Order.ID}, nil
}

// @Activity(type="shared-flow.address-book.approve-add")
func ApproveAdd(_ context.Context, _ AddInput) (approvalflow.StepOutput, error) {
	return approvalflow.StepOutput{}, nil
}

// @Activity(type="shared-flow.address-book.reject-add")
func RejectAdd(_ context.Context, _ AddInput) (approvalflow.StepOutput, error) {
	return approvalflow.StepOutput{}, nil
}
