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

// Store 是地址簿的存储，由 Worker 进程注入。
type Store interface {
	Save(ctx context.Context, orderID, address string) error
}

// Service 持有 Activity 的依赖：@Activity 写在它的方法上，Worker 用 RegisterServiceActivities 登记一个实例。
type Service struct {
	Store Store
}

// @Activity(type="shared-flow.address-book.prepare-add")
func (s *Service) PrepareAdd(_ context.Context, in AddInput) (approvalflow.PrepareOutput, error) {
	return approvalflow.PrepareOutput{Ticket: "add-" + in.Order.ID}, nil
}

// @Activity(type="shared-flow.address-book.approve-add")
func (s *Service) ApproveAdd(ctx context.Context, in AddInput) (approvalflow.StepOutput, error) {
	return approvalflow.StepOutput{}, s.Store.Save(ctx, in.Order.ID, in.Address)
}

// @Activity(type="shared-flow.address-book.reject-add")
func (s *Service) RejectAdd(_ context.Context, _ AddInput) (approvalflow.StepOutput, error) {
	return approvalflow.StepOutput{}, nil
}
