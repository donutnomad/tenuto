// Package addressbooks 是地址簿的业务包：它的审批 Workflow 与风控名单共用 approvalflow。
package addressbooks

import (
	"github.com/donutnomad/tenuto/docs/examples/shared-flow/approvalflow"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// @Workflow(type="shared-flow.add-address",name="Add Address")
func AddAddress(ctx workflow.Context, in AddInput) (approvalflow.Output, error) {
	options := approvalflow.Options()
	return approvalflow.Run(ctx, in.Order,
		FuncPrepareAdd(ctx, in, options),
		FuncApproveAdd(ctx, in, options),
		FuncRejectAdd(ctx, in, options))
}
