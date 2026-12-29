// Package riskscreens 是风控名单的业务包：新建与修改各有一个审批 Workflow，和它们的 Activity 放在一起，
// 流程来自 approvalflow。
package riskscreens

import (
	"github.com/donutnomad/tenuto/docs/examples/shared-flow/approvalflow"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// @Workflow(type="shared-flow.create-risk-screen",name="Create Risk Screen")
func CreateRiskScreen(ctx workflow.Context, in CreateInput) (approvalflow.Output, error) {
	options := approvalflow.Options()
	return approvalflow.Run(ctx, in.Order,
		FuncPrepareCreate(ctx, in, options),
		FuncApproveCreate(ctx, in, options),
		FuncRejectCreate(ctx, in, options))
}

// @Workflow(type="shared-flow.update-risk-screen",name="Update Risk Screen")
func UpdateRiskScreen(ctx workflow.Context, in UpdateInput) (approvalflow.Output, error) {
	options := approvalflow.Options()
	return approvalflow.Run(ctx, in.Order,
		FuncPrepareUpdate(ctx, in, options),
		FuncApproveUpdate(ctx, in, options),
		FuncRejectUpdate(ctx, in, options))
}
