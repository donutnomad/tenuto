// Package transfer 是可复用的子 Workflow custodian.transfer：其他 Workflow 用生成的 ExecuteTransferChild 调用它。
package transfer

import (
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// TransferInput 是一次转账的输入。
type TransferInput struct {
	TransferID string `json:"transfer_id"`
	Amount     int64  `json:"amount"`
}

// TransferOutput 是转账结果：Status 为 confirmed 或 pending_review。
type TransferOutput struct {
	Status string `json:"status"`
	TxID   string `json:"tx_id"`
}

// Transfer 按金额决定结果：超过 10000 拒绝（TransferDeclined），超过 5000 转人工复核，其余直接确认。
//
// @Workflow(type="custodian.transfer")
func Transfer(ctx workflow.Context, in TransferInput) (TransferOutput, error) {
	if in.Amount > 10000 {
		return TransferOutput{}, workflow.NewApplicationError("amount over limit", "TransferDeclined")
	}
	if in.Amount > 5000 {
		return TransferOutput{Status: "pending_review"}, nil
	}
	return TransferOutput{Status: "confirmed", TxID: "tx-" + in.TransferID}, nil
}
