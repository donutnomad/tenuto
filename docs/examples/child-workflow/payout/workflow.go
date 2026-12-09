// Package payout 是父 Workflow：并发筛查收付双方，再发起转账，按子 Workflow 的输出字段分支。
package payout

import (
	"github.com/donutnomad/tenuto/docs/examples/child-workflow/riskscreen"
	"github.com/donutnomad/tenuto/docs/examples/child-workflow/transfer"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// PayoutInput 是一次付款请求。
type PayoutInput struct {
	PayoutID string `json:"payout_id"`
	From     string `json:"from"`
	To       string `json:"to"`
	Amount   int64  `json:"amount"`
}

// PayoutOutput 是付款结果：Result 为 paid、review、blocked 或 declined。
type PayoutOutput struct {
	Result string `json:"result"`
	TxID   string `json:"tx_id"`
}

// Payout 用 WaitGroup 的协程并发筛查付款方与收款方，两个子 Workflow 在同一个 Workflow Task 里启动；
// 都通过后调用转账子 Workflow，按 out.Status 分支。
//
// @Workflow(type="payout")
func Payout(ctx workflow.Context, in PayoutInput) (PayoutOutput, error) {
	var fromVerdict, toVerdict string
	var screenErr error
	wg := workflow.NewWaitGroup(ctx)
	wg.Go(ctx, func(ctx workflow.Context) {
		out, err := riskscreen.ExecuteRiskScreenChild(ctx, riskscreen.ScreenInput{Account: in.From})
		if err != nil {
			screenErr = err
			return
		}
		fromVerdict = out.Verdict
	})
	wg.Go(ctx, func(ctx workflow.Context) {
		out, err := riskscreen.ExecuteRiskScreenChild(ctx, riskscreen.ScreenInput{Account: in.To})
		if err != nil {
			screenErr = err
			return
		}
		toVerdict = out.Verdict
	})
	wg.Wait(ctx)
	if screenErr != nil {
		return PayoutOutput{}, screenErr
	}
	if fromVerdict != "pass" || toVerdict != "pass" {
		return PayoutOutput{Result: "blocked"}, nil
	}

	out, err := transfer.ExecuteTransferChild(ctx, transfer.TransferInput{TransferID: in.PayoutID, Amount: in.Amount})
	if err != nil {
		if workflow.IsApplicationError(err, "TransferDeclined") {
			return PayoutOutput{Result: "declined"}, nil
		}
		return PayoutOutput{}, err
	}
	if out.Status == "confirmed" {
		return PayoutOutput{Result: "paid", TxID: out.TxID}, nil
	}
	return PayoutOutput{Result: "review"}, nil
}
