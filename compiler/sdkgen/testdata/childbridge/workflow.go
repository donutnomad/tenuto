package childbridge

import (
	"github.com/donutnomad/tenuto/compiler/sdkgen/testdata/childbridge/transfer"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type SettleIn struct {
	ID string `json:"id"`
	A  int64  `json:"a"`
	B  int64  `json:"b"`
}

type SettleOut struct {
	Result string `json:"result"`
}

// Settle 覆盖跨包桥的调用形态：两个协程里并发调用（= 赋值、带选项），:= 与 if 初始化，按输出字段与失败类型分支。
//
// @Workflow(type="settle")
func Settle(ctx workflow.Context, in SettleIn) (SettleOut, error) {
	var a, b transfer.Out
	var errA, errB error
	wg := workflow.NewWaitGroup(ctx)
	wg.Go(ctx, func(ctx workflow.Context) {
		a, errA = transfer.ExecuteTransferChild(ctx, transfer.In{ID: in.ID + "-a", Amount: in.A})
	})
	wg.Go(ctx, func(ctx workflow.Context) {
		b, errB = transfer.ExecuteTransferChild(ctx, transfer.In{ID: in.ID + "-b", Amount: in.B}, workflow.ChildWorkflowOptions{ParentClosePolicy: workflow.ParentClosePolicyAbandon})
	})
	wg.Wait(ctx)
	if errA != nil {
		if workflow.IsApplicationError(errA, "Declined") {
			return SettleOut{Result: "declined"}, nil
		}
		return SettleOut{}, errA
	}
	if errB != nil {
		return SettleOut{}, errB
	}
	if a.Status != "confirmed" || b.Status != "confirmed" {
		return SettleOut{Result: "partial"}, nil
	}
	last, err := transfer.ExecuteTransferChild(ctx, transfer.In{ID: in.ID + "-fee", Amount: 1})
	if err != nil {
		return SettleOut{}, err
	}
	if _, err := transfer.ExecuteTransferChild(ctx, transfer.In{ID: last.TxID}); err != nil {
		return SettleOut{}, err
	}
	return SettleOut{Result: "settled"}, nil
}
