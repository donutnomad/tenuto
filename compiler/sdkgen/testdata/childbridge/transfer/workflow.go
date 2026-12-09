package transfer

import (
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type In struct {
	ID     string `json:"id"`
	Amount int64  `json:"amount"`
}

type Out struct {
	Status string `json:"status"`
	TxID   string `json:"tx_id"`
}

// @Workflow(type="custodian.transfer")
func Transfer(ctx workflow.Context, in In) (Out, error) {
	if in.Amount > 100 {
		return Out{}, workflow.NewApplicationError("over limit", "Declined")
	}
	return Out{Status: "confirmed", TxID: "tx-" + in.ID}, nil
}
