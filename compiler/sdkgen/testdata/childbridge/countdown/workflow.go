package countdown

import (
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type CountIn struct {
	N int64 `json:"n"`
}

type CountOut struct {
	Total int64 `json:"total"`
}

// Countdown 递归启动自己作为子 Workflow：同包桥 ExecuteCountdownChild。
//
// @Workflow(type="countdown")
func Countdown(ctx workflow.Context, in CountIn) (CountOut, error) {
	if in.N == 0 {
		return CountOut{}, nil
	}
	out, err := ExecuteCountdownChild(ctx, CountIn{N: in.N - 1})
	if err != nil {
		return CountOut{}, err
	}
	return CountOut{Total: out.Total + in.N}, nil
}
