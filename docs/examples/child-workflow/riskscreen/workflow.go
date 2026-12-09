// Package riskscreen 是可复用的子 Workflow custodian.risk-screen：其他 Workflow 用生成的 ExecuteRiskScreenChild 调用它。
package riskscreen

import (
	"strings"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// ScreenInput 是待筛查的账户。
type ScreenInput struct {
	Account string `json:"account"`
}

// ScreenOutput 是筛查结论：Verdict 为 pass 或 block。
type ScreenOutput struct {
	Verdict string `json:"verdict"`
}

// RiskScreen 拦截 blocked 开头的账户。
//
// @Workflow(type="custodian.risk-screen")
func RiskScreen(ctx workflow.Context, in ScreenInput) (ScreenOutput, error) {
	if strings.HasPrefix(in.Account, "blocked") {
		return ScreenOutput{Verdict: "block"}, nil
	}
	return ScreenOutput{Verdict: "pass"}, nil
}
