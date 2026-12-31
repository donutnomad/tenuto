// Package flows 是 sdk/tenutotest 自己测试用的 Workflow 与 Activity。
package flows

import "context"

// Amount 是带自定义编码的金额，测试替身与真实 Activity 的编解码一致。
type Amount struct{ Cents int64 }

// ChargeInput 是扣款入参。
type ChargeInput struct {
	OrderID string `json:"order_id"`
	Amount  int64  `json:"amount"`
	Money   Amount `json:"money"`
}

// ChargeOutput 是扣款结果。
type ChargeOutput struct {
	Receipt string `json:"receipt"`
	Amount  int64  `json:"amount"`
}

// Key 是单个非结构体参数。
type Key string

// @Activity(type="flows.charge",queue="flows")
func Charge(_ context.Context, in ChargeInput) (ChargeOutput, error) {
	return ChargeOutput{Receipt: "real-" + in.OrderID, Amount: in.Amount}, nil
}

// Ledger 以方法提供 Activity。
type Ledger struct{ Prefix string }

// @Activity(type="flows.record",queue="flows")
func (l *Ledger) Record(_ context.Context, in ChargeInput) (ChargeOutput, error) {
	return ChargeOutput{Receipt: l.Prefix + in.OrderID}, nil
}

// @Activity(type="flows.notify",queue="flows")
func Notify(_ context.Context, orderID string, urgent bool) error {
	return nil
}

// @Activity(type="flows.load",queue="flows")
func Load(_ context.Context, key Key) (ChargeOutput, error) {
	return ChargeOutput{Receipt: string(key)}, nil
}
