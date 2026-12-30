// Package flows 是 json_carrier_test.go 用的 Workflow。
package flows

import (
	"math/big"
	"time"

	"github.com/donutnomad/tenuto/sdk/workflow"
	"github.com/shopspring/decimal"
)

type Money struct {
	D decimal.Decimal `json:"d"`
	B *big.Int        `json:"b"`
}

// Box 是自带 JSON 编码、写成对象的类型，能作整个结果。
type Box struct{ n int }

func (b Box) MarshalJSON() ([]byte, error)     { panic("never called") }
func (b *Box) UnmarshalJSON(data []byte) error { panic("never called") }

// @Workflow(type="activity")
func Activity(ctx workflow.Context) (map[string]any, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
	var out Money
	if err := workflow.ExecuteActivity(ctx, "a", map[string]any{}).Get(ctx, &out); err != nil {
		return map[string]any{"err": err.Error(), "kept": out.D.String()}, nil
	}
	return map[string]any{"sum": out.D.Add(out.D).String()}, nil
}

// @Workflow(type="pass")
func Pass(ctx workflow.Context, in Money) (map[string]any, error) {
	return map[string]any{"d": in.D}, nil
}

// @Workflow(type="child")
func Child(ctx workflow.Context) (map[string]any, error) {
	var out Money
	if err := workflow.ExecuteChildWorkflow(ctx, "other", map[string]any{}).Get(ctx, &out); err != nil {
		return map[string]any{"err": err.Error()}, nil
	}
	return map[string]any{}, nil
}

// @Workflow(type="signal")
func Signal(ctx workflow.Context) (map[string]any, error) {
	var in Money
	if err := workflow.WaitSignal(ctx, "s").Get(ctx, &in); err != nil {
		return map[string]any{"err": err.Error()}, nil
	}
	return map[string]any{}, nil
}

// @Workflow(type="update")
func Update(ctx workflow.Context) error {
	if err := workflow.SetUpdateHandler(ctx, "u", func(ctx workflow.Context, in Money) (string, error) {
		return "ran", nil
	}); err != nil {
		return err
	}
	return workflow.Sleep(ctx, time.Hour)
}

// @Workflow(type="detail")
func Detail(ctx workflow.Context) (map[string]any, error) {
	failed := workflow.NewApplicationError("m", "t", map[string]any{"d": "abc"})
	var out Money
	if err := workflow.ApplicationErrorDetail(failed, 0, &out); err != nil {
		return map[string]any{"err": err.Error()}, nil
	}
	return map[string]any{}, nil
}

// @Workflow(type="whole")
func Whole(ctx workflow.Context, in Box) (Box, error) {
	return in, nil
}

// @Workflow(type="mutable")
func Mutable(ctx workflow.Context) (map[string]any, error) {
	out := map[string]any{}
	for i := 0; i < 2; i++ {
		var d decimal.Decimal
		if err := workflow.MutableSideEffect(ctx, "d", func(ctx workflow.Context) any {
			return decimal.NewFromInt(7)
		}, func(a, b any) bool { return true }).Get(ctx, &d); err != nil {
			return nil, err
		}
		out["d"] = d.Add(d).String()
	}
	return out, nil
}

// @Workflow(type="channel")
func Channel(ctx workflow.Context) (map[string]any, error) {
	ch := workflow.NewBufferedChannel(ctx, 3)
	ch.Send(ctx, decimal.NewFromInt(2))
	ch.Send(ctx, []decimal.Decimal{decimal.NewFromInt(3)})
	ch.Send(ctx, Money{D: decimal.NewFromInt(4)})
	var a decimal.Decimal
	var b []decimal.Decimal
	var c Money
	ch.Receive(ctx, &a)
	ch.Receive(ctx, &b)
	ch.Receive(ctx, &c)
	return map[string]any{"sum": a.Add(b[0]).Add(c.D).String()}, nil
}
