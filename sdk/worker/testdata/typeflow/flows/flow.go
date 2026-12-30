// Package flows 让声明类型经过 Workflow 的各条路径并调用它的方法。
package flows

import (
	"math/big"
	"time"

	"github.com/donutnomad/tenuto/sdk/worker/testdata/typeflow/acts"
	"github.com/donutnomad/tenuto/sdk/worker/testdata/typeflow/money"
	"github.com/donutnomad/tenuto/sdk/workflow"
	"github.com/shopspring/decimal"
)

type Input struct {
	Price money.Amount
	Count int
}

type Tip struct{ Amount money.Amount }

type Result struct {
	Total   money.Amount
	Text    string
	Scaled  money.Amount
	Child   money.Amount
	Side    money.Amount
	Channel money.Amount
	Parsed  money.Amount
	Times   money.Amount
	Exact   decimal.Decimal
	Whole   *big.Int
	Errors  []string
}

// @Workflow(type="types.double")
func Double(ctx workflow.Context, in Tip) (Tip, error) {
	return Tip{Amount: in.Amount.Add(in.Amount)}, nil
}

// @Workflow(type="types.flow")
func Flow(ctx workflow.Context, in Input) (Result, error) {
	var result Result
	var problems []string
	options := workflow.ActivityOptions{StartToCloseTimeout: time.Minute, RetryPolicy: workflow.RetryPolicy{MaxAttempts: 1}}
	ctx = workflow.WithActivityOptions(ctx, options)
	total := money.FromCents(0)
	for i := 0; i < in.Count; i++ {
		total = total.Add(in.Price)
	}
	if err := workflow.SetQueryHandler(ctx, "total", func(ctx workflow.Context, q map[string]any) map[string]any {
		return map[string]any{"total": total, "text": total.Text("usd")}
	}); err != nil {
		return result, err
	}
	if err := workflow.SetUpdateHandler(ctx, "add", func(ctx workflow.Context, tip Tip) (Tip, error) {
		total = total.Add(tip.Amount)
		return Tip{Amount: total}, nil
	}); err != nil {
		return result, err
	}

	var quote acts.Quote
	if err := workflow.ExecuteActivity(ctx, acts.Price, acts.Order{Price: in.Price}).Get(ctx, &quote); err != nil {
		return result, err
	}
	total = total.Add(quote.Fee)
	var broken acts.Quote
	if err := workflow.ExecuteActivity(ctx, acts.Broken, acts.Order{Price: in.Price}).Get(ctx, &broken); err != nil {
		problems = append(problems, err.Error())
	}

	var tip Tip
	if err := workflow.WaitSignal(ctx, "tip").Get(ctx, &tip); err != nil {
		return result, err
	}
	total = total.Add(tip.Amount)

	var child Tip
	if err := workflow.ExecuteChildWorkflow(ctx, "types.double", Tip{Amount: total}).Get(ctx, &child); err != nil {
		return result, err
	}
	result.Child = child.Amount

	if err := workflow.SideEffect(ctx, func(ctx workflow.Context) any { return money.FromCents(7) }).Get(ctx, &result.Side); err != nil {
		return result, err
	}
	channel := workflow.NewBufferedChannel(ctx, 1)
	channel.Send(ctx, money.FromCents(9))
	channel.Receive(ctx, &result.Channel)

	parsed, err := money.Parse("41")
	if err != nil {
		return result, err
	}
	var none *money.Amount
	result.Parsed = money.FromCents(1).Plus(parsed).Plus(none)
	if _, err := money.Parse("x"); err != nil {
		problems = append(problems, err.Error())
	}

	result.Total = total.Sub(money.FromCents(1))
	result.Text = result.Total.Text("usd")
	result.Scaled = total.Scale(decimal.RequireFromString("1.5"))
	result.Exact = total.Decimal().Add(decimal.NewFromInt(1))
	result.Whole = new(big.Int).Add(total.Big(), big.NewInt(1))
	result.Times = total.Times(big.NewInt(2))
	result.Errors = problems
	return result, nil
}
