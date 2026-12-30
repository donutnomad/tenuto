// Package flows 让自带编码的类型与接口经过 Workflow 的各条路径。
package flows

import (
	"math/big"
	"time"

	"github.com/donutnomad/tenuto/sdk/worker/testdata/jsonflow/kinds"
	"github.com/donutnomad/tenuto/sdk/workflow"
	"github.com/shopspring/decimal"
)

// Seen 是各条路径读到的值，最后整个返回。
type Seen struct {
	Activity  kinds.Payload
	Signal    kinds.Payload
	Child     kinds.Payload
	Side      kinds.Payload
	Mutable   kinds.Payload
	Channel   kinds.Payload
	Selected  kinds.Payload
	Update    *big.Int
	Local     []*big.Int
	ByName    map[string]kinds.Raw
	Methods   []kinds.Method
	Unset     kinds.Payload
	Generated int
}

type Input struct {
	Payload    kinds.Payload
	Generation int
	ID         string
}

// @Workflow(type="json.flow")
func Flow(ctx workflow.Context, in Input) (Seen, error) {
	options := workflow.ActivityOptions{StartToCloseTimeout: time.Minute, HeartbeatTimeout: time.Minute, RetryPolicy: workflow.RetryPolicy{MaxAttempts: 1}}
	ctx = workflow.WithActivityOptions(ctx, options)
	var seen Seen
	seen.Generated = in.Generation
	if err := workflow.ExecuteActivity(ctx, kinds.Echo, in.Payload).Get(ctx, &seen.Activity); err != nil {
		return seen, err
	}
	if in.Generation == 0 {
		next := Input{Generation: 1}
		next.Payload = seen.Activity
		return seen, workflow.ContinueAsNew(ctx, "json.flow", next)
	}
	if err := workflow.SetQueryHandler(ctx, "state", func(ctx workflow.Context, q map[string]any) map[string]any {
		return map[string]any{"activity": seen.Activity, "update": seen.Update, "raw": seen.Activity.Raw}
	}); err != nil {
		return seen, err
	}
	if err := workflow.SetUpdateHandler(ctx, "swap", func(ctx workflow.Context, wide *big.Int) (*big.Int, error) {
		previous := seen.Update
		seen.Update = wide
		return previous, nil
	}); err != nil {
		return seen, err
	}
	if err := workflow.SetUpdateHandler(ctx, "set", func(ctx workflow.Context, payload kinds.Payload) (kinds.Payload, error) {
		seen.Update = payload.Wide
		return payload, nil
	}); err != nil {
		return seen, err
	}
	side := workflow.SideEffect(ctx, func(ctx workflow.Context) any { return seen.Activity })
	if err := side.Get(ctx, &seen.Side); err != nil {
		return seen, err
	}
	mutable := workflow.MutableSideEffect(ctx, "m", func(ctx workflow.Context) any { return seen.Activity }, func(a, b any) bool { return false })
	if err := mutable.Get(ctx, &seen.Mutable); err != nil {
		return seen, err
	}
	channel := workflow.NewBufferedChannel(ctx, 1)
	workflow.Go(ctx, func(ctx workflow.Context) {
		channel.Send(ctx, seen.Activity)
	})
	channel.Receive(ctx, &seen.Channel)
	future := workflow.ExecuteActivity(ctx, kinds.Echo, seen.Activity)
	workflow.NewSelector(ctx).AddFuture(ctx, future, func(f workflow.ActivityFuture) {
		if err := f.Get(ctx, &seen.Selected); err != nil {
			seen.Generated = -1
		}
	}).Select(ctx)
	seen.Local = []*big.Int{seen.Activity.Wide, nil, seen.Activity.NilWide}
	seen.ByName = map[string]kinds.Raw{"a": seen.Activity.Raw}
	seen.Methods = []kinds.Method{seen.Activity.Method, nil, seen.Activity.NilMethod}
	var unset kinds.Payload
	if err := workflow.ExecuteActivity(ctx, kinds.Echo, unset).Get(ctx, &seen.Unset); err != nil {
		return seen, err
	}
	if err := workflow.ExecuteChildWorkflow(ctx, "json.child", seen.Activity).Get(ctx, &seen.Child); err != nil {
		return seen, err
	}
	if err := workflow.WaitSignal(ctx, "go").Get(ctx, &seen.Signal); err != nil {
		return seen, err
	}
	return seen, nil
}

// @Workflow(type="json.child")
func Child(ctx workflow.Context, in kinds.Payload) (kinds.Payload, error) {
	return in, nil
}

// Values 是单个不透明值（不经结构体）走各条路径后读到的结果。
type Values struct {
	Side          *big.Int
	SideValue     big.Int
	SideRaw       kinds.Raw
	Mutable       *big.Int
	MutableMethod kinds.Method
	Channel       *big.Int
	ChannelRaw    kinds.Raw
	Selected      big.Int
	Detail        *big.Int
	DetailPayload kinds.Payload
	Failed        kinds.Direct
	Map           map[string]any
	Child         map[string]any
	External      kinds.Payload
	Updated       kinds.Payload
	Total         decimal.Decimal
	Big           *big.Int
}

// @Workflow(type="json.values")
func Direct(ctx workflow.Context, in Input) (Values, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute, RetryPolicy: workflow.RetryPolicy{MaxAttempts: 1}})
	var out Values
	wide := in.Payload.Wide
	raw := in.Payload.Raw
	method := in.Payload.Method
	if err := workflow.SideEffect(ctx, func(ctx workflow.Context) any { return wide }).Get(ctx, &out.Side); err != nil {
		return out, err
	}
	if err := workflow.SideEffect(ctx, func(ctx workflow.Context) any { return in.Payload.Value }).Get(ctx, &out.SideValue); err != nil {
		return out, err
	}
	if err := workflow.SideEffect(ctx, func(ctx workflow.Context) any { return raw }).Get(ctx, &out.SideRaw); err != nil {
		return out, err
	}
	for range 2 {
		if err := workflow.MutableSideEffect(ctx, "wide", func(ctx workflow.Context) any { return wide }, func(a, b any) bool { return false }).Get(ctx, &out.Mutable); err != nil {
			return out, err
		}
	}
	if err := workflow.MutableSideEffect(ctx, "method", func(ctx workflow.Context) any { return method }, func(a, b any) bool { return false }).Get(ctx, &out.MutableMethod); err != nil {
		return out, err
	}
	channel := workflow.NewBufferedChannel(ctx, 4)
	channel.Send(ctx, wide)
	channel.Send(ctx, raw)
	channel.Send(ctx, in.Payload.Value)
	channel.Receive(ctx, &out.Channel)
	channel.Receive(ctx, &out.ChannelRaw)
	workflow.NewSelector(ctx).AddReceive(ctx, channel, func(ch workflow.Channel, more bool) {
		ch.Receive(ctx, &out.Selected)
	}).Select(ctx)
	var total decimal.Decimal
	for _, price := range []decimal.Decimal{in.Payload.Price, in.Payload.Price} {
		total = total.Add(price)
	}
	sum := big.NewInt(0)
	for i := range 3 {
		total = total.Sub(decimal.NewFromInt(int64(i)))
		sum = new(big.Int).Add(sum, wide)
	}
	if total.GreaterThan(in.Payload.Price) && !total.IsZero() && sum.Cmp(wide) < 0 {
		out.Total = total.Mul(total)
		out.Big = new(big.Int).Neg(sum)
	}
	failure := workflow.NewApplicationError("local", "Local", wide, in.Payload)
	if err := workflow.ApplicationErrorDetail(failure, 0, &out.Detail); err != nil {
		return out, err
	}
	if err := workflow.ApplicationErrorDetail(failure, 1, &out.DetailPayload); err != nil {
		return out, err
	}
	err := workflow.ExecuteActivity(ctx, kinds.Fail, kinds.Direct{Wide: wide, Raw: raw}).Get(ctx, nil)
	if err == nil {
		return out, workflow.NewApplicationError("no failure", "Missing")
	}
	if err := workflow.ApplicationErrorDetail(err, 0, &out.Failed); err != nil {
		return out, err
	}
	out.Map = map[string]any{"wide": wide, "raw": raw, "list": []any{wide, method}}
	if err := workflow.ExecuteChildWorkflow(ctx, "json.map", out.Map).Get(ctx, &out.Child); err != nil {
		return out, err
	}
	holder := in.ID + "-holder"
	options := workflow.UpdateWithStartWorkflowOptions{WorkflowID: holder, WorkflowType: "json.holder", Input: map[string]any{}}
	if err := workflow.UpdateWithStartWorkflow(ctx, options, "keep", in.Payload).Get(ctx, &out.Updated); err != nil {
		return out, err
	}
	if err := workflow.SignalExternalWorkflow(ctx, holder, "", "send", map[string]any{"to": in.ID}).Get(ctx, nil); err != nil {
		return out, err
	}
	if err := workflow.WaitSignal(ctx, "back").Get(ctx, &out.External); err != nil {
		return out, err
	}
	return out, nil
}

// @Workflow(type="json.map")
func Map(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	return in, nil
}

// @Workflow(type="json.holder")
func Holder(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	var kept kinds.Payload
	if err := workflow.SetUpdateHandler(ctx, "keep", func(ctx workflow.Context, payload kinds.Payload) (kinds.Payload, error) {
		kept = payload
		return payload, nil
	}); err != nil {
		return nil, err
	}
	var to map[string]any
	if err := workflow.WaitSignal(ctx, "send").Get(ctx, &to); err != nil {
		return nil, err
	}
	target, _ := to["to"].(string)
	if err := workflow.SignalExternalWorkflow(ctx, target, "", "back", kept).Get(ctx, nil); err != nil {
		return nil, err
	}
	return nil, nil
}
