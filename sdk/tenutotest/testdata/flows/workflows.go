package flows

import (
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// Result 是各测试 Workflow 的输出。
type Result struct {
	Receipt string        `json:"receipt"`
	Amount  int64         `json:"amount"`
	Count   int           `json:"count"`
	Elapsed time.Duration `json:"elapsed"`
}

// DelayInput 指定等待时长。
type DelayInput struct {
	For time.Duration `json:"for"`
}

// @Workflow(type="flows.delay")
func Delay(ctx workflow.Context, in DelayInput) (Result, error) {
	started := workflow.Now(ctx)
	if err := workflow.Sleep(ctx, in.For); err != nil {
		return Result{}, err
	}
	return Result{Elapsed: workflow.Now(ctx).Sub(started)}, nil
}

// ChargeFlowInput 控制扣款 Activity 的超时与重试。
type ChargeFlowInput struct {
	OrderID      string        `json:"order_id"`
	Amount       int64         `json:"amount"`
	StartToClose time.Duration `json:"start_to_close"`
	Backoff      time.Duration `json:"backoff"`
	Attempts     int           `json:"attempts"`
	Queue        string        `json:"queue"`
}

// @Workflow(type="flows.charge-flow")
func ChargeFlow(ctx workflow.Context, in ChargeFlowInput) (Result, error) {
	started := workflow.Now(ctx)
	out, err := CallCharge(ctx, ChargeInput{OrderID: in.OrderID, Amount: in.Amount, Money: Amount{Cents: in.Amount}}, workflow.ActivityOptions{
		TaskQueue:           in.Queue,
		StartToCloseTimeout: in.StartToClose,
		RetryPolicy:         workflow.RetryPolicy{MaxAttempts: in.Attempts, InitialInterval: in.Backoff, BackoffCoefficient: 1},
	})
	if err != nil {
		return Result{}, err
	}
	return Result{Receipt: out.Receipt, Amount: out.Amount, Elapsed: workflow.Now(ctx).Sub(started)}, nil
}

// @Workflow(type="flows.parallel")
func Parallel(ctx workflow.Context, in DelayInput) (Result, error) {
	started := workflow.Now(ctx)
	options := workflow.ActivityOptions{StartToCloseTimeout: 2 * in.For}
	first := workflow.ExecuteActivity(ctx, Charge, ChargeInput{OrderID: "a"}, options)
	second := workflow.ExecuteActivity(ctx, Charge, ChargeInput{OrderID: "b"}, options)
	var a, b ChargeOutput
	if err := first.Get(ctx, &a); err != nil {
		return Result{}, err
	}
	if err := second.Get(ctx, &b); err != nil {
		return Result{}, err
	}
	return Result{Receipt: a.Receipt + "," + b.Receipt, Elapsed: workflow.Now(ctx).Sub(started)}, nil
}

// @Workflow(type="flows.others")
func Others(ctx workflow.Context, in ChargeInput) (Result, error) {
	options := workflow.ActivityOptions{StartToCloseTimeout: time.Minute, RetryPolicy: workflow.RetryPolicy{MaxAttempts: 1}}
	recorded, err := CallRecord(ctx, in, options)
	if err != nil {
		return Result{}, err
	}
	if err := CallNotify(ctx, in.OrderID, true, options); err != nil {
		return Result{}, err
	}
	loaded, err := CallLoad(ctx, Key(in.OrderID), options)
	if err != nil {
		return Result{}, err
	}
	return Result{Receipt: recorded.Receipt + "," + loaded.Receipt}, nil
}

// @Workflow(type="flows.approval")
func Approval(ctx workflow.Context, in DelayInput) (Result, error) {
	total := 0
	if err := workflow.SetQueryHandler(ctx, "total", func(ctx workflow.Context, input map[string]any) map[string]any {
		return map[string]any{"total": total}
	}); err != nil {
		return Result{}, err
	}
	if err := workflow.SetUpdateHandler(ctx, "add", func(ctx workflow.Context, args map[string]any) (map[string]any, error) {
		total++
		return map[string]any{"total": total}, nil
	}); err != nil {
		return Result{}, err
	}
	var decision map[string]any
	if err := workflow.WaitSignal(ctx, "approve").Get(ctx, &decision); err != nil {
		return Result{}, err
	}
	return Result{Count: total}, nil
}

// @Workflow(type="flows.parent")
func Parent(ctx workflow.Context, in DelayInput) (Result, error) {
	var child Result
	if err := workflow.ExecuteChildWorkflow(ctx, DelayWorkflowType, in).Get(ctx, &child); err != nil {
		return Result{}, err
	}
	return child, nil
}

// LoopInput 是 continue-as-new 的进度。
type LoopInput struct {
	Done  int `json:"done"`
	Total int `json:"total"`
}

// @Workflow(type="flows.loop")
func Loop(ctx workflow.Context, in LoopInput) (Result, error) {
	if in.Done >= in.Total {
		return Result{Count: in.Done}, nil
	}
	if err := workflow.Sleep(ctx, 24*time.Hour); err != nil {
		return Result{}, err
	}
	return Result{}, workflow.ContinueAsNew(ctx, LoopWorkflowType, LoopInput{Done: in.Done + 1, Total: in.Total})
}

// IndexInput 让 Workflow 越界。
type IndexInput struct {
	Index int `json:"index"`
}

// @Workflow(type="flows.broken")
func Broken(ctx workflow.Context, in IndexInput) (Result, error) {
	values := []int{1}
	return Result{Count: values[in.Index]}, nil
}

// @Workflow(type="flows.broken-child")
func BrokenChild(ctx workflow.Context, in IndexInput) (Result, error) {
	var child Result
	if err := workflow.ExecuteChildWorkflow(ctx, BrokenWorkflowType, in).Get(ctx, &child); err != nil {
		return Result{}, err
	}
	return child, nil
}
