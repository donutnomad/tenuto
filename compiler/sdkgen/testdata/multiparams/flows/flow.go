// Package flows 调用另一个包的多参数 Activity，参数类型所在的 kinds 包不用导入。
package flows

import (
	"context"
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen/testdata/multiparams/svc"
	"github.com/donutnomad/tenuto/sdk/workflow"
)

const attempts = 9

type Output struct {
	Notes  []string `json:"notes"`
	Failed string   `json:"failed"`
}

// @Activity(type="multi.join",queue="multi")
func Join(_ context.Context, left, right string) (svc.Out, error) {
	return svc.Out{Note: left + "+" + right}, nil
}

// @Workflow(type="multi.flow")
func Flow(ctx workflow.Context, in map[string]any) (Output, error) {
	options := workflow.ActivityOptions{StartToCloseTimeout: time.Minute, RetryPolicy: workflow.RetryPolicy{MaxAttempts: 1}}
	err := svc.CallCompleteUpdate(ctx, svc.UpdateCmd{Note: "a"}, true, options)
	if err != nil {
		return Output{}, err
	}
	err = svc.CallPing(ctx, options)
	if err != nil {
		return Output{}, err
	}
	if err := svc.CallSave(ctx, svc.UpdateCmd{Note: "s"}, options); err != nil {
		return Output{}, err
	}
	reverted, err := svc.CallRevert(ctx, "biz", attempts,
		"why", options)
	if err != nil {
		return Output{}, err
	}
	loaded, err := svc.CallLoad(ctx, "id-1", options)
	if err != nil {
		return Output{}, err
	}
	bound := svc.FuncRevert(ctx, "bound", 7, "later", options)
	again, err := bound()
	if err != nil {
		return Output{}, err
	}
	notify := svc.FuncNotify(ctx, "mail", nil, options)
	if err := notify(); err != nil {
		return Output{}, err
	}
	ping := svc.FuncPing(ctx, options)
	if err := ping(); err != nil {
		return Output{}, err
	}
	save := svc.FuncSave(ctx, svc.UpdateCmd{Note: "f"}, options)
	if err := save(); err != nil {
		return Output{}, err
	}
	step := func() error {
		return svc.CallNotify(ctx, "sms", []string{"x", "y"}, options)
	}
	if err := step(); err != nil {
		return Output{}, err
	}
	switch err := svc.CallPing(ctx, options); {
	case err != nil:
		return Output{}, err
	}
	clashed, err := svc.CallClash(ctx, "k", "e", 3, []string{"o"}, true, options)
	if err != nil {
		return Output{}, err
	}
	joined, err := CallJoin(ctx, "l", "r", options)
	if err != nil {
		return Output{}, err
	}
	if err := workflow.WaitSignal(ctx, "go").Get(ctx, nil); err != nil {
		return Output{}, err
	}
	failed := ""
	if err := svc.CallCompleteUpdate(ctx, svc.UpdateCmd{Note: "b"}, false, options); err != nil {
		failed = err.Error()
	}
	return finish(ctx, Output{Notes: []string{reverted.Note, loaded.Note, again.Note, clashed.Note, joined.Note}, Failed: failed}, options)
}

func finish(ctx workflow.Context, out Output, options workflow.ActivityOptions) (Output, error) {
	return out, svc.CallPing(ctx, options)
}
