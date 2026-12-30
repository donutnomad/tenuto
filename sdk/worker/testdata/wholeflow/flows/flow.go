package flows

import (
	"time"

	"github.com/donutnomad/tenuto/sdk/worker/testdata/wholeflow/kinds"
	"github.com/donutnomad/tenuto/sdk/workflow"
)

func options(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
}

// @Workflow(type="whole.start")
func Start(ctx workflow.Context, in kinds.Doc) (kinds.Doc, error) {
	return in, workflow.ContinueAsNew(ctx, "whole.doc", in)
}

// @Workflow(type="whole.doc")
func Document(ctx workflow.Context, in kinds.Doc) (kinds.Doc, error) {
	ctx = options(ctx)
	var made kinds.Doc
	if err := workflow.ExecuteActivity(ctx, kinds.MakeDoc, kinds.Request{Text: `{"n":123456789012345678901234567890}`}).Get(ctx, &made); err != nil {
		return in, err
	}
	var child kinds.Doc
	if err := workflow.ExecuteChildWorkflow(ctx, "whole.echo", made).Get(ctx, &child); err != nil {
		return in, err
	}
	var echoed kinds.Doc
	if err := workflow.ExecuteChildWorkflow(ctx, "whole.echo", in).Get(ctx, &echoed); err != nil {
		return in, err
	}
	return child, nil
}

// @Workflow(type="whole.relay")
func Relay(ctx workflow.Context, in map[string]any) (*kinds.Doc, error) {
	ctx = options(ctx)
	var none *kinds.Doc
	if err := workflow.ExecuteActivity(ctx, kinds.MakeNone, kinds.Request{}).Get(ctx, &none); err != nil {
		return nil, err
	}
	return none, nil
}

// @Workflow(type="whole.echo")
func Echo(ctx workflow.Context, in kinds.Doc) (kinds.Doc, error) {
	return in, nil
}

// @Workflow(type="whole.sealed")
func Seal(ctx workflow.Context, in map[string]any) (*kinds.Sealed, error) {
	ctx = options(ctx)
	var made *kinds.Sealed
	if err := workflow.ExecuteActivity(ctx, kinds.MakeSealed, kinds.Request{Text: "123456789012345678901234567890"}).Get(ctx, &made); err != nil {
		return nil, err
	}
	return made, nil
}

// @Workflow(type="whole.none")
func None(ctx workflow.Context, in map[string]any) (*kinds.Doc, error) {
	return nil, nil
}

// @Workflow(type="whole.shape")
func Shape(ctx workflow.Context, in kinds.Shape) (kinds.Shape, error) {
	ctx = options(ctx)
	var made kinds.Shape
	if err := workflow.ExecuteActivity(ctx, kinds.MakeShape, kinds.Request{Text: "123456789012345678901234567890", Shape: in}).Get(ctx, &made); err != nil {
		return nil, err
	}
	return made, nil
}

// @Workflow(type="whole.bad.activity")
func BadActivity(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	ctx = options(ctx)
	var made kinds.Loose
	if err := workflow.ExecuteActivity(ctx, kinds.MakeLoose, kinds.Request{Text: "[1]"}).Get(ctx, &made); err != nil {
		return nil, err
	}
	return in, nil
}

// @Workflow(type="whole.bad.result")
func BadResult(ctx workflow.Context, in map[string]any) (kinds.Loose, error) {
	ctx = options(ctx)
	var made kinds.Request
	if err := workflow.ExecuteActivity(ctx, kinds.MakeRequest, kinds.Request{Text: "[2]"}).Get(ctx, &made); err != nil {
		return made.Loose, err
	}
	return made.Loose, nil
}

// @Workflow(type="whole.bad.child")
func BadChild(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	ctx = options(ctx)
	var made kinds.Request
	if err := workflow.ExecuteActivity(ctx, kinds.MakeRequest, kinds.Request{Text: "[3]"}).Get(ctx, &made); err != nil {
		return nil, err
	}
	if err := workflow.ExecuteChildWorkflow(ctx, "whole.echo", made.Loose).Get(ctx, nil); err != nil {
		return nil, err
	}
	return in, nil
}

// @Workflow(type="whole.calendar")
func Dates(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	ctx = options(ctx)
	var made kinds.Calendar
	if err := workflow.ExecuteActivity(ctx, kinds.MakeCalendar, kinds.Request{}).Get(ctx, &made); err != nil {
		return nil, err
	}
	return map[string]any{"made": made, "day": made.Day, "days": made.Days}, nil
}
