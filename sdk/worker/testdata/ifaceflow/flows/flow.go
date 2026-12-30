package flows

import (
	"time"

	"github.com/donutnomad/tenuto/sdk/worker/testdata/ifaceflow/shapes"
	"github.com/donutnomad/tenuto/sdk/workflow"
)

// count 让接口值经过一次函数形参。
func count(shape shapes.Shape) []shapes.Shape {
	return []shapes.Shape{shape}
}

// @Workflow(type="shape.flow")
func Flow(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
	var unset shapes.Shape
	var activity shapes.Shape
	if err := workflow.ExecuteActivity(ctx, shapes.Get, shapes.Request{Sides: 4}).Get(ctx, &activity); err != nil {
		return nil, err
	}
	var child, childNull shapes.Shape
	if err := workflow.ExecuteChildWorkflow(ctx, "shape.child", map[string]any{"null": false}).Get(ctx, &child); err != nil {
		return nil, err
	}
	if err := workflow.ExecuteChildWorkflow(ctx, "shape.child", map[string]any{"null": true}).Get(ctx, &childNull); err != nil {
		return nil, err
	}
	var signal, signalNull shapes.Shape
	if err := workflow.WaitSignal(ctx, "shape").Get(ctx, &signal); err != nil {
		return nil, err
	}
	if err := workflow.WaitSignal(ctx, "none").Get(ctx, &signalNull); err != nil {
		return nil, err
	}
	var empty []shapes.Shape
	list := []shapes.Shape{activity, nil}
	byName := map[string]shapes.Shape{"child": child}
	return map[string]any{
		"unset": unset == nil, "empty": len(empty), "activity": activity, "signalNull": signalNull,
		"child": child, "childNull": childNull, "signal": signal,
		"list": list, "byName": byName, "param": count(signal),
	}, nil
}

// @Workflow(type="shape.child")
func Child(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	if in["null"] == true {
		return nil, nil
	}
	return map[string]any{"sides": 3}, nil
}
