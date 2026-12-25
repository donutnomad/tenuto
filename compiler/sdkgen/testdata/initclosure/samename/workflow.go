// Package samename 是桥调用新建同名变量的差分 fixture：实参里的 page 是外层变量，`:=` 左侧的 page 是新变量。
package samename

import (
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"

	"github.com/donutnomad/tenuto/compiler/sdkgen/testdata/initclosure/calc"
)

// @Workflow(type="initclosure-samename",name="Same Name",policy=auto_upgrade,version=v1)
func Flow(ctx workflow.Context, in calc.Num) (calc.Num, error) {
	opts := workflow.ActivityOptions{StartToCloseTimeout: time.Minute}
	page, err := calc.CallDouble(ctx, calc.Num{N: in.N + 1}, opts)
	if err != nil {
		return page, err
	}
	total := page.N
	// if、else-if 的初始化语句
	if page, err := calc.CallDouble(ctx, calc.Num{N: page.N + 1}, opts); err != nil || page.N > 40 {
		total += page.N * 3
	} else if page, err := calc.CallDouble(ctx, calc.Num{N: page.N + total}, opts); err == nil {
		total += page.N
	}
	// 块里的语句：err 新建、沿用与丢弃
	{
		page, err := calc.CallDouble(ctx, page, opts)
		if err != nil {
			return page, err
		}
		total += page.N * 5
	}
	{
		var err error
		page, err := calc.CallDouble(ctx, calc.Num{N: page.N + 7}, opts)
		total += page.N
		if err != nil {
			return page, err
		}
	}
	for range 2 {
		page, _ := calc.CallDouble(ctx, calc.Num{N: func() int { return page.N }() + total}, opts)
		total += page.N
	}
	// switch 与 for 的初始化语句；循环体修改的是新变量
	switch page, err := calc.CallDouble(ctx, calc.Num{N: page.N}, opts); {
	case err == nil && page.N > 10:
		total += page.N
	default:
		total -= page.N
	}
	for page, err := calc.CallDouble(ctx, page, opts); err == nil && page.N < 60; page.N += 25 {
		total += page.N
	}
	return calc.Num{N: total*100 + page.N}, nil
}
