// Package entity 是共享资源实体 Workflow slots.entity：多个 Workflow 经 UpdateWithStartWorkflow 等它的结果
// （waiter 包），另一个 Workflow 经 SignalExternalWorkflow 让它给出结果（releaser 包）。
package entity

import (
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// Type 是实体 Workflow 的类型。
const Type = "slots.entity"

// Input 是实体的启动输入。
type Input struct {
	ID string `json:"id"`
}

// Output 是实体最终给出的结果与送达的 Update 数。
type Output struct {
	Result string `json:"result"`
	Served int64  `json:"served"`
}

// WaitResult 是 Update wait-result 的结果。
type WaitResult struct {
	Result string `json:"result"`
}

// FinishSignal 是 Signal finish 的内容。
type FinishSignal struct {
	Result string `json:"result"`
}

// Entity 的 Update wait-result 一直等到收到 Signal finish 才返回结果；所有等待中的 Update 返回之后实体结束。
// 返回之前 Await 到 pending == 0：已接受、Handler 没有完成的 Update 会随 Run 结束以 AcceptedUpdateCompletedWorkflow 失败。
// 实体决定结束的这个 Workflow Task 进行期间到达的 Update 让这次结束作废，重做时 Handler 照常执行。
//
// @Workflow(type="slots.entity")
func Entity(ctx workflow.Context, in Input) (Output, error) {
	done := false
	result := ""
	pending := int64(0)
	served := int64(0)
	if err := workflow.SetUpdateHandler(ctx, "wait-result", func(ctx workflow.Context) (WaitResult, error) {
		pending++
		err := workflow.Await(ctx, func() bool { return done })
		pending--
		if err != nil {
			return WaitResult{}, err
		}
		served++
		return WaitResult{Result: result}, nil
	}); err != nil {
		return Output{}, err
	}
	var finish FinishSignal
	if err := workflow.WaitSignal(ctx, "finish").Get(ctx, &finish); err != nil {
		return Output{}, err
	}
	result = finish.Result
	done = true
	if err := workflow.Await(ctx, func() bool { return pending == 0 }); err != nil {
		return Output{}, err
	}
	return Output{Result: result, Served: served}, nil
}
