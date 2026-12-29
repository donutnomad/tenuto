// Package approvalflow 是多个业务包共用的审批流程。它是普通包，没有 @Workflow：各业务包的 Workflow 调用 Run，
// 把准备、通过、驳回三个步骤作为函数传进来。生成器把 Run 的函数体翻译进每个调用它的 Workflow。
package approvalflow

import (
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// Order 是一张待审批的单据。
type Order struct {
	ID string `json:"id"`
	// TimeoutSeconds 是等待审批决定的时长，0 表示一天。超时按驳回处理。
	TimeoutSeconds int `json:"timeout_seconds"`
}

// PrepareOutput 是准备步骤的结果，也是 Update submitted 的结果。
type PrepareOutput struct {
	Ticket string `json:"ticket"`
}

// StepOutput 是通过与驳回步骤的结果。业务上的失败写在 Failure 里，Activity 返回 nil error。
type StepOutput struct {
	Failure string `json:"failure"`
}

// Decision 是 Signal decide 的内容。
type Decision struct {
	Approve bool `json:"approve"`
}

// Output 是审批的结果。
type Output struct {
	Status string `json:"status"`
	Ticket string `json:"ticket"`
	Reason string `json:"reason"`
}

// Output.Status 的取值。
const (
	StatusApproved = "approved"
	StatusRejected = "rejected"
	StatusFailed   = "failed"
	StatusExpired  = "expired"
)

const defaultTimeout = 24 * time.Hour

// Options 是各步骤 Activity 的调用选项。
func Options() workflow.ActivityOptions {
	return workflow.ActivityOptions{StartToCloseTimeout: time.Minute}
}

// Run 准备单据，经 Update submitted 告诉调用方单据已提交，然后等 Signal decide：通过时调用 approve，
// 驳回或超时时调用 reject。approve 报告业务失败时调用 reject 撤回准备结果。
func Run(ctx workflow.Context, order Order,
	prepare func() (PrepareOutput, error),
	approve, reject func() (StepOutput, error)) (Output, error) {
	var submitted PrepareOutput
	ready := false
	// Update Handler 在第一个阻塞调用之前注册。
	if err := workflow.SetUpdateHandler(ctx, "submitted", func(ctx workflow.Context) (PrepareOutput, error) {
		if err := workflow.Await(ctx, func() bool { return ready }); err != nil {
			return PrepareOutput{}, err
		}
		return submitted, nil
	}); err != nil {
		return Output{}, err
	}
	prepared, err := prepare()
	if err != nil {
		return Output{}, err
	}
	submitted = prepared
	ready = true

	var decision Decision
	var signalErr error
	decided := false
	expired := false
	workflow.Go(ctx, func(ctx workflow.Context) {
		signalErr = workflow.WaitSignal(ctx, "decide").Get(ctx, &decision)
		decided = true
	})
	timeout := defaultTimeout
	if order.TimeoutSeconds > 0 {
		timeout = time.Duration(order.TimeoutSeconds) * time.Second
	}
	workflow.Go(ctx, func(ctx workflow.Context) {
		if workflow.Sleep(ctx, timeout) == nil {
			expired = true
		}
	})
	if err := workflow.Await(ctx, func() bool { return decided || expired }); err != nil {
		return Output{}, err
	}
	if signalErr != nil {
		return Output{}, signalErr
	}

	status := StatusExpired
	reason := ""
	if decided {
		status = StatusRejected
		if decision.Approve {
			approved, err := approve()
			if err != nil {
				return Output{}, err
			}
			if approved.Failure == "" {
				return Output{Status: StatusApproved, Ticket: prepared.Ticket}, nil
			}
			status = StatusFailed
			reason = approved.Failure
		}
	}
	if _, err := reject(); err != nil {
		return Output{}, err
	}
	return Output{Status: status, Ticket: prepared.Ticket, Reason: reason}, nil
}
