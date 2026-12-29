package worker_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/sdk/apperror"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/worker"
)

const reportSrc = `package orders

import (
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
	"example.com/orders"
)

func Report(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	var out map[string]any
	err := workflow.ExecuteActivity(ctx, orders.Charge, input, workflow.ActivityOptions{
		StartToCloseTimeout: 2 * time.Second,
		RetryPolicy:         workflow.RetryPolicy{InitialInterval: 10 * time.Millisecond, MaxAttempts: 3},
	}).Get(ctx, &out)
	return out, err
}
`

// runReport 让 report Workflow 执行一次 handler 实现的 Activity，返回结果、Run 的错误与 Activity 执行次数。
func runReport(t *testing.T, handler func() (map[string]any, error)) (map[string]any, error, int64) {
	t.Helper()
	ctx, c := startE2E(t)
	var executions atomic.Int64
	registry := activity.NewRegistry()
	if err := activity.RegisterActivityOnQueue(registry, "orders", "orders.Charge", func(context.Context, map[string]any) (map[string]any, error) {
		executions.Add(1)
		return handler()
	}); err != nil {
		t.Fatal(err)
	}
	startE2EWorker(t, ctx, c, worker.Options{Workflows: []registration.Definition{e2eDefinition(t, "report", "Report", reportSrc)}, Activities: registry, Identity: "w", BuildID: "v1"})
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "report"}, "report", map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	// 结果或失败上报不上去时 Activity 靠超时重试：限时等待 Run 结束。
	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var out map[string]any
	err = run.Get(waitCtx, &out)
	return out, err, executions.Load()
}

// 失败的 message、details 超限或编码不了时：Type 与 NonRetryable 保留，Activity 只执行一次。
func TestUnreportableActivityFailureKeepsNonRetryable(t *testing.T) {
	t.Parallel()
	cases := map[string]func() error{
		"message": func() error { return apperror.NewNonRetryable(strings.Repeat("失败", 800<<10), "Declined", nil) },
		"details": func() error { // 每个 detail 在单个载荷上限之内，两个合起来超过请求体上限
			half := strings.Repeat("x", 3<<20)
			return apperror.NewNonRetryable("declined", "Declined", nil, half, half)
		},
		"single detail": func() error { // 一个 detail 就超过单个载荷上限，编码失败
			return apperror.NewNonRetryable("declined", "Declined", nil, strings.Repeat("x", 5<<20))
		},
		"unencodable detail": func() error { return apperror.NewNonRetryable("declined", "Declined", nil, make(chan int)) },
	}
	for name, failure := range cases {
		t.Run(name, func(t *testing.T) {
			_, err, executions := runReport(t, func() (map[string]any, error) { return nil, failure() })
			var appErr *apperror.Error
			if !errors.As(err, &appErr) || appErr.Type() != "Declined" || !appErr.NonRetryable() {
				t.Fatalf("err = %.200v, executions = %d", err, executions)
			}
			if message := appErr.Message(); !utf8.ValidString(message) || len(message) > 8<<10 {
				t.Errorf("message of %d bytes, valid UTF-8 = %v", len(message), utf8.ValidString(message))
			}
			if executions != 1 {
				t.Errorf("activity executed %d times", executions)
			}
		})
	}
}

// Activity 返回 1e20 这样的大整数值 float64：执行一次，Run 完成。
func TestActivityReturningLargeFloatCompletes(t *testing.T) {
	t.Parallel()
	out, err, executions := runReport(t, func() (map[string]any, error) { return map[string]any{"v": 1e20}, nil })
	if err != nil || out["v"] != 1e20 || executions != 1 {
		t.Fatalf("out = %#v, err = %v, executions = %d", out, err, executions)
	}
}
