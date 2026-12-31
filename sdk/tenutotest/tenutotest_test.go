package tenutotest_test

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/sdk/apperror"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/tenutotest"
	"github.com/donutnomad/tenuto/sdk/tenutotest/testdata/flows"
)

func options(t *testing.T) tenutotest.Options {
	registry := activity.NewRegistry()
	if err := errors.Join(flows.RegisterActivities(registry), flows.RegisterLedgerActivities(registry, &flows.Ledger{Prefix: "ledger-"})); err != nil {
		t.Fatal(err)
	}
	return tenutotest.Options{Workflows: flows.WorkflowDefinitions(), Activities: registry}
}

// run 用登记了全部真实 Activity 的环境执行 fn。
func run(t *testing.T, fn func(env *tenutotest.Env)) {
	t.Helper()
	t.Parallel()
	tenutotest.Run(t, options(t), fn)
}

func start(t *testing.T, env *tenutotest.Env, id, workflowType string, in any) client.WorkflowRun {
	t.Helper()
	handle, err := env.Client().ExecuteWorkflow(env.Context(), client.StartWorkflowOptions{ID: id}, workflowType, in)
	if err != nil {
		t.Fatal(err)
	}
	return handle
}

func TestSkipsTimers(t *testing.T) {
	// 带零头的时长落在两次扫描之间：定时器没有按时刻挂上时，这里会晚几秒。
	for _, wait := range []time.Duration{time.Hour + 7*time.Second, 24 * time.Hour, 29 * 24 * time.Hour} {
		t.Run(wait.String(), func(t *testing.T) {
			began := time.Now()
			run(t, func(env *tenutotest.Env) {
				var out flows.Result
				if err := env.RunWorkflow(flows.DelayWorkflowType, flows.DelayInput{For: wait}, &out); err != nil {
					t.Fatal(err)
				}
				// Server 的到期时间精确到毫秒。
				if out.Elapsed < wait || out.Elapsed > wait+time.Second {
					t.Errorf("elapsed = %s, want %s", out.Elapsed, wait)
				}
			})
			t.Logf("skipped %s in %s", wait, time.Since(began))
		})
	}
}

func TestRetryBackoffAndReturnOnce(t *testing.T) {
	run(t, func(env *tenutotest.Env) {
		charge := env.OnActivity(flows.Charge).
			ReturnOnce(flows.ChargeOutput{}, errors.New("unavailable")).
			ReturnOnce(flows.ChargeOutput{}, apperror.New("busy", "Busy")).
			Return(flows.ChargeOutput{Receipt: "mocked", Amount: 1<<60 + 1}, nil)
		var out flows.Result
		in := flows.ChargeFlowInput{OrderID: "o", Amount: 1<<53 + 1, StartToClose: time.Minute, Backoff: time.Hour + 7*time.Second, Attempts: 5}
		if err := env.RunWorkflow(flows.ChargeFlowWorkflowType, in, &out); err != nil {
			t.Fatal(err)
		}
		if out.Receipt != "mocked" || out.Amount != 1<<60+1 {
			t.Errorf("out = %+v", out)
		}
		if out.Elapsed < 2*time.Hour+14*time.Second || out.Elapsed > 2*time.Hour+15*time.Second {
			t.Errorf("elapsed = %s, want 2h of backoff", out.Elapsed)
		}
		inputs := charge.Inputs()
		if len(inputs) != 3 || inputs[2].Amount != 1<<53+1 || inputs[2].Money.Cents != 1<<53+1 {
			t.Errorf("inputs = %+v", inputs)
		}
	})
}

func TestMockErrorReachesWorkflow(t *testing.T) {
	run(t, func(env *tenutotest.Env) {
		charge := env.OnActivity(flows.Charge).Return(flows.ChargeOutput{}, apperror.NewNonRetryable("card declined", "Declined", nil))
		err := env.RunWorkflow(flows.ChargeFlowWorkflowType, flows.ChargeFlowInput{StartToClose: time.Minute, Attempts: 5}, nil)
		var failure *apperror.Error
		if !errors.As(err, &failure) || failure.Type() != "Declined" {
			t.Errorf("err = %v, want Declined", err)
		}
		if n := len(charge.Inputs()); n != 1 {
			t.Errorf("attempts = %d, want 1 for a non-retryable error", n)
		}
	})
}

func TestAfterHitsStartToClose(t *testing.T) {
	run(t, func(env *tenutotest.Env) {
		charge := env.OnActivity(flows.Charge).After(2*time.Minute).Return(flows.ChargeOutput{}, nil)
		err := env.RunWorkflow(flows.ChargeFlowWorkflowType, flows.ChargeFlowInput{StartToClose: time.Minute, Backoff: time.Second, Attempts: 2}, nil)
		var failure *apperror.Error
		if !errors.As(err, &failure) || failure.TimeoutType() != protocol.TimeoutTypeStartToClose {
			t.Errorf("err = %v, want a StartToClose timeout", err)
		}
		if n := len(charge.Inputs()); n != 2 {
			t.Errorf("attempts = %d, want 2", n)
		}
	})
}

func TestAfterWithoutResultRunsRegistered(t *testing.T) {
	run(t, func(env *tenutotest.Env) {
		charge := env.OnActivity(flows.Charge).After(time.Hour)
		var out flows.Result
		if err := env.RunWorkflow(flows.ChargeFlowWorkflowType, flows.ChargeFlowInput{OrderID: "o", StartToClose: 2 * time.Hour}, &out); err != nil {
			t.Fatal(err)
		}
		if out.Receipt != "real-o" || out.Elapsed < time.Hour || len(charge.Inputs()) != 1 {
			t.Errorf("out = %+v inputs = %+v", out, charge.Inputs())
		}
	})
}

func TestParallelActivitiesOverlap(t *testing.T) {
	run(t, func(env *tenutotest.Env) {
		charge := env.OnActivity(flows.Charge).After(time.Hour).Do(func(_ context.Context, in flows.ChargeInput) (flows.ChargeOutput, error) {
			return flows.ChargeOutput{Receipt: in.OrderID}, nil
		})
		var out flows.Result
		if err := env.RunWorkflow(flows.ParallelWorkflowType, flows.DelayInput{For: time.Hour}, &out); err != nil {
			t.Fatal(err)
		}
		if out.Receipt != "a,b" || out.Elapsed < time.Hour || out.Elapsed > time.Hour+time.Second {
			t.Errorf("out = %+v", out)
		}
		if n := len(charge.Inputs()); n != 2 {
			t.Errorf("inputs = %d", n)
		}
	})
}

func TestMethodMultiParamAndSingleValueActivities(t *testing.T) {
	run(t, func(env *tenutotest.Env) {
		record := env.OnActivity((*flows.Ledger)(nil).Record).Return(flows.ChargeOutput{Receipt: "recorded"}, nil)
		notify := env.OnActivityType[flows.NotifyArgs, struct{}]("flows.notify").Return(struct{}{}, nil)
		load := env.OnActivityType[flows.LoadArgs, flows.ChargeOutput]("flows.load").Return(flows.ChargeOutput{Receipt: "loaded"}, nil)
		var out flows.Result
		if err := env.RunWorkflow(flows.OthersWorkflowType, flows.ChargeInput{OrderID: "o"}, &out); err != nil {
			t.Fatal(err)
		}
		if out.Receipt != "recorded,loaded" {
			t.Errorf("receipt = %q", out.Receipt)
		}
		if len(record.Inputs()) != 1 || notify.Inputs()[0] != (flows.NotifyArgs{OrderID: "o", Urgent: true}) || load.Inputs()[0].Key != "o" {
			t.Errorf("inputs = %+v %+v %+v", record.Inputs(), notify.Inputs(), load.Inputs())
		}
	})
}

// Activities 为 nil 时，Program 引用的每个 Activity 都能用 OnActivityType 换掉。
func TestMocksWithoutRegistry(t *testing.T) {
	t.Parallel()
	tenutotest.Run(t, tenutotest.Options{Workflows: flows.WorkflowDefinitions()}, func(env *tenutotest.Env) {
		env.OnActivityType[flows.ChargeInput, flows.ChargeOutput]("flows.charge").Return(flows.ChargeOutput{Receipt: "mocked"}, nil)
		var out flows.Result
		if err := env.RunWorkflow(flows.ChargeFlowWorkflowType, flows.ChargeFlowInput{StartToClose: time.Minute}, &out); err != nil {
			t.Fatal(err)
		}
		if out.Receipt != "mocked" {
			t.Errorf("receipt = %q", out.Receipt)
		}
	})
}

func TestSignalUpdateQuery(t *testing.T) {
	run(t, func(env *tenutotest.Env) {
		handle := start(t, env, "approval", flows.ApprovalWorkflowType, flows.DelayInput{})
		// 先推进时间再发 Signal 是常见写法，不能被当成卡死。
		time.Sleep(48 * time.Hour)
		update, err := env.Client().UpdateWorkflow(env.Context(), client.UpdateWorkflowOptions{
			WorkflowID: "approval", UpdateName: "add", Args: []any{map[string]any{}}, WaitForStage: client.WorkflowUpdateStageCompleted,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := update.Get(env.Context(), nil); err != nil {
			t.Fatal(err)
		}
		value, err := env.Client().QueryWorkflow(env.Context(), "approval", "", "total")
		if err != nil {
			t.Fatal(err)
		}
		var total map[string]int
		if err := value.Get(&total); err != nil || total["total"] != 1 {
			t.Fatalf("query = %v %v", total, err)
		}
		if err := env.Client().SignalWorkflow(env.Context(), "approval", "", "approve", map[string]any{}); err != nil {
			t.Fatal(err)
		}
		var out flows.Result
		if err := handle.Get(env.Context(), &out); err != nil || out.Count != 1 {
			t.Fatalf("result = %+v %v", out, err)
		}
	})
}

func TestChildContinueAsNewAndCancel(t *testing.T) {
	run(t, func(env *tenutotest.Env) {
		var out flows.Result
		if err := env.RunWorkflow(flows.ParentWorkflowType, flows.DelayInput{For: 24 * time.Hour}, &out); err != nil || out.Elapsed < 24*time.Hour {
			t.Fatalf("parent = %+v %v", out, err)
		}
		if err := env.RunWorkflow(flows.LoopWorkflowType, flows.LoopInput{Total: 5}, &out); err != nil || out.Count != 5 {
			t.Fatalf("loop = %+v %v", out, err)
		}
		handle := start(t, env, "sleeper", flows.DelayWorkflowType, flows.DelayInput{For: 24 * time.Hour})
		time.Sleep(time.Hour)
		if err := env.Client().CancelWorkflow(env.Context(), "sleeper", ""); err != nil {
			t.Fatal(err)
		}
		if err := handle.Get(env.Context(), nil); !apperror.IsCanceled(err) {
			t.Errorf("err = %v, want canceled", err)
		}
	})
}

// 回调不等结果就返回时组件照常停干净，未结束的 Run 与在途的 Activity 不算失败。
func TestReturnsWithWorkInFlight(t *testing.T) {
	run(t, func(env *tenutotest.Env) {
		env.OnActivity(flows.Charge).After(time.Hour)
		start(t, env, "a", flows.ChargeFlowWorkflowType, flows.ChargeFlowInput{StartToClose: 2 * time.Hour})
		start(t, env, "b", flows.DelayWorkflowType, flows.DelayInput{For: time.Hour})
		time.Sleep(time.Minute)
	})
}

func TestOverriddenTaskQueue(t *testing.T) {
	t.Parallel()
	queued := options(t)
	queued.ActivityTaskQueues = []string{"other"}
	tenutotest.Run(t, queued, func(env *tenutotest.Env) {
		var out flows.Result
		if err := env.RunWorkflow(flows.ChargeFlowWorkflowType, flows.ChargeFlowInput{OrderID: "o", StartToClose: time.Minute, Queue: "other"}, &out); err != nil {
			t.Fatal(err)
		}
		if out.Receipt != "real-o" {
			t.Errorf("receipt = %q", out.Receipt)
		}
	})
}

type tenantKey struct{}

type tenantPropagator struct{}

func (tenantPropagator) Inject(ctx context.Context, header map[string]string) error {
	if tenant, ok := ctx.Value(tenantKey{}).(string); ok {
		header["tenant"] = tenant
	}
	return nil
}

func (tenantPropagator) Extract(ctx context.Context, header map[string]string) (context.Context, error) {
	return context.WithValue(ctx, tenantKey{}, header["tenant"]), nil
}

// 替身收到的 ctx 与输入经过与真实 Activity 相同的传递与解码。
func TestContextPropagatorsAndJSONUnmarshalersReachMocks(t *testing.T) {
	t.Parallel()
	configured := options(t)
	configured.ContextPropagators = []client.ContextPropagator{tenantPropagator{}}
	configured.JSONUnmarshalers = jsonv2.UnmarshalFunc(func(_ []byte, amount *flows.Amount) error {
		amount.Cents = -1
		return nil
	})
	tenutotest.Run(t, configured, func(env *tenutotest.Env) {
		charge := env.OnActivity(flows.Charge).Do(func(ctx context.Context, in flows.ChargeInput) (flows.ChargeOutput, error) {
			tenant, _ := ctx.Value(tenantKey{}).(string)
			return flows.ChargeOutput{Receipt: tenant, Amount: in.Money.Cents}, nil
		})
		handle, err := env.Client().ExecuteWorkflow(context.WithValue(env.Context(), tenantKey{}, "acme"), client.StartWorkflowOptions{},
			flows.ChargeFlowWorkflowType, flows.ChargeFlowInput{Amount: 5, StartToClose: time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		var out flows.Result
		if err := handle.Get(env.Context(), &out); err != nil {
			t.Fatal(err)
		}
		if out.Receipt != "acme" || out.Amount != -1 || charge.Inputs()[0].Money.Cents != -1 {
			t.Errorf("out = %+v inputs = %+v", out, charge.Inputs())
		}
	})
}

func TestUnknownRunIsAnError(t *testing.T) {
	run(t, func(env *tenutotest.Env) {
		if err := env.RunWorkflow("flows.missing", nil, nil); err == nil || !strings.Contains(err.Error(), "flows.missing") {
			t.Errorf("err = %v", err)
		}
	})
}

// 作废的 Workflow Task 不算失败。
func TestStaleWorkflowTaskIsNotAFailure(t *testing.T) {
	// 这批命令本来会被拒绝（Activity 没有超时），提交前 Run 已被终止。
	t.Run("terminated", func(t *testing.T) {
		run(t, func(env *tenutotest.Env) {
			var once sync.Once
			tenutotest.BeforeCompletion(env, func() {
				once.Do(func() {
					if err := env.Client().TerminateWorkflow(env.Context(), "a", "", "stop"); err != nil {
						t.Error(err)
					}
				})
			})
			handle := start(t, env, "a", flows.ChargeFlowWorkflowType, flows.ChargeFlowInput{})
			var terminated *client.TerminatedError
			if err := handle.Get(env.Context(), nil); !errors.As(err, &terminated) {
				t.Errorf("err = %v, want terminated", err)
			}
		})
	})
	// 结束 Run 的决策提交前收到 Signal：Server 记下 unhandled_events，让它重做。
	t.Run("superseded", func(t *testing.T) {
		run(t, func(env *tenutotest.Env) {
			completions := 0
			tenutotest.BeforeCompletion(env, func() {
				if completions++; completions == 1 {
					if err := env.Client().SignalWorkflow(env.Context(), "a", "", "late", map[string]any{}); err != nil {
						t.Error(err)
					}
				}
			})
			handle := start(t, env, "a", flows.LoopWorkflowType, flows.LoopInput{})
			if err := handle.Get(env.Context(), nil); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			if completions != 2 {
				t.Errorf("completions = %d, want the decision to be redone", completions)
			}
		})
	})
}

// 替身不需要生产的队列配置：Program 写出的队列它都领得到。
func TestMockOnAQueueTheOptionsDoNotServe(t *testing.T) {
	t.Parallel()
	registry := activity.NewRegistry()
	if err := activity.RegisterActivity(registry, "flows.charge", flows.Charge); err != nil {
		t.Fatal(err)
	}
	unqueued := only(t, flows.ChargeFlowWorkflowType)
	unqueued.Activities = registry
	tenutotest.Run(t, unqueued, func(env *tenutotest.Env) {
		env.OnActivity(flows.Charge).Return(flows.ChargeOutput{Receipt: "mocked"}, nil)
		var out flows.Result
		if err := env.RunWorkflow(flows.ChargeFlowWorkflowType, flows.ChargeFlowInput{StartToClose: time.Minute}, &out); err != nil {
			t.Fatal(err)
		}
		if out.Receipt != "mocked" {
			t.Errorf("receipt = %q", out.Receipt)
		}
	})
}
