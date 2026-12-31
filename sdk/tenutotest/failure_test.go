package tenutotest_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/tenutotest"
	"github.com/donutnomad/tenuto/sdk/tenutotest/testdata/flows"
)

const scenarioEnv = "TENUTOTEST_SCENARIO"

// expectFailure 在子进程里运行一个应当失败的测试：被测的失败会让当前进程也失败。输出里出现 deadlock 说明气泡里
// 留下了 goroutine，真正的原因会被它盖住。
func expectFailure(t *testing.T, scenario func(t *testing.T), wants ...string) {
	t.Helper()
	output, err, child := runScenario(t, scenario)
	if child {
		return
	}
	if err == nil {
		t.Fatalf("the scenario passed, want a failure:\n%s", output)
	}
	checkOutput(t, output, wants...)
	for _, unwanted := range []string{"deadlock", "\npanic:"} {
		if strings.Contains(output, unwanted) {
			t.Errorf("output contains %q:\n%s", unwanted, output)
		}
	}
}

// runScenario 在子进程里运行 scenario。child 为 true 时当前进程就是那个子进程。
func runScenario(t *testing.T, scenario func(t *testing.T)) (output string, err error, child bool) {
	t.Helper()
	if os.Getenv(scenarioEnv) == t.Name() {
		scenario(t)
		return "", nil, true
	}
	t.Parallel()
	command := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$", "-test.timeout=60s")
	command.Env = append(os.Environ(), scenarioEnv+"="+t.Name())
	combined, err := command.CombinedOutput()
	return string(combined), err, false
}

func checkOutput(t *testing.T, output string, wants ...string) {
	t.Helper()
	for _, want := range wants {
		if !strings.Contains(output, want) {
			t.Errorf("output does not contain %q:\n%s", want, output)
		}
	}
}

func TestFatalInCallbackStopsEverything(t *testing.T) {
	expectFailure(t, func(outer *testing.T) {
		tenutotest.Run(outer, options(outer), func(env *tenutotest.Env) {
			env.OnActivity(flows.Charge).After(time.Hour)
			start(outer, env, "a", flows.ChargeFlowWorkflowType, flows.ChargeFlowInput{StartToClose: 2 * time.Hour})
			time.Sleep(time.Minute)
			outer.Fatal("fatal from the callback")
		})
	}, "fatal from the callback")
}

func TestWorkflowPanicFailsAtOnce(t *testing.T) {
	expectFailure(t, func(t *testing.T) {
		tenutotest.Run(t, options(t), func(env *tenutotest.Env) {
			began := time.Now()
			err := env.RunWorkflow(flows.BrokenWorkflowType, flows.IndexInput{Index: 5}, nil)
			t.Logf("returned after %s: %v", time.Since(began), err)
		})
	}, "Workflow Task of flows.broken", "index 5 out of range", "returned after 0s")
}

func TestChildWorkflowPanicFailsAtOnce(t *testing.T) {
	expectFailure(t, func(t *testing.T) {
		tenutotest.Run(t, options(t), func(env *tenutotest.Env) {
			// 用 Background 等待的调用也要在失败时返回。
			handle := start(t, env, "parent", flows.BrokenChildWorkflowType, flows.IndexInput{Index: 5})
			t.Logf("get: %v", handle.Get(context.Background(), nil))
		})
	}, "Workflow Task of flows.broken ", "index 5 out of range", "get: ")
}

func TestPanicWithoutWaitingStillFails(t *testing.T) {
	expectFailure(t, func(t *testing.T) {
		tenutotest.Run(t, options(t), func(env *tenutotest.Env) {
			start(t, env, "a", flows.BrokenWorkflowType, flows.IndexInput{Index: 5})
		})
	}, "Workflow Task of flows.broken", "index 5 out of range")
}

func TestUnmockedActivityFails(t *testing.T) {
	expectFailure(t, func(t *testing.T) {
		tenutotest.Run(t, tenutotest.Options{Workflows: flows.WorkflowDefinitions()}, func(env *tenutotest.Env) {
			err := env.RunWorkflow(flows.ChargeFlowWorkflowType, flows.ChargeFlowInput{StartToClose: time.Minute}, nil)
			t.Logf("err: %v", err)
		})
	}, `activity "flows.charge" is neither registered`)
}

func TestNeverEndingWorkflowReportsWhatItWaitsFor(t *testing.T) {
	expectFailure(t, func(t *testing.T) {
		tenutotest.Run(t, options(t), func(env *tenutotest.Env) {
			err := env.RunWorkflow(flows.ApprovalWorkflowType, flows.DelayInput{}, nil)
			t.Logf("err: %v", err)
		})
	}, "reached Options.MaxTime (720h0m0s", "flows.approval", "waiting on a signal", "err: tenutotest:")
}

func TestPollingClientStopsAtMaxTime(t *testing.T) {
	expectFailure(t, func(t *testing.T) {
		limited := options(t)
		limited.MaxTime = time.Hour
		tenutotest.Run(t, limited, func(env *tenutotest.Env) {
			handle := start(t, env, "a", flows.ApprovalWorkflowType, flows.DelayInput{})
			err := handle.Get(context.Background(), nil)
			var target *client.WorkflowExecutionError
			t.Logf("err: %v %t", err, errors.As(err, &target))
		})
	}, "reached Options.MaxTime (1h0m0s", "err: ")
}

func TestOnActivityNamesTheAlternative(t *testing.T) {
	expectFailure(t, func(t *testing.T) {
		tenutotest.Run(t, options(t), func(env *tenutotest.Env) {
			env.OnActivity(flows.Load)
		})
	}, `env.OnActivityType[<the generated ...Args struct>, flows.ChargeOutput]("<activity type>")`)
}

func TestOnActivityTypeRejectsWrongShape(t *testing.T) {
	expectFailure(t, func(t *testing.T) {
		tenutotest.Run(t, options(t), func(env *tenutotest.Env) {
			env.OnActivityType[flows.ChargeInput, flows.NotifyArgs]("flows.charge")
		})
	}, "the output type of this mock does not match")
}

func TestOnActivityTypeRejectsUnknownType(t *testing.T) {
	expectFailure(t, func(t *testing.T) {
		tenutotest.Run(t, options(t), func(env *tenutotest.Env) {
			env.OnActivityType[flows.ChargeInput, flows.ChargeOutput]("flows.chrage")
		})
	}, `unknown activity "flows.chrage"`)
}

// only 返回只登记 workflowType 一个定义的 Options；MaxTime 缩短到一小时，没有当场失败时场景很快结束。
func only(t *testing.T, workflowType string) tenutotest.Options {
	t.Helper()
	limited := options(t)
	limited.MaxTime = time.Hour
	limited.Workflows = slices.DeleteFunc(limited.Workflows, func(d registration.Definition) bool { return d.Type != workflowType })
	return limited
}

// runAndLog 启动 workflowType 并记下它在测试时间里多久返回。
func runAndLog(t *testing.T, options tenutotest.Options, workflowType string, in any) {
	tenutotest.Run(t, options, func(env *tenutotest.Env) {
		began := time.Now()
		err := env.RunWorkflow(workflowType, in, nil)
		t.Logf("returned after %s: %v", time.Since(began), err)
	})
}

// startOnly 启动 workflowType 后不等它就返回。
func startOnly(t *testing.T, options tenutotest.Options, workflowType string, in any) {
	tenutotest.Run(t, options, func(env *tenutotest.Env) {
		start(t, env, "a", workflowType, in)
	})
}

// Activity 没有任何超时：Server 记下 WorkflowTaskFailed，对提交应答成功。
func TestRejectedCommandFailsAtOnce(t *testing.T) {
	expectFailure(t, func(t *testing.T) {
		runAndLog(t, only(t, flows.ChargeFlowWorkflowType), flows.ChargeFlowWorkflowType, flows.ChargeFlowInput{})
	}, "Workflow Task of flows.charge-flow", "failed: bad_schedule_activity_attributes", "returned after 0s")
}

func TestRejectedCommandWithoutWaitingStillFails(t *testing.T) {
	expectFailure(t, func(t *testing.T) {
		startOnly(t, only(t, flows.ChargeFlowWorkflowType), flows.ChargeFlowWorkflowType, flows.ChargeFlowInput{})
	}, "failed: bad_schedule_activity_attributes")
}

// 子 Workflow 的定义没有登记：Server 对提交应答错误，什么都不记。
func TestMissingChildDefinitionFailsAtOnce(t *testing.T) {
	expectFailure(t, func(t *testing.T) {
		runAndLog(t, only(t, flows.ParentWorkflowType), flows.ParentWorkflowType, flows.DelayInput{For: time.Minute})
	}, `starts Workflow Type "flows.delay"`, "add its definition to Options.Workflows", "returned after 0s")
}

func TestMissingChildDefinitionWithoutWaitingStillFails(t *testing.T) {
	expectFailure(t, func(t *testing.T) {
		startOnly(t, only(t, flows.ParentWorkflowType), flows.ParentWorkflowType, flows.DelayInput{For: time.Minute})
	}, `starts Workflow Type "flows.delay"`, "add its definition to Options.Workflows")
}

// 登记时漏了队列的 Activity 不能因为另一个 Workflow 声明了那个队列就被执行。
func TestActivityRegisteredWithoutItsQueueFails(t *testing.T) {
	expectFailure(t, func(t *testing.T) {
		registry := activity.NewRegistry()
		if err := activity.RegisterActivity(registry, "flows.charge", flows.Charge); err != nil {
			t.Fatal(err)
		}
		unqueued := tenutotest.Options{Workflows: flows.WorkflowDefinitions(), Activities: registry, MaxTime: time.Hour}
		runAndLog(t, unqueued, flows.ChargeFlowWorkflowType, flows.ChargeFlowInput{StartToClose: time.Minute})
	}, `activity "flows.charge" was scheduled on task queue "flows"`, `serve only ["default"]`, "returned after 0s")
}

func TestActivityOnAnUnlistedQueueFails(t *testing.T) {
	expectFailure(t, func(t *testing.T) {
		runAndLog(t, only(t, flows.ChargeFlowWorkflowType), flows.ChargeFlowWorkflowType,
			flows.ChargeFlowInput{StartToClose: time.Minute, Queue: "other"})
	}, `activity "flows.charge" was scheduled on task queue "other"`, `serve only ["flows"]`, "returned after 0s")
}

// ReturnOnce 用完后的重试不能落到真实实现上。
func TestUsedUpReturnOnceFails(t *testing.T) {
	expectFailure(t, func(t *testing.T) {
		tenutotest.Run(t, options(t), func(env *tenutotest.Env) {
			env.OnActivity(flows.Charge).ReturnOnce(flows.ChargeOutput{}, errors.New("unavailable"))
			var out flows.Result
			err := env.RunWorkflow(flows.ChargeFlowWorkflowType,
				flows.ChargeFlowInput{OrderID: "o", StartToClose: time.Minute, Attempts: 3, Backoff: time.Second}, &out)
			t.Logf("receipt %q, err %v", out.Receipt, err)
		})
	}, `the ReturnOnce results of activity "flows.charge" are used up at attempt 2: add Return or Do`, `receipt ""`)
}

func TestEndlessRetriesFail(t *testing.T) {
	expectFailure(t, func(t *testing.T) {
		tenutotest.Run(t, options(t), func(env *tenutotest.Env) {
			env.OnActivity(flows.Charge).Return(flows.ChargeOutput{}, errors.New("db down"))
			_ = env.RunWorkflow(flows.ChargeFlowWorkflowType, flows.ChargeFlowInput{StartToClose: time.Minute}, nil)
		})
	}, `activity "flows.charge" failed 1000 attempts in a row, last error: db down`)
}

// staleInput 是改过签名、定义还没重新生成的入参。
type staleInput struct {
	OrderID int `json:"orderId"`
}

func TestChangedActivitySignatureFails(t *testing.T) {
	expectFailure(t, func(t *testing.T) {
		registry := activity.NewRegistry()
		if err := activity.RegisterActivityOnQueue(registry, "flows", "flows.charge", func(context.Context, staleInput) (flows.ChargeOutput, error) {
			return flows.ChargeOutput{}, nil
		}); err != nil {
			t.Fatal(err)
		}
		tenutotest.Run(t, tenutotest.Options{Workflows: flows.WorkflowDefinitions(), Activities: registry}, func(*tenutotest.Env) {})
	}, `activity "flows.charge": the input type registered in Options.Activities does not match`)
}
