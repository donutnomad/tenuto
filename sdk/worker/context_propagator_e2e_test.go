package worker_test

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/sdk/apperror"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/worker"
)

// tenantWorkflowSrc 的每个 Activity 上报自己的步骤名；mode 选择要走的路径。
const tenantWorkflowSrc = `package orders

import (
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
	"example.com/orders"
)

type Input struct {
	Mode string
	Step string
}

func report(ctx workflow.Context, step string) error {
	return workflow.ExecuteActivity(ctx, orders.Report, map[string]any{"step": step}, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Second,
		RetryPolicy:         workflow.RetryPolicy{InitialInterval: 10 * time.Millisecond, MaxAttempts: 3},
	}).Get(ctx, nil)
}

func Tenant(ctx workflow.Context, in Input) error {
	if in.Mode == "family" {
		if err := report(ctx, "retried"); err != nil {
			return err
		}
		if err := workflow.Sleep(ctx, 5*time.Millisecond); err != nil {
			return err
		}
		if err := report(ctx, "after-timer"); err != nil {
			return err
		}
		if err := workflow.ExecuteChildWorkflow(ctx, "tenant", Input{Step: "child"}).Get(ctx, nil); err != nil {
			return err
		}
		if err := workflow.UpdateWithStartWorkflow(ctx, workflow.UpdateWithStartWorkflowOptions{
			WorkflowID: "external", WorkflowType: "tenant", Input: Input{Mode: "serve", Step: "external"},
		}, "touch").Get(ctx, nil); err != nil {
			return err
		}
		return workflow.ContinueAsNew(ctx, "tenant", Input{Step: "continued"})
	}
	if in.Mode == "serve" {
		touched := false
		if err := workflow.SetUpdateHandler(ctx, "touch", func(ctx workflow.Context) error {
			err := report(ctx, in.Step+"-update")
			touched = true
			return err
		}); err != nil {
			return err
		}
		if err := workflow.Await(ctx, func() bool { return touched }); err != nil {
			return err
		}
	}
	if in.Mode == "wait" {
		var signal map[string]any
		if err := workflow.WaitSignal(ctx, "go").Get(ctx, &signal); err != nil {
			return err
		}
	}
	return report(ctx, in.Step)
}
`

type tenantKey struct{}

// tenantPropagator 把 ctx 里的租户带进 Activity。
type tenantPropagator struct{}

func (tenantPropagator) Inject(ctx context.Context, header map[string]string) error {
	tenant, _ := ctx.Value(tenantKey{}).(string)
	if tenant == "refused" {
		return errors.New("tenant refused")
	}
	if tenant != "" {
		header["tenant"] = tenant
	}
	return nil
}

func (tenantPropagator) Extract(ctx context.Context, header map[string]string) (context.Context, error) {
	switch header["tenant"] {
	case "unknown":
		return nil, errors.New("tenant unknown")
	case "closed":
		return nil, apperror.NewNonRetryable("tenant closed", "TenantClosed", nil)
	}
	return context.WithValue(ctx, tenantKey{}, header["tenant"]), nil
}

// tenantLog 记录每个步骤的 Activity 在各次 attempt 从 ctx 读到的租户。
type tenantLog struct {
	mu   sync.Mutex
	seen map[string][]string
}

func (l *tenantLog) report(ctx context.Context, input map[string]any) (map[string]any, error) {
	step := input["step"].(string)
	tenant, _ := ctx.Value(tenantKey{}).(string)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.seen[step] = append(l.seen[step], tenant)
	if step == "retried" && activity.GetInfo(ctx).Attempt == 1 {
		return nil, errors.New("retry me")
	}
	return map[string]any{}, nil
}

func (l *tenantLog) steps() map[string][]string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return maps.Clone(l.seen)
}

// startTenantE2E 启动 Server、带 tenantPropagator 的 Client 与 Worker。
func startTenantE2E(t *testing.T) (context.Context, client.Client, *tenantLog) {
	t.Helper()
	hostPort, stop := startExampleServer()
	t.Cleanup(stop)
	c, err := client.Dial(client.Options{HostPort: hostPort, ContextPropagators: []client.ContextPropagator{tenantPropagator{}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	log := &tenantLog{seen: map[string][]string{}}
	registry := activity.NewRegistry()
	if err := activity.RegisterActivityOnQueue(registry, "orders", "orders.Report", log.report); err != nil {
		t.Fatal(err)
	}
	startE2EWorker(t, ctx, c, worker.Options{Workflows: []registration.Definition{e2eDefinition(t, "tenant", "Tenant", tenantWorkflowSrc)}, Activities: registry, Identity: "w", BuildID: "v1"})
	return ctx, c, log
}

func asTenant(ctx context.Context, tenant string) context.Context {
	return context.WithValue(ctx, tenantKey{}, tenant)
}

// 启动时 ctx 里的值到达每个 Activity：重试的 attempt、timer 之后、子 Workflow、由 Workflow 启动的 Workflow、continue-as-new
// 与 reset 出的 Run。
func TestContextValuesReachEveryActivityOfTheChain(t *testing.T) {
	t.Parallel()
	ctx, c, log := startTenantE2E(t)
	run, err := c.ExecuteWorkflow(asTenant(ctx, "acme"), client.StartWorkflowOptions{ID: "family"}, "tenant", map[string]any{"Mode": "family"})
	if err != nil {
		t.Fatal(err)
	}
	if err := run.Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err := c.GetWorkflow(ctx, "external", "").Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	want := map[string][]string{
		"retried": {"acme", "acme"}, "after-timer": {"acme"}, "child": {"acme"}, "continued": {"acme"},
		"external": {"acme"}, "external-update": {"acme"},
	}
	if got := log.steps(); !maps.EqualFunc(got, want, slices.Equal) {
		t.Fatalf("tenants seen by the Activities = %v, want %v", got, want)
	}

	// 当前 Run 是 continue-as-new 出的那个；另一个租户做 reset，新 Run 仍是原来的值。
	resetID, err := c.ResetWorkflowExecution(asTenant(ctx, "other"), client.ResetWorkflowExecutionOptions{WorkflowID: "family", ResetType: client.ResetTypeFirstWorkflowTask, Reason: "test"})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.GetWorkflow(ctx, "family", resetID).Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if got := log.steps()["continued"]; !slices.Equal(got, []string{"acme", "acme"}) {
		t.Fatalf("tenants after reset = %v", got)
	}
}

// Signal-With-Start 与 Update-With-Start 启动的 Run 带上调用方的值；投给运行中的 Run 时，那个 Run 保持启动时的值。
func TestContextValuesOfWithStartCalls(t *testing.T) {
	t.Parallel()
	ctx, c, log := startTenantE2E(t)
	waiting := map[string]any{"Mode": "wait", "Step": "signaled"}
	if _, err := c.ExecuteWorkflow(asTenant(ctx, "acme"), client.StartWorkflowOptions{ID: "waiting"}, "tenant", waiting); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"waiting", "started-by-signal"} {
		run, err := c.SignalWithStartWorkflow(asTenant(ctx, "globex"), id, "go", map[string]any{}, client.StartWorkflowOptions{}, "tenant", map[string]any{"Mode": "wait", "Step": "signaled"})
		if err != nil {
			t.Fatal(err)
		}
		if err := run.Get(ctx, nil); err != nil {
			t.Fatal(err)
		}
	}
	start := c.NewWithStartWorkflowOperation(client.StartWorkflowOptions{ID: "started-by-update", WorkflowIDConflictPolicy: client.WorkflowIDConflictPolicyUseExisting},
		"tenant", map[string]any{"Mode": "serve", "Step": "updated"})
	if _, err := c.UpdateWithStartWorkflow(asTenant(ctx, "initech"), client.UpdateWithStartWorkflowOptions{
		StartWorkflowOperation: start,
		UpdateOptions:          client.UpdateWorkflowOptions{UpdateName: "touch", WaitForStage: client.WorkflowUpdateStageCompleted},
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.GetWorkflow(ctx, "started-by-update", "").Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	want := map[string][]string{"signaled": {"acme", "globex"}, "updated-update": {"initech"}, "updated": {"initech"}}
	if got := log.steps(); !maps.EqualFunc(got, want, slices.Equal) {
		t.Fatalf("tenants seen by the Activities = %v, want %v", got, want)
	}
}

// Schedule 保存创建它的调用方的值，触发的 Run 带上它，与谁触发无关。
func TestContextValuesOfSchedule(t *testing.T) {
	t.Parallel()
	ctx, c, log := startTenantE2E(t)
	schedule, err := c.ScheduleClient().Create(asTenant(ctx, "acme"), client.ScheduleOptions{
		WorkflowType: "tenant", CronExpression: "0 0 1 1 *", Args: []any{map[string]any{"Step": "scheduled"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := schedule.Trigger(asTenant(ctx, "other"))
	if err != nil {
		t.Fatal(err)
	}
	if err := run.Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if got := log.steps()["scheduled"]; !slices.Equal(got, []string{"acme"}) {
		t.Fatalf("tenants of the scheduled run = %v", got)
	}
}

// 接近上限的值与接近上限的输入各自到达 Activity，重试、子 Workflow 与 continue-as-new 照常。
func TestLargeContextValues(t *testing.T) {
	t.Parallel()
	ctx, c, log := startTenantE2E(t)
	tenant := strings.Repeat("x", 2<<20-100)
	run, err := c.ExecuteWorkflow(asTenant(ctx, tenant), client.StartWorkflowOptions{ID: "family"}, "tenant", map[string]any{"Mode": "family", "Step": strings.Repeat("y", 2<<20-1000)})
	if err != nil {
		t.Fatal(err)
	}
	if err := run.Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	steps := log.steps()
	for step, attempts := range map[string]int{"retried": 2, "after-timer": 1, "child": 1, "continued": 1, "external-update": 1} {
		if len(steps[step]) != attempts || slices.ContainsFunc(steps[step], func(got string) bool { return got != tenant }) {
			t.Errorf("%s: %d attempts, want %d with the full value", step, len(steps[step]), attempts)
		}
	}
}

// Inject 出错与 header 超过上限时不启动 Workflow；Extract 出错时 Activity 按重试策略失败；ctx 里没有值时 Extract 仍被调用。
func TestContextPropagatorFailures(t *testing.T) {
	t.Parallel()
	ctx, c, log := startTenantE2E(t)
	start := func(id, tenant string) (client.WorkflowRun, error) {
		return c.ExecuteWorkflow(asTenant(ctx, tenant), client.StartWorkflowOptions{ID: id}, "tenant", map[string]any{"Step": id})
	}
	for tenant, want := range map[string]string{"refused": "tenant refused", strings.Repeat("x", 2<<20): "workflow header is 2097165 bytes, exceeds the payload size limit of 2097152 bytes"} {
		if _, err := start("not-started", tenant); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("start: %v, want %q", err, want)
		}
	}
	if _, err := c.DescribeWorkflowExecution(ctx, "not-started", ""); err == nil {
		t.Fatal("a refused start left a run")
	}
	// attempts 是失败前的 attempt 数：普通错误用完 3 次，不可重试的错误只有一次。
	for tenant, attempts := range map[string]int{"unknown": 3, "closed": 1} {
		run, err := start(tenant, tenant)
		if err != nil {
			t.Fatal(err)
		}
		if err := run.Get(ctx, nil); err == nil || !strings.Contains(err.Error(), "tenant "+tenant) {
			t.Fatalf("run whose values cannot be extracted: %v", err)
		}
		started := 0
		for events := c.GetWorkflowHistory(ctx, tenant, ""); events.HasNext(); {
			event, err := events.Next()
			if err != nil {
				t.Fatal(err)
			}
			if event.WorkflowStarted != nil && event.WorkflowStarted.Header["tenant"] != tenant {
				t.Fatalf("WorkflowStarted header = %v", event.WorkflowStarted.Header)
			}
			if event.ActivityStarted != nil {
				started = event.ActivityStarted.Attempt
			}
		}
		if started != attempts {
			t.Fatalf("tenant %s: attempts = %d, want %d", tenant, started, attempts)
		}
	}
	run, err := start("anonymous", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := run.Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if got, want := log.steps(), map[string][]string{"anonymous": {""}}; !maps.EqualFunc(got, want, slices.Equal) {
		t.Fatalf("tenants seen by the Activities = %v, want %v", got, want)
	}
}
