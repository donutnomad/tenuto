// Package tenutotest 在 testing/synctest 的气泡里运行真实的内存 Server、到期扫描、runtime HTTP handler、Client 与
// Worker，用来测试 Workflow：所有 goroutine 都在等待时时间直接跳到下一个到期点，计时器、超时与重试退避不花实际时间，
// 语义就是 Server 的语义。Activity 可以用 Env.OnActivity 换成替身。
//
// 回调运行在气泡里：不能对外层或内层的 t 调用 t.Parallel / t.Run；带后台 goroutine 的资源（例如 sql.DB）要在回调里
// 创建；等待用 Env.Context()，不用 t.Context()。
package tenutotest

import (
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/protocol/runtimeapi"
	"github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/internal/runtimeclient"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/worker"
	"github.com/donutnomad/tenuto/sdk/workflowtype"
	"github.com/donutnomad/tenuto/server/app/assembly"
	"github.com/donutnomad/tenuto/server/biz/service/engine"
	"github.com/donutnomad/tenuto/server/http/runtimehttp"
	"github.com/donutnomad/tenuto/server/infra/memory"
	tenutotel "github.com/donutnomad/tenuto/telemetry"
)

// Options 配置一次测试里的 Server 与 Worker。
type Options struct {
	// Workflows 是被测的定义（生成代码里的 WorkflowDefinition()）。
	Workflows []registration.Definition
	// Activities 与 worker.Options.Activities 相同，可为 nil。其中没有被 OnActivity 换掉的 Activity 执行真实实现。
	Activities *activity.Registry
	// ActivityTaskQueues 是 Activities 登记的队列（没有指定队列的对应 default）之外，生产 Worker 还领取的队列。
	// 真实实现只在这些队列上执行；Workflow 代码用 ActivityOptions.TaskQueue 改派时也列在这里。
	ActivityTaskQueues []string
	// WorkflowTypes 是登记的声明类型，同时给 Server 与 Worker。
	WorkflowTypes []workflowtype.Type
	// ContextPropagators 与 JSONUnmarshalers 见 client.Options。
	ContextPropagators []client.ContextPropagator
	JSONUnmarshalers   *jsonv2.Unmarshalers
	// MaxTime 是测试里时间最多走到多远，缺省 30 天。永远不结束的 Workflow（等一个不会来的 Signal、无限重试）
	// 走到这里时测试失败。
	MaxTime time.Duration
	// MaxActivityAttempts 是一个 Activity 最多连续失败几次，缺省 1000，达到时测试失败。缺省重试策略没有次数上限：总是
	// 返回可重试错误的 Activity 不设它要重试到 MaxTime，花几分钟实际时间，最后也看不到是哪个错误。
	MaxActivityAttempts int
}

const (
	defaultMaxTime             = 30 * 24 * time.Hour
	defaultMaxActivityAttempts = 1000
	// dueScanInterval 只决定没按时刻挂上定时器的补投多久被做一次；取得太小，跳过几十天时扫描轮次本身就要花几秒。
	dueScanInterval = 10 * time.Second
	// pausedCheckInterval 是检查 Run 是否因 ConfigError 暂停的间隔（测试里的时间）。
	pausedCheckInterval = time.Hour
	// activityConcurrency 大于常见的并行扇出：不够时并行的 After 会排队，测出来的耗时比实际长。
	activityConcurrency = 64
	// queueSize 大到内存队列不会让 Server 阻塞在入队上。
	queueSize = 10000
	baseURL   = "http://tenuto.test"
	identity  = "tenutotest"
)

// Env 是回调里操作被测系统的入口。
type Env struct {
	t       testing.TB
	options Options
	ctx     context.Context
	cancel  context.CancelCauseFunc

	server *engine.Server
	// client 给测试代码用，测试失败后它的请求一律返回失败原因；system 给 Worker 与诊断用。
	client, system client.Client
	// activities 是用户登记的实现，refs 是被测 Program 引用的 Activity。
	activities *activity.Registry
	refs       map[string]program.ActivityRef
	// served 是照 Options 配置的生产 Worker 领取的队列。
	served []string
	// beforeCompletion 只由本包测试设置，在命令提交给 Server 之前调用。
	beforeCompletion func()

	mu       sync.Mutex
	mocks    map[string]mock
	reported map[string]bool

	guard *stallGuard
	stops []func()
}

// Run 启动一套内存部署并调用 fn，返回前停掉全部组件。Workflow Task 失败或它的命令被 Server 拒绝、Run 因
// ConfigError 暂停、用到没有实现也没有替身的 Activity、真实实现被派到 Options 不领取的队列、ReturnOnce 用完又没有
// Return 与 Do、一个 Activity 连续失败 MaxActivityAttempts 次、时间走到 MaxTime 时，测试失败并写出原因，Env.Context() 随即取消。
//
// 气泡里有 goroutine 在等网络时时间停住；约 30 秒实际时间没有进展时进程 panic 并写出原因。
func Run(t *testing.T, options Options, fn func(env *Env)) {
	t.Helper()
	guard := &stallGuard{}
	done, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		guard.watch(done)
	}()
	// synctest.Test 在测试失败时经 FailNow 离开，停止动作只能放在 defer 里。
	defer func() {
		close(done)
		<-stopped
	}()
	synctest.Test(t, func(t *testing.T) {
		env := &Env{t: t, options: options, mocks: map[string]mock{}, reported: map[string]bool{}, guard: guard}
		env.ctx, env.cancel = context.WithCancelCause(context.Background())
		defer env.close()
		env.start()
		fn(env)
	})
}

// Client 返回连到被测 Server 的 Client，用来发 Signal、Query、Update、取消，或启动不立即等结果的 Workflow。
func (e *Env) Client() client.Client { return e.client }

// Context 返回测试期间有效的 context；测试因为 Workflow Task 失败等原因失败时它被取消，context.Cause 是原因。
func (e *Env) Context() context.Context { return e.ctx }

// RunWorkflow 启动 workflowType 并等它结束（跟随 continue-as-new 与重试），把结果解码进 out（可为 nil）。
// in 是 nil 时不带输入。
func (e *Env) RunWorkflow(workflowType string, in, out any) error {
	args := []any{}
	if in != nil {
		args = append(args, in)
	}
	run, err := e.client.ExecuteWorkflow(e.ctx, client.StartWorkflowOptions{}, workflowType, args...)
	if err == nil {
		err = run.Get(e.ctx, out)
	}
	if cause := context.Cause(e.ctx); err != nil && cause != nil {
		return cause
	}
	return err
}

// start 装配 Server、扫描器、Client 与 Worker。每启动一个组件就登记它的停止动作，中途失败时 close 只停已启动的。
func (e *Env) start() {
	t, options := e.t, &e.options
	t.Helper()
	if options.MaxTime <= 0 {
		options.MaxTime = defaultMaxTime
	}
	if options.MaxActivityAttempts <= 0 {
		options.MaxActivityAttempts = defaultMaxActivityAttempts
	}
	types, err := workflowtype.NewSet(options.WorkflowTypes...)
	if err != nil {
		t.Fatalf("tenutotest: %v", err)
	}
	telemetry := tenutotel.Providers{Logger: slog.New(slog.NewTextHandler(t.Output(), &slog.HandlerOptions{Level: slog.LevelError}))}
	e.server = assembly.NewServer(assembly.Options{
		Stores:         assembly.Stores{Executions: memory.NewExecutionManager()},
		WorkflowQueue:  memory.NewTaskQueue(queueSize),
		ActivityRouter: memory.NewActivityQueueRouter(queueSize),
		WorkflowTypes:  types,
	}, engine.WithTelemetry(telemetry),
		// 提交时就按时刻挂上全部定时器：扫描间隔放大后，窗口跟着放大才不会晚触发。
		engine.WithDueWindow(2*options.MaxTime),
		// 只有一个副本，提交方直接唤醒等待者；缺省的 100ms 轮询在跳过几十天时是几千万次。
		engine.WithRunWatchInterval(options.MaxTime))
	e.stops = append(e.stops, e.server.Stop)

	scanCtx, stopScan := context.WithCancel(context.Background())
	var scanning sync.WaitGroup
	scanning.Go(func() { _ = engine.DueScanner{Server: e.server, Interval: dueScanInterval}.Start(scanCtx) })
	e.stops = append(e.stops, func() { stopScan(); scanning.Wait() })

	handler := runtimehttp.NewRuntimeHTTPHandler(e.server)
	e.system = e.dial(&transport{env: e, handler: handler, system: true}, client.RetryOptions{})
	e.client = e.dial(&transport{env: e, handler: handler}, client.RetryOptions{Disabled: true})

	registry, queues := e.registry()
	w, err := worker.New(e.system, worker.Options{
		Workflows: options.Workflows, WorkflowTypes: options.WorkflowTypes,
		Activities: registry, ActivityTaskQueues: queues,
		WorkflowConcurrency: 4, ActivityConcurrency: activityConcurrency,
		Identity: identity, BuildID: identity,
		// 心跳间隔是 TTL 的一半：长于 MaxTime 就不会在跳时间时反复心跳。
		ActivityWorkerVersionHeartbeatTTL: 4 * options.MaxTime,
		Telemetry:                         telemetry,
	})
	if err != nil {
		t.Fatalf("tenutotest: %v", err)
	}
	e.stops = append(e.stops, w.Stop)
	w.Start(context.Background())
	if err := w.WaitReady(e.ctx); err != nil {
		t.Fatalf("tenutotest: start worker: %v", err)
	}

	stopWatch := make(chan struct{})
	var watching sync.WaitGroup
	watching.Go(func() { e.watch(stopWatch) })
	e.stops = append(e.stops, func() { close(stopWatch); watching.Wait() })
}

func (e *Env) dial(rt *transport, retry client.RetryOptions) client.Client {
	e.t.Helper()
	c, err := client.Dial(client.Options{
		HostPort: baseURL, Identity: identity, HTTPClient: &http.Client{Transport: rt}, Retry: retry,
		ContextPropagators: e.options.ContextPropagators, JSONUnmarshalers: e.options.JSONUnmarshalers,
	})
	if err != nil {
		e.t.Fatalf("tenutotest: %v", err)
	}
	// 长轮询缺省几十秒一次，跳过几十天时是几十万次请求。
	c.(runtimeclient.ConnProvider).RuntimeConn().SetLongPoll(rt.longPoll())
	return c
}

// registry 组出 Worker 用的 Activity 表：用户登记的每个类型，加上 Program 引用而没有登记的类型。实现统一经
// dispatch，执行时才决定用替身还是真实实现，所以 Worker 启动之后登记的替身照样生效。
//
// queues 在 served 之外补上 Program 声明的全部队列：替身与占位的类型在那里执行；真实实现派到 served 之外由
// checkQueues 判失败。
func (e *Env) registry() (*activity.Registry, []string) {
	t := e.t
	t.Helper()
	e.activities = e.options.Activities
	if e.activities == nil {
		e.activities = activity.NewRegistry()
	}
	e.refs = map[string]program.ActivityRef{}
	declared := []string{}
	for _, definition := range e.options.Workflows {
		_, data, err := definition.Load()
		if err != nil {
			t.Fatalf("tenutotest: %v", err)
		}
		var config program.WorkflowConfig
		if err := json.Unmarshal(data, &config); err != nil {
			t.Fatalf("tenutotest: decode workflow definition: %v", err)
		}
		for symbol, ref := range config.Activities {
			if ref.Type == "" {
				ref.Type = symbol
			}
			e.refs[ref.Type] = ref
			if ref.TaskQueue != "" {
				declared = append(declared, ref.TaskQueue)
			}
		}
	}
	registry := activity.NewRegistry()
	e.served = slices.Concat(e.options.ActivityTaskQueues, e.activities.Queues())
	if len(e.activities.Unqueued()) > 0 {
		e.served = append(e.served, protocol.DefaultActivityTaskQueue)
	}
	slices.Sort(e.served)
	e.served = slices.Compact(e.served)
	queues := slices.Concat(e.served, declared)
	add := func(contract activity.Contract, queue string) {
		if err := registry.RegisterContract(contract, queue, e.dispatch(contract.Type)); err != nil {
			t.Fatalf("tenutotest: %v", err)
		}
	}
	for _, contract := range e.activities.Contracts() {
		// 契约不兼容时 Server 不派发任务，测试只会停在这个 Activity 上走到 MaxTime。
		if ref, ok := e.refs[contract.Type]; ok {
			declared := activity.Contract{Type: contract.Type, Input: ref.Input, Output: ref.Output}
			for _, mismatch := range protocol.CompareActivityContracts(declared, []activity.Contract{contract}) {
				t.Fatalf("tenutotest: activity %q: the %s type registered in Options.Activities does not match the one in the Workflow definition %v; "+
					"run go generate after changing an Activity signature", contract.Type, mismatch.Field, mismatch.Issues)
			}
		}
		add(contract, e.activities.QueueOf(contract.Type))
	}
	for activityType, ref := range e.refs {
		if _, err := e.activities.Get(activityType); err == nil {
			continue
		}
		queue := ref.TaskQueue
		if queue == "" {
			queue = protocol.DefaultActivityTaskQueue
		}
		queues = append(queues, queue)
		add(activity.Contract{Type: activityType, Input: ref.Input, Output: ref.Output}, queue)
	}
	slices.Sort(queues)
	return registry, slices.Compact(queues)
}

// close 停掉气泡里的全部 goroutine：留下任何一个，synctest 报的死锁会盖住测试真正的失败原因。
func (e *Env) close() {
	if len(e.stops) > 0 && e.ctx.Err() == nil {
		// 回调不等结果就返回时，已经触发的 Workflow Task 先做完，它的失败才报得出来。
		synctest.Wait()
		e.checkPaused()
	}
	e.cancel(fmt.Errorf("tenutotest: the test has finished"))
	for _, stop := range slices.Backward(e.stops) {
		stop()
	}
}

// fail 让测试失败并取消 Context。同一个 key 只报一次：Workflow Task 会重试，同一个原因反复出现。
func (e *Env) fail(key, format string, args ...any) {
	e.mu.Lock()
	seen := e.reported[key]
	e.reported[key] = true
	e.mu.Unlock()
	if seen {
		return
	}
	err := fmt.Errorf("tenutotest: "+format, args...)
	e.t.Error(err)
	e.cancel(err)
}

// watch 在时间走到 MaxTime 时让测试失败；之前定期检查暂停的 Run，它们不会再推进，等到 MaxTime 只会丢掉原因。
func (e *Env) watch(stop <-chan struct{}) {
	limit := time.NewTimer(e.options.MaxTime)
	defer limit.Stop()
	ticker := time.NewTicker(pausedCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-e.ctx.Done():
			return
		case <-ticker.C:
			e.checkPaused()
		case <-limit.C:
			e.fail("max-time", "reached Options.MaxTime (%s of test time)%s", e.options.MaxTime, e.describeOpenRuns())
			return
		}
	}
}

func (e *Env) checkPaused() {
	for _, run := range e.openRuns() {
		if run.ConfigError != "" {
			e.fail("paused "+run.RunID, "run of %s (workflow ID %s) is paused: %s", run.WorkflowType, run.WorkflowID, run.ConfigError)
		}
	}
}

// openRuns 经 system 读取运行中的 Run：测试的 Context 这时可能已经取消。
func (e *Env) openRuns() []*client.WorkflowExecutionDescription {
	ctx := context.Background()
	list, err := e.system.ListWorkflow(ctx, client.ListWorkflowOptions{
		Statuses: []client.WorkflowExecutionStatus{client.WorkflowExecutionStatusRunning}, Limit: 100,
	})
	if err != nil {
		e.t.Logf("tenutotest: list runs: %v", err)
		return nil
	}
	runs := []*client.WorkflowExecutionDescription{}
	for _, info := range list.Executions {
		if run, err := e.system.DescribeWorkflowExecution(ctx, info.WorkflowID, info.RunID); err == nil {
			runs = append(runs, run)
		}
	}
	return runs
}

// describeOpenRuns 写出每个未结束的 Run 停在哪里。
func (e *Env) describeOpenRuns() string {
	runs := e.openRuns()
	if len(runs) == 0 {
		return "; no Workflow Run is open, raise Options.MaxTime if the test is meant to take this long"
	}
	var out strings.Builder
	out.WriteString("; open Runs:")
	for _, run := range runs {
		fmt.Fprintf(&out, "\n  %s (workflow ID %s)", run.WorkflowType, run.WorkflowID)
		if run.ConfigError != "" {
			fmt.Fprintf(&out, "\n    paused: %s", run.ConfigError)
		}
		if run.Blocked != nil {
			fmt.Fprintf(&out, "\n    blocked: %s: %s", run.Blocked.Cause, run.Blocked.Reason)
		}
		value, err := e.system.QueryWorkflow(context.Background(), run.WorkflowID, run.RunID, "__stack_trace")
		var trace map[string]any
		if err == nil {
			err = value.Get(&trace)
		}
		if err != nil {
			fmt.Fprintf(&out, "\n    stack trace unavailable: %v", err)
			continue
		}
		data, _ := json.Marshal(trace)
		fmt.Fprintf(&out, "\n    %s", data)
	}
	return out.String()
}

// taskFailed 记录 Worker 上报的 Workflow Task 失败。Server 会一直重试它，不在这里失败要等到 MaxTime。
func (e *Env) taskFailed(request runtimeapi.WorkflowTaskRuntimeFailedRequest) {
	task, err := e.server.TaskTokens().Decode(request.TaskToken)
	if err != nil {
		return
	}
	e.failTask(task, "%s: %s", request.Cause, request.Reason)
}

// taskCompleted 查看 Server 是否接受了一次命令提交。Server 拒绝命令时记下 WorkflowTaskFailed 而应答成功，或应答
// 错误、什么都不记；两种都会一直重试：等结果的测试要到 MaxTime 才结束，不等结果的测试会通过。
func (e *Env) taskCompleted(request runtimeapi.WorkflowTaskRuntimeCompleteRequest, status int, response string) {
	task, err := e.server.TaskTokens().Decode(request.TaskToken)
	if err != nil {
		return
	}
	state, err := e.server.GetWorkflowExecutionState(task.RunID)
	if err != nil {
		e.t.Logf("tenutotest: read run %s: %v", task.RunID, err)
		return
	}
	switch {
	case status == http.StatusOK:
		if state.Blocked.Cause != "" {
			e.failTask(task, "%s: %s", state.Blocked.Cause, state.Blocked.Reason)
			return
		}
		e.checkQueues(request.Commands)
	case status == http.StatusServiceUnavailable:
		// 请求没有生效（例如 Worker 正在停止）。
	case state.IsTerminal() || !state.WorkflowTaskOpen(task.ScheduledEventID):
		// 任务已经作废（Run 被终止，任务超时或被取代），Server 拒绝它的 token 是正常的。
	default:
		for _, command := range request.Commands {
			if command.WorkflowType != "" && !e.defines(command.WorkflowType) {
				e.failTask(task, "it starts Workflow Type %q, which this test does not register; add its definition to Options.Workflows", command.WorkflowType)
				return
			}
		}
		e.failTask(task, "the Server refused its commands with HTTP %d: %s", status, response)
	}
}

// failTask 让测试因 task 失败。每个 Run 只报一次。
func (e *Env) failTask(task protocol.Task, format string, args ...any) {
	e.fail("task "+task.RunID, "Workflow Task of %s (run ID %s) failed: "+format,
		append([]any{task.WorkflowType, task.RunID}, args...)...)
}

// defines 报告 workflowType 的定义是否在 Options.Workflows 里。
func (e *Env) defines(workflowType string) bool {
	return slices.ContainsFunc(e.options.Workflows, func(definition registration.Definition) bool {
		defined, _, err := definition.Load()
		return err == nil && defined == workflowType
	})
}

// checkQueues 让派到 served 之外的真实实现判失败：测试的 Worker 领得到它，照同样配置的生产 Worker 永远不执行。
// 给了结果的替身不受限制。
func (e *Env) checkQueues(commands []history.Command) {
	for _, command := range commands {
		if command.Type != history.CmdScheduleActivity || command.TaskQueue == "" || slices.Contains(e.served, command.TaskQueue) {
			continue
		}
		if _, err := e.activities.Get(command.ActivityType); err != nil {
			continue
		}
		e.mu.Lock()
		m := e.mocks[command.ActivityType]
		e.mu.Unlock()
		if m != nil && m.replaces() {
			continue
		}
		e.fail("queue "+command.ActivityType, "activity %q was scheduled on task queue %q, but these options serve only %q: "+
			"register it on that queue as the production Worker does, add the queue to Options.ActivityTaskQueues, or mock it",
			command.ActivityType, command.TaskQueue, e.served)
	}
}
