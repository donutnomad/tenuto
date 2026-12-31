package worker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/program"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/protocol/runtimeapi"
	"github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/worker"
	"github.com/donutnomad/tenuto/sdk/worker/testdata/typeflow/money"
	"github.com/donutnomad/tenuto/sdk/worker/testdata/typeflow/types"
	"github.com/donutnomad/tenuto/sdk/workflow"
	"github.com/donutnomad/tenuto/server/app/assembly"
	"github.com/donutnomad/tenuto/server/biz/domain/clock"
	"github.com/donutnomad/tenuto/server/biz/domain/clock/clocktest"
	"github.com/donutnomad/tenuto/server/biz/service/engine"
	"github.com/donutnomad/tenuto/server/http/runtimehttp"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// replaySrc 是重放检查用例的 Workflow 外壳，%s 是 Flow 的函数体。
const replaySrc = `package orders

import (
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
	"example.com/orders"
)

type Amount struct {
	Amount %s ` + "`json:\"amount\"`" + `
}

type Note struct {
	N int ` + "`json:\"n\"`" + `
}

func callA(ctx workflow.Context) error {
	var out map[string]any
	return workflow.ExecuteActivity(ctx, orders.A, map[string]any{}, workflow.ActivityOptions{StartToCloseTimeout: time.Minute}).Get(ctx, &out)
}

func callB(ctx workflow.Context) error {
	var out map[string]any
	return workflow.ExecuteActivity(ctx, orders.B, map[string]any{}, workflow.ActivityOptions{StartToCloseTimeout: time.Minute}).Get(ctx, &out)
}

func Flow(ctx workflow.Context, input map[string]any) (map[string]any, error) {
%s
	return map[string]any{}, nil
}
`

const (
	replayAB = `
	if err := callA(ctx); err != nil {
		return nil, err
	}
	if err := callB(ctx); err != nil {
		return nil, err
	}
	var go1 map[string]any
	if err := workflow.WaitSignal(ctx, "go").Get(ctx, &go1); err != nil {
		return nil, err
	}
`
	replayBA = `
	if err := callB(ctx); err != nil {
		return nil, err
	}
	if err := callA(ctx); err != nil {
		return nil, err
	}
	var go1 map[string]any
	if err := workflow.WaitSignal(ctx, "go").Get(ctx, &go1); err != nil {
		return nil, err
	}
`
	replayVersioned = `
	if workflow.GetVersion(ctx, "swap", workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		if err := callA(ctx); err != nil {
			return nil, err
		}
		if err := callB(ctx); err != nil {
			return nil, err
		}
	} else {
		if err := callB(ctx); err != nil {
			return nil, err
		}
		if err := callA(ctx); err != nil {
			return nil, err
		}
	}
	var go1 map[string]any
	if err := workflow.WaitSignal(ctx, "go").Get(ctx, &go1); err != nil {
		return nil, err
	}
`
	replayPayload = `
	var amount Amount
	if err := workflow.WaitSignal(ctx, "amount").Get(ctx, &amount); err != nil {
		return nil, err
	}
	var go1 map[string]any
	if err := workflow.WaitSignal(ctx, "go").Get(ctx, &go1); err != nil {
		return nil, err
	}
`
	replayIgnoresNote = `
	var go1 map[string]any
	if err := workflow.WaitSignal(ctx, "go").Get(ctx, &go1); err != nil {
		return nil, err
	}
`
	// 新版本开始读旧版本不读的 Signal：换版前的载荷检查不看它，已经收到的值解不进 Note。
	replayReadsNote = `
	workflow.Go(ctx, func(ctx workflow.Context) {
		var note Note
		_ = workflow.WaitSignal(ctx, "note").Get(ctx, &note)
	})
	var go1 map[string]any
	if err := workflow.WaitSignal(ctx, "go").Get(ctx, &go1); err != nil {
		return nil, err
	}
`
)

const (
	replayA = `
	if err := callA(ctx); err != nil {
		return nil, err
	}
`
	replayAWaits = replayA + replayIgnoresNote
	replayReject = `
	return nil, workflow.NewApplicationError("rejected", "Rejected")
`
	// 没有超时的 Activity：Worker 照常产出命令，Server 拒收。
	replayNoTimeout = `
	var out map[string]any
	if err := workflow.ExecuteActivity(ctx, orders.A, map[string]any{}, workflow.ActivityOptions{}).Get(ctx, &out); err != nil {
		return nil, err
	}
`
)

func replayDefinition(t *testing.T, workflowType, amountType, body string) registration.Definition {
	t.Helper()
	return e2eDefinition(t, workflowType, "Flow", strings.Replace(strings.Replace(replaySrc, "%s", amountType, 1), "%s", body, 1))
}

func replayActivities(t *testing.T) *activity.Registry {
	t.Helper()
	registry := activity.NewRegistry()
	for _, name := range []string{"orders.A", "orders.B"} {
		if err := activity.RegisterActivityOnQueue(registry, "orders", name, func(context.Context, map[string]any) (map[string]any, error) {
			return map[string]any{}, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	return registry
}

// replayEnv 是一个内存 Server；beforeRead 在 Server 应答 history-page 之前执行，pageSize 非零时 History 与 Run 列表
// 每页最多这么多条。
type replayEnv struct {
	t          *testing.T
	ctx        context.Context
	c          client.Client
	url        string
	registry   *activity.Registry
	mu         sync.Mutex
	beforeRead func(runID string)
	pageSize   int
	server     *engine.Server
}

func startReplayEnv(t *testing.T) *replayEnv {
	t.Helper()
	return startReplayEnvWithClock(t, nil)
}

// startReplayEnvWithClock 让 Server 用 serverClock 计时，nil 时用系统时钟。
func startReplayEnvWithClock(t *testing.T, serverClock clock.Clock) *replayEnv {
	t.Helper()
	env := &replayEnv{t: t, registry: replayActivities(t)}
	server := assembly.NewServer(assembly.Options{
		Stores:        assembly.Stores{Executions: memory.NewExecutionManager()},
		WorkflowQueue: memory.NewTaskQueue(64), ActivityRouter: memory.NewActivityQueueRouter(64),
		Clock: serverClock,
	})
	handler := runtimehttp.NewRuntimeHTTPHandler(server)
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == runtimeapi.WorkflowRuntimeHistoryPagePath {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			var request runtimeapi.WorkflowRuntimeHistoryPageRequest
			_ = json.Unmarshal(body, &request)
			env.mu.Lock()
			hook, pageSize := env.beforeRead, env.pageSize
			env.mu.Unlock()
			if hook != nil {
				hook(request.RunID)
			}
			if pageSize > 0 {
				request.PageSize = pageSize
				body, _ = json.Marshal(request)
				r.Body, r.ContentLength = io.NopCloser(bytes.NewReader(body)), int64(len(body))
			}
		}
		if r.URL.Path == runtimeapi.WorkflowRuntimeListRunsPath {
			env.mu.Lock()
			pageSize := env.pageSize
			env.mu.Unlock()
			if pageSize > 0 {
				var request runtimeapi.WorkflowRuntimeListRunsRequest
				_ = json.NewDecoder(r.Body).Decode(&request)
				request.Filter.Limit = pageSize
				body, _ := json.Marshal(request)
				r.Body, r.ContentLength = io.NopCloser(bytes.NewReader(body)), int64(len(body))
			}
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		httpServer.CloseClientConnections()
		httpServer.Close()
		server.Stop()
	})
	c, err := client.Dial(client.Options{HostPort: httpServer.URL})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	env.ctx, env.c, env.url, env.server = ctx, c, httpServer.URL, server
	return env
}

func (e *replayEnv) worker(definitions ...registration.Definition) *worker.Worker {
	e.t.Helper()
	return startE2EWorker(e.t, e.ctx, e.c, worker.Options{Workflows: definitions, Activities: e.registry, BuildID: "replay"})
}

func (e *replayEnv) start(workflowType, workflowID string, input map[string]any) string {
	e.t.Helper()
	run, err := e.c.ExecuteWorkflow(e.ctx, client.StartWorkflowOptions{ID: workflowID}, workflowType, input)
	if err != nil {
		e.t.Fatal(err)
	}
	return run.GetRunID()
}

func (e *replayEnv) signal(workflowID, name string, value map[string]any) {
	e.t.Helper()
	if err := e.c.SignalWorkflow(e.ctx, workflowID, "", name, value); err != nil {
		e.t.Fatal(err)
	}
}

func (e *replayEnv) history(workflowID, runID string) []historypkg.Event {
	e.t.Helper()
	var events []historypkg.Event
	iterator := e.c.GetWorkflowHistory(e.ctx, workflowID, runID)
	for iterator.HasNext() {
		event, err := iterator.Next()
		if err != nil {
			e.t.Fatal(err)
		}
		events = append(events, *event)
	}
	return events
}

// idle 等 Run 处理完全部事件停下：History 里有 activities 个完成的 Activity 与 signals 个 Signal，末尾是完成的 Workflow Task。
func (e *replayEnv) idle(workflowID string, activities, signals int) {
	e.t.Helper()
	for {
		completed, signaled := 0, 0
		events := e.history(workflowID, "")
		for _, event := range events {
			if event.ActivityCompleted != nil {
				completed++
			}
			if event.WorkflowSignaled != nil {
				signaled++
			}
		}
		if completed == activities && signaled == signals && len(events) > 0 && events[len(events)-1].WorkflowTaskCompleted != nil {
			return
		}
		if e.ctx.Err() != nil {
			e.t.Fatalf("%s did not become idle: %d activities, %d signals", workflowID, completed, signaled)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (e *replayEnv) check(options worker.ReplayerOptions, check worker.CheckRunningOptions) *worker.ReplayReport {
	e.t.Helper()
	replayer, err := worker.NewReplayer(options)
	if err != nil {
		e.t.Fatal(err)
	}
	report, err := replayer.CheckRunning(e.ctx, e.c, check)
	if err != nil {
		e.t.Fatal(err)
	}
	return report
}

// wantStatuses 核对报告里每个 Workflow ID 的结果，返回按 Workflow ID 索引的结果。
func wantStatuses(t *testing.T, report *worker.ReplayReport, want map[string]worker.ReplayStatus) map[string]worker.ReplayResult {
	t.Helper()
	got, results := map[string]worker.ReplayStatus{}, map[string]worker.ReplayResult{}
	for _, result := range report.Runs {
		got[result.WorkflowID], results[result.WorkflowID] = result.Status, result
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("statuses = %v, want %v\n%s", got, want, report)
	}
	return results
}

// outcome 等发布之后的 Run 走到结束、停住或暂停，按检查结果的分类返回。
func (e *replayEnv) outcome(workflowID, runID string) worker.ReplayStatus {
	e.t.Helper()
	for {
		description, err := e.c.DescribeWorkflowExecution(e.ctx, workflowID, runID)
		if err != nil {
			e.t.Fatal(err)
		}
		switch {
		case description.Status == client.WorkflowExecutionStatusCompleted:
			// 用例里的 Workflow 都要收到 go 才走完；没收到就完成是代码跳过了等待。
			if !slices.ContainsFunc(e.history(workflowID, runID), func(event historypkg.Event) bool {
				return event.WorkflowSignaled != nil && event.WorkflowSignaled.Name == "go"
			}) {
				return worker.ReplayEnded
			}
			return worker.ReplayOK
		case description.Status == client.WorkflowExecutionStatusFailed:
			return worker.ReplayEnded
		case description.ConfigError != "":
			return worker.ReplayPaused
		case description.Blocked != nil:
			return worker.ReplayBlocked
		}
		if e.ctx.Err() != nil {
			e.t.Fatalf("%s is still running", workflowID)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestReplayCheckMatchesDeployment：检查的结果与同一份新定义真的部署后每个 Run 的结局一致；检查本身不改变 Server 上的任何东西。
func TestReplayCheckMatchesDeployment(t *testing.T) {
	t.Parallel()
	env := startReplayEnv(t)
	v1 := []registration.Definition{
		replayDefinition(t, "swap", "int", replayAB),
		replayDefinition(t, "versioned", "int", replayAB),
		replayDefinition(t, "payload", "int", replayPayload),
		replayDefinition(t, "note", "int", replayIgnoresNote),
		replayDefinition(t, "early-result", "int", replayAWaits),
		replayDefinition(t, "early-error", "int", replayAWaits),
		replayDefinition(t, "next-step", "int", replayAWaits),
	}
	v2 := []registration.Definition{
		replayDefinition(t, "swap", "int", replayBA),
		replayDefinition(t, "versioned", "int", replayVersioned),
		replayDefinition(t, "payload", "string", replayPayload),
		replayDefinition(t, "note", "int", replayReadsNote),
		replayDefinition(t, "early-result", "int", replayA),
		replayDefinition(t, "early-error", "int", replayA+replayReject),
		// 收到还没处理的 go 之后才返回：正常推进。
		replayDefinition(t, "next-step", "int", replayAWaits),
	}
	first := env.worker(v1...)
	runs := map[string]string{}
	for workflowID, workflowType := range map[string]string{"swap-auto": "swap", "swap-pinned": "swap", "versioned": "versioned", "payload": "payload", "note": "note",
		"early-result": "early-result", "early-error": "early-error", "next-step": "next-step"} {
		runs[workflowID] = env.start(workflowType, workflowID, map[string]any{})
	}
	env.idle("swap-auto", 2, 0)
	env.idle("swap-pinned", 2, 0)
	env.idle("versioned", 2, 0)
	env.signal("payload", "amount", map[string]any{"amount": 7})
	env.idle("payload", 0, 1)
	env.signal("note", "note", map[string]any{"n": "not a number"})
	env.idle("note", 0, 1)
	env.idle("early-result", 1, 0)
	env.idle("early-error", 1, 0)
	env.idle("next-step", 1, 0)
	if err := env.c.UpdateWorkflowExecutionOptions(env.ctx, client.UpdateWorkflowExecutionOptions{WorkflowID: "swap-pinned", Policy: workflow.PolicyPinned}); err != nil {
		t.Fatal(err)
	}
	first.Stop()
	// next-step 的末批是还没处理的 go：检查时代码在这一步返回。
	env.signal("next-step", "go", map[string]any{})

	snapshot := func() map[string]any {
		state := map[string]any{}
		for workflowID, runID := range runs {
			description, err := env.c.DescribeWorkflowExecution(env.ctx, workflowID, runID)
			if err != nil {
				t.Fatal(err)
			}
			state[workflowID] = []any{description, env.history(workflowID, runID)}
		}
		return state
	}
	before := snapshot()
	report := env.check(worker.ReplayerOptions{Workflows: v2}, worker.CheckRunningOptions{Concurrency: 4})
	want := map[string]worker.ReplayStatus{
		"swap-auto": worker.ReplayBlocked, "swap-pinned": worker.ReplayOK, "versioned": worker.ReplayOK,
		"payload": worker.ReplayPaused, "note": worker.ReplayEnded,
		"early-result": worker.ReplayEnded, "early-error": worker.ReplayEnded, "next-step": worker.ReplayOK,
	}
	results := wantStatuses(t, report, want)
	if reason := results["swap-auto"].Reason; !strings.Contains(reason, "nondeterministic") || !strings.Contains(reason, "Workflow Task 1 (completed at event ") {
		t.Errorf("blocked reason = %q", reason)
	}
	if reason := results["payload"].Reason; !strings.Contains(reason, `signal "amount"`) {
		t.Errorf("paused reason = %q", reason)
	}
	for workflowID, want := range map[string]string{
		"early-result": "returns a result in Workflow Task ",
		"early-error":  "returns an error (rejected) in Workflow Task ",
		"note":         "the next Workflow Task fails the run: ",
	} {
		if reason := results[workflowID].Reason; !strings.Contains(reason, want) {
			t.Errorf("%s reason = %q", workflowID, reason)
		}
	}
	if results["swap-auto"].ProgramVersion == results["swap-pinned"].ProgramVersion {
		t.Errorf("auto_upgrade run was not checked against the new definition: %+v", results)
	}
	if report.OK() || len(report.Notes) != 0 {
		t.Errorf("OK = %v, notes = %v", report.OK(), report.Notes)
	}
	text := report.String()
	if first, _, _ := strings.Cut(text, "\n"); first != "replay check of namespace default: 8 running runs, 3 ok, 1 blocked, 3 ended, 1 paused" ||
		!strings.Contains(text, "workflow id swap-auto, run id "+runs["swap-auto"]) || strings.Contains(text, "swap-pinned") {
		t.Errorf("report:\n%s", text)
	}
	// 只换 Tenuto 版本：不给定义，每个 Run 用自己的 Program。
	wantStatuses(t, env.check(worker.ReplayerOptions{}, worker.CheckRunningOptions{WorkflowType: "swap"}),
		map[string]worker.ReplayStatus{"swap-auto": worker.ReplayOK, "swap-pinned": worker.ReplayOK})
	if after := snapshot(); !reflect.DeepEqual(before, after) {
		t.Fatalf("the check changed the server:\nbefore %v\nafter  %v", before, after)
	}

	env.worker(v2...)
	for workflowID := range runs {
		switch workflowID {
		case "next-step":
		case "early-result", "early-error":
			// 不给它们在等的 go，只触发下一个 Workflow Task。
			env.signal(workflowID, "other", map[string]any{})
		default:
			env.signal(workflowID, "go", map[string]any{})
		}
	}
	for workflowID, runID := range runs {
		if got := env.outcome(workflowID, runID); got != want[workflowID] {
			t.Errorf("%s after deployment = %s, check said %s", workflowID, got, want[workflowID])
		}
	}
	// 已经暂停的 Run 直接报 paused。
	again := env.check(worker.ReplayerOptions{Workflows: v2}, worker.CheckRunningOptions{WorkflowType: "payload"})
	results = wantStatuses(t, again, map[string]worker.ReplayStatus{"payload": worker.ReplayPaused})
	if !strings.HasPrefix(results["payload"].Reason, "already paused: ") {
		t.Errorf("reason = %q", results["payload"].Reason)
	}
}

// TestReplayCheckRollback：回滚到 Server 存过、但不是 latest 的定义：启动 Worker 不改变 latest，显式发布才换；两种情形检查与部署一致。
func TestReplayCheckRollback(t *testing.T) {
	t.Parallel()
	env := startReplayEnv(t)
	v1 := replayDefinition(t, "swap", "int", replayAB)
	v2 := replayDefinition(t, "swap", "int", replayBA)
	env.worker(v1).Stop()
	second := env.worker(v2)
	run := env.start("swap", "rolled", map[string]any{})
	env.idle("rolled", 2, 0)
	second.Stop()

	report := env.check(worker.ReplayerOptions{Workflows: []registration.Definition{v1}}, worker.CheckRunningOptions{})
	wantStatuses(t, report, map[string]worker.ReplayStatus{"rolled": worker.ReplayOK})
	if len(report.Notes) != 1 || !strings.Contains(report.Notes[0], "latest") || !strings.Contains(report.Notes[0], "-publish") {
		t.Fatalf("notes = %q", report.Notes)
	}
	published := env.check(worker.ReplayerOptions{Workflows: []registration.Definition{v1}}, worker.CheckRunningOptions{Publish: true})
	wantStatuses(t, published, map[string]worker.ReplayStatus{"rolled": worker.ReplayBlocked})

	// 不带 -publish 回滚：旧二进制的 Worker 继续执行 latest。
	env.worker(v1)
	env.signal("rolled", "go", map[string]any{})
	if got := env.outcome("rolled", run); got != worker.ReplayOK {
		t.Fatalf("rollback without publish = %s", got)
	}
	// 带 -publish 回滚：同样起法的 Run 换到 v1，停住。
	stuck := startReplayEnv(t)
	stuck.worker(v1).Stop()
	third := stuck.worker(v2)
	stuckRun := stuck.start("swap", "rolled", map[string]any{})
	stuck.idle("rolled", 2, 0)
	third.Stop()
	stuck.publish(v1)
	stuck.worker(v1)
	stuck.signal("rolled", "go", map[string]any{})
	if got := stuck.outcome("rolled", stuckRun); got != worker.ReplayBlocked {
		t.Fatalf("rollback with publish = %s", got)
	}
}

// publish 把 definition 显式设为 latest。
func (e *replayEnv) publish(definition registration.Definition) {
	e.t.Helper()
	_, data, err := definition.Load()
	if err != nil {
		e.t.Fatal(err)
	}
	e.post(runtimeapi.WorkflowRuntimeRegisterPath, runtimeapi.WorkflowRuntimeRegisterRequest{Workflow: data})
}

func (e *replayEnv) post(path string, request any) {
	e.t.Helper()
	body, err := json.Marshal(request)
	if err != nil {
		e.t.Fatal(err)
	}
	response, err := http.Post(e.url+path, "application/json", bytes.NewReader(body))
	if err != nil {
		e.t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		e.t.Fatalf("%s: %s", path, response.Status)
	}
}

// TestReplayCheckReadsEveryPage：Run 列表与 History 都分页。漏掉后面的 History，这两个 Run 会被误报成 ok。
func TestReplayCheckReadsEveryPage(t *testing.T) {
	t.Parallel()
	env := startReplayEnv(t)
	first := env.worker(replayDefinition(t, "swap", "int", replayAB))
	for _, workflowID := range []string{"one", "two", "three"} {
		env.start("swap", workflowID, map[string]any{})
	}
	for _, workflowID := range []string{"one", "two", "three"} {
		env.idle(workflowID, 2, 0)
	}
	first.Stop()
	env.mu.Lock()
	env.pageSize = 2
	env.mu.Unlock()
	report := env.check(worker.ReplayerOptions{Workflows: []registration.Definition{replayDefinition(t, "swap", "int", replayBA)}}, worker.CheckRunningOptions{})
	wantStatuses(t, report, map[string]worker.ReplayStatus{"one": worker.ReplayBlocked, "two": worker.ReplayBlocked, "three": worker.ReplayBlocked})
}

// TestReplayCheckKeepsLanguageLevel：新定义换了语义级别时，运行中的 auto_upgrade Run 留在原版本，不会因为新代码停住。
func TestReplayCheckKeepsLanguageLevel(t *testing.T) {
	t.Parallel()
	env := startReplayEnv(t)
	generated, err := sdkgen.GenerateFromSource([]byte(strings.Replace(strings.Replace(replaySrc, "%s", "int", 1), "%s", replayBA, 1)),
		sdkgen.Options{WorkflowType: "swap", FuncName: "Flow", Filename: "o.go", Lang: program.WLangLanguageV2})
	if err != nil {
		t.Fatal(err)
	}
	for symbol, ref := range generated.Workflow.Activities {
		ref.Type, ref.TaskQueue = symbol, "orders"
		generated.Workflow.Activities[symbol] = ref
	}
	v2 := definitionFor(t, generated.Workflow)
	first := env.worker(replayDefinition(t, "swap", "int", replayAB))
	run := env.start("swap", "level", map[string]any{})
	env.idle("level", 2, 0)
	first.Stop()
	wantStatuses(t, env.check(worker.ReplayerOptions{Workflows: []registration.Definition{v2}}, worker.CheckRunningOptions{}),
		map[string]worker.ReplayStatus{"level": worker.ReplayOK})
	env.worker(v2)
	env.signal("level", "go", map[string]any{})
	if got := env.outcome("level", run); got != worker.ReplayOK {
		t.Fatalf("after deployment = %s", got)
	}
}

// TestReplayCheckFixedWorker：Run 固定了目标 Worker 时，换版与否取决于那个 Worker 登记的 Activity，检查报 unchecked。
func TestReplayCheckFixedWorker(t *testing.T) {
	t.Parallel()
	env := startReplayEnv(t)
	v1 := replayDefinition(t, "swap", "int", replayIgnoresNote)
	startE2EWorker(t, env.ctx, env.c, worker.Options{Workflows: []registration.Definition{v1}, Activities: env.registry, Identity: "host-1", BuildID: "replay"})
	env.post(runtimeapi.WorkflowRuntimeSetWorkerTargetPath, runtimeapi.WorkflowRuntimeSetWorkerTargetRequest{WorkflowType: "swap", TargetWorkerIdentity: "host-1"})
	env.start("swap", "fixed", map[string]any{})
	env.idle("fixed", 0, 0)
	report := env.check(worker.ReplayerOptions{Workflows: []registration.Definition{replayDefinition(t, "swap", "int", replayReadsNote)}}, worker.CheckRunningOptions{})
	results := wantStatuses(t, report, map[string]worker.ReplayStatus{"fixed": worker.ReplayUnchecked})
	if reason := results["fixed"].Reason; !strings.Contains(reason, `"host-1"`) || report.OK() {
		t.Fatalf("reason = %q, OK = %v", reason, report.OK())
	}
}

// TestReplayCheckRunsInFlight：检查期间结束的 Run 不出现在报告里，也不算错误；子 Run 与 continue-as-new 出的 Run 都查到。
func TestReplayCheckRunsInFlight(t *testing.T) {
	t.Parallel()
	env := startReplayEnv(t)
	parent := replayDefinition(t, "parent", "int", `
	var out map[string]any
	if err := workflow.ExecuteChildWorkflow(ctx, "idle", map[string]any{}).Get(ctx, &out); err != nil {
		return nil, err
	}
`)
	idle := replayDefinition(t, "idle", "int", replayIgnoresNote)
	again := replayDefinition(t, "again", "int", `
	if input["last"] != true {
		return nil, workflow.ContinueAsNew(ctx, "again", map[string]any{"last": true})
	}
	var go1 map[string]any
	if err := workflow.WaitSignal(ctx, "go").Get(ctx, &go1); err != nil {
		return nil, err
	}
`)
	definitions := []registration.Definition{parent, idle, again}
	env.worker(definitions...)
	env.start("parent", "parent", map[string]any{})
	firstRun := env.start("again", "again", map[string]any{})
	gone := env.start("idle", "gone", map[string]any{})
	env.idle("gone", 0, 0)
	childRun := ""
	for childRun == "" {
		for _, event := range env.history("parent", "") {
			if event.ChildWorkflowStarted != nil {
				childRun = event.ChildWorkflowStarted.ChildRunID
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	description, err := env.c.DescribeWorkflowExecution(env.ctx, "", childRun)
	if err != nil {
		t.Fatal(err)
	}
	child := description.WorkflowID
	env.idle(child, 0, 0)
	for {
		description, err := env.c.DescribeWorkflowExecution(env.ctx, "again", "")
		if err != nil {
			t.Fatal(err)
		}
		if description.RunID != firstRun {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	env.idle("again", 0, 0)
	env.mu.Lock()
	env.beforeRead = func(runID string) {
		if runID == gone {
			if err := env.c.TerminateWorkflow(env.ctx, "gone", gone, "during check"); err != nil {
				t.Error(err)
			}
		}
	}
	env.mu.Unlock()
	report := env.check(worker.ReplayerOptions{Workflows: definitions}, worker.CheckRunningOptions{})
	wantStatuses(t, report, map[string]worker.ReplayStatus{"parent": worker.ReplayOK, child: worker.ReplayOK, "again": worker.ReplayOK})
	if !report.OK() || slices.ContainsFunc(report.Runs, func(r worker.ReplayResult) bool { return r.RunID == firstRun }) {
		t.Fatalf("report = %s", report)
	}
}

// TestReplayCheckKeepsBigIntegers：超过 2^53 的整数决定走哪个分支：读取丢了精度，重放就走到另一个 Activity。
func TestReplayCheckKeepsBigIntegers(t *testing.T) {
	t.Parallel()
	env := startReplayEnv(t)
	// 入口改成结构体：any 里的数在 Workflow 里是 float64，分不出这两个整数。
	source := strings.NewReplacer("input map[string]any)", "input Input)", "type Note struct", "type Input struct {\n\tN int64 `json:\"n\"`\n}\n\ntype Note struct").Replace(replaySrc)
	body := `
	if input.N == 9007199254740993 {
		if err := callA(ctx); err != nil {
			return nil, err
		}
	} else {
		if err := callB(ctx); err != nil {
			return nil, err
		}
	}
	var go1 map[string]any
	if err := workflow.WaitSignal(ctx, "go").Get(ctx, &go1); err != nil {
		return nil, err
	}
`
	definition := e2eDefinition(t, "big", "Flow", strings.Replace(strings.Replace(source, "%s", "int", 1), "%s", body, 1))
	env.worker(definition)
	env.start("big", "big", map[string]any{"n": int64(9007199254740993), "wide": json.Number("123456789012345678901234567890")})
	env.idle("big", 1, 0)
	for _, event := range env.history("big", "") {
		if event.ActivityScheduled != nil && event.ActivityScheduled.ActivityType != "orders.A" {
			t.Fatalf("activity = %s", event.ActivityScheduled.ActivityType)
		}
	}
	options := worker.ReplayerOptions{Workflows: []registration.Definition{definition}}
	wantStatuses(t, env.check(options, worker.CheckRunningOptions{}), map[string]worker.ReplayStatus{"big": worker.ReplayOK})
	replayer, err := worker.NewReplayer(options)
	if err != nil {
		t.Fatal(err)
	}
	if err := replayer.ReplayHistory(env.ctx, "big", env.history("big", "")); err != nil {
		t.Fatal(err)
	}
	if err := replayer.ReplayHistory(env.ctx, "other", nil); err == nil || !strings.Contains(err.Error(), `"other"`) {
		t.Fatalf("unknown type = %v", err)
	}
}

// TestReplayCheckDeclaredTypes：Program 用到声明类型而检查方没有登记时报 unchecked，登记后能判定。
func TestReplayCheckDeclaredTypes(t *testing.T) {
	t.Parallel()
	definitions, _ := typeFlowDefinitions(t, program.WLangLanguageV1)
	c, err := client.Dial(client.Options{HostPort: startTypedServer(t)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	startE2EWorker(t, ctx, c, worker.Options{Workflows: definitions, WorkflowTypes: types.Types(), Activities: typeActivities(t), BuildID: "types"}).Stop()
	// Run 还没有执行过 Workflow Task：检查按末批执行它。
	if _, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "typed"}, "types.flow", map[string]any{"Price": money.FromCents(500), "Count": 2}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		options worker.ReplayerOptions
		status  worker.ReplayStatus
	}{
		{worker.ReplayerOptions{Workflows: definitions}, worker.ReplayUnchecked},
		{worker.ReplayerOptions{}, worker.ReplayUnchecked},
		{worker.ReplayerOptions{Workflows: definitions, WorkflowTypes: types.Types()}, worker.ReplayOK},
	} {
		replayer, err := worker.NewReplayer(tc.options)
		if err != nil {
			t.Fatal(err)
		}
		report, err := replayer.CheckRunning(ctx, c, worker.CheckRunningOptions{})
		if err != nil {
			t.Fatal(err)
		}
		results := wantStatuses(t, report, map[string]worker.ReplayStatus{"typed": tc.status})
		if tc.status == worker.ReplayUnchecked && !strings.Contains(results["typed"].Reason, "worker.NewReplayer") {
			t.Fatalf("reason = %q", results["typed"].Reason)
		}
	}
}

// TestReplayHistoryOfClosedRuns：ReplayHistory 能重放已结束的 History：正常完成的；Server 关闭、末尾没有对应命令的（终止、超时），终止前还有
// 没处理的 Signal。改了命令顺序时照样报出来。
func TestReplayHistoryOfClosedRuns(t *testing.T) {
	t.Parallel()
	env := startReplayEnv(t)
	definition := replayDefinition(t, "swap", "int", replayAB)
	generated, err := sdkgen.GenerateFromSource([]byte(strings.Replace(strings.Replace(replaySrc, "%s", "int", 1), "%s", replayIgnoresNote, 1)),
		sdkgen.Options{WorkflowType: "short", FuncName: "Flow", Filename: "o.go"})
	if err != nil {
		t.Fatal(err)
	}
	generated.Workflow.RunTimeout = "300ms"
	short := definitionFor(t, generated.Workflow)

	first := env.worker(definition, short)
	completed := env.start("swap", "completed", map[string]any{})
	terminated := env.start("swap", "terminated", map[string]any{})
	timedOut := env.start("short", "timed-out", map[string]any{})
	env.idle("completed", 2, 0)
	env.idle("terminated", 2, 0)
	env.signal("completed", "go", map[string]any{})
	if got := env.outcome("completed", completed); got != worker.ReplayOK {
		t.Fatal(got)
	}
	if got := env.outcome("timed-out", timedOut); got != worker.ReplayEnded {
		t.Fatal(got)
	}
	first.Stop()
	env.signal("terminated", "go", map[string]any{})
	if err := env.c.TerminateWorkflow(env.ctx, "terminated", terminated, "stop"); err != nil {
		t.Fatal(err)
	}

	replayer, err := worker.NewReplayer(worker.ReplayerOptions{Workflows: []registration.Definition{definition, short}})
	if err != nil {
		t.Fatal(err)
	}
	for workflowID, workflowType := range map[string]string{"completed": "swap", "terminated": "swap", "timed-out": "short"} {
		if err := replayer.ReplayHistory(env.ctx, workflowType, env.history(workflowID, "")); err != nil {
			t.Errorf("%s: %v", workflowID, err)
		}
	}
	swapped, err := worker.NewReplayer(worker.ReplayerOptions{Workflows: []registration.Definition{replayDefinition(t, "swap", "int", replayBA)}})
	if err != nil {
		t.Fatal(err)
	}
	for _, workflowID := range []string{"completed", "terminated"} {
		if err := swapped.ReplayHistory(env.ctx, "swap", env.history(workflowID, "")); err == nil || !strings.Contains(err.Error(), "nondeterministic") {
			t.Errorf("%s with swapped activities: %v", workflowID, err)
		}
	}
}

// closed 等 Run 结束，返回它的完整 History。
func (e *replayEnv) closed(workflowID, runID string) []historypkg.Event {
	e.t.Helper()
	for {
		description, err := e.c.DescribeWorkflowExecution(e.ctx, workflowID, runID)
		if err != nil {
			e.t.Fatal(err)
		}
		if description.Status != client.WorkflowExecutionStatusRunning {
			return e.history(workflowID, runID)
		}
		if e.ctx.Err() != nil {
			e.t.Fatalf("%s is still running", workflowID)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestReplayHistoryComparesClosedRuns：已结束的 History 上，原来的代码通过，关闭方式或关闭位置变了的代码报错。
func TestReplayHistoryComparesClosedRuns(t *testing.T) {
	t.Parallel()
	const (
		next = `return nil, workflow.ContinueAsNew(ctx, "can", map[string]any{"last": true})`
		can  = `
	if input["last"] != true {
		if err := callA(ctx); err != nil {
			return nil, err
		}
		` + next + `
	}
`
		cancel = `
	if err := workflow.Sleep(ctx, time.Hour); err != nil {
		return nil, err
	}
`
		decode = `
	var note Note
	if err := workflow.WaitSignal(ctx, "note").Get(ctx, &note); err != nil {
		return nil, err
	}
`
		decodeAny = `
	var note map[string]any
	if err := workflow.WaitSignal(ctx, "note").Get(ctx, &note); err != nil {
		return nil, err
	}
`
		// 关闭它的 Workflow Task 里才产生的值：结果与下一代的入参都要读到当时的 marker。
		uuid = `
	return map[string]any{"id": workflow.RandomUUID(ctx)}, nil
`
		canUUID = `
	if input["last"] != true {
		return nil, workflow.ContinueAsNew(ctx, "can-uuid", map[string]any{"last": true, "id": workflow.RandomUUID(ctx)})
	}
`
		// 两个协程各自 continue-as-new，Server 记下先发出的那一条；类型留空沿用当前类型。
		canTwice = `
	if input["last"] != true {
		workflow.Go(ctx, func(ctx workflow.Context) {
			_ = workflow.ContinueAsNew(ctx, "", map[string]any{"last": true, "from": "lane"})
		})
		return nil, workflow.ContinueAsNew(ctx, "", map[string]any{"last": true, "from": "main"})
	}
`
		guarded = `
	if workflow.GetVersion(ctx, "extra", workflow.DefaultVersion, 1) != workflow.DefaultVersion {
		if err := callB(ctx); err != nil {
			return nil, err
		}
	}
`
	)
	replaceNext := func(statement string) string { return strings.Replace(can, next, statement, 1) }
	cases := []struct {
		workflowType string
		body         string
		// changed 以改法命名，值是新代码与应报的错误。
		changed map[string][2]string
	}{
		{"can", can, map[string][2]string{
			"completes":   {replaceNext(`return map[string]any{}, nil`), "history closes with WorkflowContinuedAsNew, replay produced CompleteWorkflow"},
			"fails":       {replaceNext(`return nil, workflow.NewApplicationError("rejected", "Rejected")`), "history closes with WorkflowContinuedAsNew, replay produced FailWorkflow"},
			"waits":       {replaceNext(`return nil, workflow.Sleep(ctx, time.Hour)`), "nondeterministic"},
			"other input": {replaceNext(`return nil, workflow.ContinueAsNew(ctx, "can", map[string]any{"last": false})`), `replayed input {"last":false} differs`},
			"other type":  {replaceNext(`return nil, workflow.ContinueAsNew(ctx, "else", map[string]any{"last": true})`), `continues as workflow type "else"`},
		}},
		{"cancel", cancel, map[string][2]string{
			"completes": {`
	_ = workflow.Sleep(ctx, time.Hour)
`, "history closes with WorkflowCancelled, replay produced CompleteWorkflow"},
		}},
		{"early", replayAWaits, map[string][2]string{
			"returns a result": {replayA, "returns a result in Workflow Task 2"},
			"returns an error": {replayA + replayReject, "returns an error (rejected) in Workflow Task 2"},
		}},
		// 载荷解不进类型，Run 失败结束：重放报同样的错误，两边一致。
		{"decode", decode, map[string][2]string{
			"reads another shape": {decodeAny, "history closes with WorkflowFailed, replay produced CompleteWorkflow"},
			"panics":              {decodeAny + "\tpanic(\"boom\")\n", "boom"},
		}},
		{"uuid", uuid, nil},
		{"can-uuid", canUUID, nil},
		{"can-twice", canTwice, nil},
		// 原代码没有 GetVersion，guarded 是按文档保护过的改动。
		{"version", "", map[string][2]string{"guarded by GetVersion": {guarded, ""}}},
	}

	env := startReplayEnv(t)
	var definitions []registration.Definition
	for _, c := range cases {
		definitions = append(definitions, replayDefinition(t, c.workflowType, "int", c.body))
	}
	env.worker(definitions...)
	replay := func(workflowType, body string, events []historypkg.Event) error {
		t.Helper()
		replayer, err := worker.NewReplayer(worker.ReplayerOptions{Workflows: []registration.Definition{replayDefinition(t, workflowType, "int", body)}})
		if err != nil {
			t.Fatal(err)
		}
		return replayer.ReplayHistory(env.ctx, workflowType, events)
	}
	for _, c := range cases {
		run := env.start(c.workflowType, c.workflowType, map[string]any{})
		switch c.workflowType {
		case "cancel":
			if err := env.c.CancelWorkflow(env.ctx, c.workflowType, run); err != nil {
				t.Fatal(err)
			}
		case "decode":
			env.idle(c.workflowType, 0, 0)
			env.signal(c.workflowType, "note", map[string]any{"n": "not a number"})
		case "early":
			env.idle(c.workflowType, 1, 0)
			env.signal(c.workflowType, "go", map[string]any{})
		}
		events := env.closed(c.workflowType, run)
		if err := replay(c.workflowType, c.body, events); err != nil {
			t.Errorf("%s unchanged: %v", c.workflowType, err)
		}
		for name, changed := range c.changed {
			err := replay(c.workflowType, changed[0], events)
			switch want := changed[1]; {
			case want == "":
				if err != nil {
					t.Errorf("%s %s: %v", c.workflowType, name, err)
				}
			case err == nil || !strings.Contains(err.Error(), want):
				t.Errorf("%s %s: error = %v, want %q", c.workflowType, name, err, want)
			}
		}
		if c.workflowType != "uuid" {
			continue
		}
		// History 超限时 Server 丢掉整批命令（含 marker），只写终态事件。
		limited := slices.Clone(events[:len(events)-2])
		limited = append(limited, historypkg.NewWorkflowFailedEvent("workflow history limit exceeded", ""))
		limited[len(limited)-1].WorkflowFailed.Failure.Type = "HistoryLimitExceeded"
		if err := replay(c.workflowType, c.body, limited); err != nil {
			t.Errorf("closed at the history limit: %v", err)
		}
	}
}

// TestReplayCheckServerRefusal：重放看不到 Server 拒收命令，检查按 History 里的失败记录给结果。Server 的时钟停住，失败后
// Run 一直停在退避里；起点取当前时间，Activity 的期限按它计算。
func TestReplayCheckServerRefusal(t *testing.T) {
	t.Parallel()
	clock := clocktest.NewFake(time.Now())
	env := startReplayEnvWithClock(t, clock)
	refused := replayDefinition(t, "refused", "int", replayNoTimeout)
	generated, err := sdkgen.GenerateFromSource([]byte(strings.Replace(strings.Replace(replaySrc, "%s", "int", 1), "%s", replayA, 1)),
		sdkgen.Options{WorkflowType: "unrouted", FuncName: "Flow", Filename: "o.go"})
	if err != nil {
		t.Fatal(err)
	}
	// 没写 task queue，也没有 Worker 登记这个 Activity。
	for symbol, ref := range generated.Workflow.Activities {
		ref.Type = "orders.unrouted"
		generated.Workflow.Activities[symbol] = ref
	}
	unrouted := definitionFor(t, generated.Workflow)
	swapAB := replayDefinition(t, "swap", "int", replayAB)
	first := env.worker(refused, unrouted, swapAB)
	env.start("refused", "refused", map[string]any{})
	env.start("unrouted", "unrouted", map[string]any{})
	env.start("swap", "swap", map[string]any{})
	env.idle("swap", 2, 0)
	first.Stop()
	swapBA := replayDefinition(t, "swap", "int", replayBA)
	second := env.worker(refused, unrouted, swapBA)
	env.signal("swap", "go", map[string]any{})
	for workflowID, cause := range map[string]string{"refused": "bad_schedule_activity_attributes", "unrouted": "activity_route_unavailable", "swap": "non_deterministic_error"} {
		for {
			description, err := env.c.DescribeWorkflowExecution(env.ctx, workflowID, "")
			if err != nil {
				t.Fatal(err)
			}
			if description.Blocked != nil {
				if description.Blocked.Cause != cause {
					t.Fatalf("%s blocked by %s: %s", workflowID, description.Blocked.Cause, description.Blocked.Reason)
				}
				break
			}
			if env.ctx.Err() != nil {
				t.Fatalf("%s is not blocked", workflowID)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	second.Stop()

	// refused 与 unrouted 的代码没改，swap 换成能重放它的写法：它被非确定性错误停住，这种失败重放自己能判定。
	report := env.check(worker.ReplayerOptions{Workflows: []registration.Definition{refused, unrouted, replayDefinition(t, "swap", "int", replayVersioned)}},
		worker.CheckRunningOptions{})
	results := wantStatuses(t, report, map[string]worker.ReplayStatus{"refused": worker.ReplayBlocked, "unrouted": worker.ReplayUnchecked, "swap": worker.ReplayOK})
	if reason := results["refused"].Reason; !strings.HasPrefix(reason, "already blocked: bad_schedule_activity_attributes: ") || !strings.Contains(reason, "StartToCloseTimeout") {
		t.Errorf("refused reason = %q", reason)
	}
	if reason := results["unrouted"].Reason; !strings.Contains(reason, "refused the last Workflow Task with activity_route_unavailable: ") {
		t.Errorf("unrouted reason = %q", reason)
	}
	// 只换 Tenuto 版本：每个 Run 按 Server 上的 Program，swap 的 latest 仍是停住它的那一份。
	wantStatuses(t, env.check(worker.ReplayerOptions{}, worker.CheckRunningOptions{}),
		map[string]worker.ReplayStatus{"refused": worker.ReplayBlocked, "unrouted": worker.ReplayUnchecked, "swap": worker.ReplayBlocked})

	repaired := env.check(worker.ReplayerOptions{Workflows: []registration.Definition{replayDefinition(t, "refused", "int", replayA)}},
		worker.CheckRunningOptions{WorkflowType: "refused"})
	results = wantStatuses(t, repaired, map[string]worker.ReplayStatus{"refused": worker.ReplayUnchecked})
	if reason := results["refused"].Reason; !strings.Contains(reason, "refused the last Workflow Task with bad_schedule_activity_attributes: ") ||
		!strings.Contains(reason, "cannot tell") {
		t.Errorf("repaired reason = %q", reason)
	}

	// 先停 Worker 再检查：重试任务已经排队，Server 不再报告 blocked，结果不变。
	clock.Advance(time.Hour)
	if _, err := env.server.ScanDue(env.ctx); err != nil {
		t.Fatal(err)
	}
	if description, err := env.c.DescribeWorkflowExecution(env.ctx, "refused", ""); err != nil || description.Blocked != nil {
		t.Fatalf("describe = %+v, %v, want a queued retry", description, err)
	}
	wantStatuses(t, env.check(worker.ReplayerOptions{Workflows: []registration.Definition{refused}}, worker.CheckRunningOptions{WorkflowType: "refused"}),
		map[string]worker.ReplayStatus{"refused": worker.ReplayBlocked})
}
