package engine_test

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/internal/executor"
	"github.com/donutnomad/tenuto/internal/worker"
	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/app/assembly"
	"github.com/donutnomad/tenuto/server/biz/domain/clock/clocktest"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/service/engine"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// staleCacheSource 同时处理 Signal 与 Update：同一批到达时 Update handler 先于 main 运行（对标 Temporal Go SDK 的
// SDKPriorityUpdateHandling），分属不同 Workflow Task 时按 Workflow Task 的先后。把跨越几个 Workflow Task 的增量当作一批
// 执行会改变 order，Update 的结果与 Run 的结果都会不同。收到 Signal a 的 Workflow Task 另外调度一个 timer。
const staleCacheSource = `package flows

import (
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type Sig struct {
	V string ` + "`json:\"v\"`" + `
}

func Flow(ctx workflow.Context) (map[string]any, error) {
	order := ""
	if err := workflow.SetUpdateHandler(ctx, "u", func(ctx workflow.Context, v string) (string, error) {
		order += "U" + v + "|"
		return order, nil
	}); err != nil {
		return nil, err
	}
	for i := 0; i < 3; i++ {
		var s Sig
		if err := workflow.WaitSignal(ctx, "s").Get(ctx, &s); err != nil {
			return nil, err
		}
		order += "S" + s.V + "|"
		if s.V == "a" {
			workflow.Go(ctx, func(ctx workflow.Context) {
				_ = workflow.Sleep(ctx, time.Hour)
			})
		}
	}
	return map[string]any{"order": order}, nil
}
`

// gatedWorkflowAPI 让测试决定 Worker 什么时候领取 Workflow Task：每次 poll 先取一个令牌。它还记下 Worker 收到的增量与
// 提交的命令，用来断言 Worker 处理的是哪一段 History、写出了哪些命令。
type gatedWorkflowAPI struct {
	*engine.Server
	polls chan struct{}

	mu          sync.Mutex
	activations []history.WorkflowActivation
	completions []history.WorkflowTaskCompletionRequest
}

func newGatedWorkflowAPI(server *engine.Server) *gatedWorkflowAPI {
	return &gatedWorkflowAPI{Server: server, polls: make(chan struct{}, 4)}
}

func (g *gatedWorkflowAPI) PollWorkflowTask(ctx context.Context) (protocol.TaskLease, error) {
	select {
	case <-g.polls:
	case <-ctx.Done():
		return protocol.TaskLease{}, ctx.Err()
	}
	return g.Server.PollWorkflowTask(ctx)
}

func (g *gatedWorkflowAPI) GetWorkflowActivation(ctx context.Context, request history.WorkflowActivationRequest) (history.WorkflowActivation, error) {
	activation, err := g.Server.GetWorkflowActivation(ctx, request)
	if err == nil {
		g.mu.Lock()
		g.activations = append(g.activations, activation)
		g.mu.Unlock()
	}
	return activation, err
}

func (g *gatedWorkflowAPI) CompleteWorkflowActivation(ctx context.Context, request history.WorkflowTaskCompletionRequest) (history.WorkflowTaskCompletionAck, error) {
	g.mu.Lock()
	g.completions = append(g.completions, request)
	g.mu.Unlock()
	return g.Server.CompleteWorkflowActivation(ctx, request)
}

func (g *gatedWorkflowAPI) recorded() ([]history.WorkflowActivation, []history.WorkflowTaskCompletionRequest) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]history.WorkflowActivation(nil), g.activations...), append([]history.WorkflowTaskCompletionRequest(nil), g.completions...)
}

// TestStaleExecutionCacheCatchesUpOnForeignWorkflowTasks 是去掉 sticky fence 的前提测试（设计 C 1.7）：Worker A 的执行缓存
// staleCacheFixture 是两个带执行缓存的 Worker（A、B）与一个假时钟 Server。Worker 只在拿到令牌时领取 Workflow Task。
type staleCacheFixture struct {
	t              *testing.T
	clk            *clocktest.Fake
	mgr            *memory.ExecutionManager
	server         *engine.Server
	apiA, apiB     *gatedWorkflowAPI
	cacheA, cacheB *executor.ExecutionCache
	runID          string
}

func newStaleCacheFixture(t *testing.T) *staleCacheFixture {
	f := &staleCacheFixture{t: t, clk: clocktest.NewFake(time.Date(2026, 11, 30, 8, 0, 0, 0, time.UTC))}
	f.mgr = memory.NewExecutionManager().WithClock(f.clk)
	f.server = assembly.NewServer(assembly.Options{Stores: assembly.Stores{Executions: f.mgr}, WorkflowQueue: memory.NewTaskQueue(16), ActivityRouter: engine.QueueActivityRouter{Queue: memory.NewTaskQueue(16)}, Clock: f.clk})
	registerGeneratedWorkflow(t, f.server, "stale-cache", staleCacheSource, execution.RunPolicyPinned)
	f.apiA, f.cacheA = f.newWorker("worker-a")
	f.apiB, f.cacheB = f.newWorker("worker-b")
	return f
}

func (f *staleCacheFixture) newWorker(identity string) (*gatedWorkflowAPI, *executor.ExecutionCache) {
	t := f.t
	cache, err := executor.NewExecutionCache(executor.ExecutionCacheConfig{MaxEntries: 10, MaxEstimatedBytes: 16 << 20, IdleTTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	api := newGatedWorkflowAPI(f.server)
	w := worker.NewWorkflowWorker(api, worker.WorkerOptions{Identity: identity, BuildID: "build-1", ExecutionCache: cache})
	ctx, cancel := context.WithCancel(context.Background())
	w.Start(ctx)
	t.Cleanup(func() {
		cancel()
		w.Stop()
	})
	if err := w.WaitReady(context.Background()); err != nil {
		t.Fatal(err)
	}
	return api, cache
}

func (f *staleCacheFixture) events() []history.Event {
	f.t.Helper()
	events, err := f.mgr.GetEvents(f.runID)
	if err != nil {
		f.t.Fatal(err)
	}
	return events
}

// waitFor 等到 History 满足 done。
func (f *staleCacheFixture) waitFor(what string, done func([]history.Event) bool) []history.Event {
	f.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		events := f.events()
		if done(events) {
			return events
		}
		if time.Now().After(deadline) {
			types := make([]history.EventType, len(events))
			for i, event := range events {
				types[i] = event.EventType()
			}
			f.t.Fatalf("timed out waiting for %s; history %v", what, types)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// completedBy 等到 History 里有 n 个 WorkflowTaskCompleted，返回完成它们的 Worker。
func (f *staleCacheFixture) completedBy(n int) []string {
	f.t.Helper()
	identities := func(events []history.Event) []string {
		var ids []string
		for _, event := range events {
			if event.WorkflowTaskCompleted != nil {
				ids = append(ids, event.WorkflowTaskCompleted.WorkerIdentity)
			}
		}
		return ids
	}
	return identities(f.waitFor("workflow task completions", func(events []history.Event) bool { return len(identities(events)) >= n }))
}

// fallBack 让 sticky schedule-to-start 期限过去：兜底扫描清除会话，open WFT 改投普通通道，另一个 Worker 才能领到。
func (f *staleCacheFixture) fallBack() {
	f.t.Helper()
	f.clk.Advance(10 * time.Second)
	if _, err := f.server.ScanDue(context.Background()); err != nil {
		f.t.Fatal(err)
	}
}

func (f *staleCacheFixture) signal(v string) {
	f.t.Helper()
	if _, err := f.server.SignalWorkflow(context.Background(), "", "", f.runID, "s", "", map[string]any{"v": v}); err != nil {
		f.t.Fatal(err)
	}
}

func (f *staleCacheFixture) update(id string) {
	f.t.Helper()
	arg, err := protocol.NewJSONPayload("1")
	if err != nil {
		f.t.Fatal(err)
	}
	if _, err := f.server.UpdateWorkflow(context.Background(), "", "", f.runID, "u", id, protocol.UpdateWaitStageEnums.Accepted, protocol.Payloads{arg}); err != nil {
		f.t.Fatal(err)
	}
}

// start 让 A 冷启动执行第 1 个 WFT（等 Signal）。
func (f *staleCacheFixture) start() {
	f.t.Helper()
	f.apiA.polls <- struct{}{}
	var err error
	if f.runID, err = startedRunID(f.server.StartWorkflow(context.Background(), "", "stale-cache", "stale-cache", "", nil)); err != nil {
		f.t.Fatal(err)
	}
	f.completedBy(1)
}

func countHistoryEvents(events []history.Event, typ history.EventType) int {
	n := 0
	for _, event := range events {
		if event.EventType() == typ {
			n++
		}
	}
	return n
}

// TestStaleExecutionCacheCatchesUpOnForeignWorkflowTasks 是去掉 sticky fence 的前提测试（设计 C 1.7）：Worker A 的执行缓存
// 停在第 1 个 Workflow Task 的边界，第 2 个 Workflow Task（Signal a，调度一个 timer）由 Worker B 冷恢复后完成，第 3 个
// Workflow Task（Update u-1）回到 A。A 的 session 游标落后，GetWorkflowActivation 给出的增量里夹着 B 已提交的 Workflow Task。
// A 不能把这段增量当作一批新事实继续执行（那样 Update handler 会抢在 Signal a 之前运行，得到 "U1|"，timer 也会再调度一次）：
// 它必须先按 B 的那一批重放并与 B 写下的命令事件比对，与冷恢复的分批相同，再执行最后一批。断言：
//   - A 第 3 个 Workflow Task 的增量确实含 B 的 WorkflowTaskCompleted（缓存命中陈旧的 session，没有逐出）；
//   - A 第 3 个 Workflow Task 只写出 Update 完成，没有重复调度 B 已调度的 timer；History 里只有一个 TimerScheduled；
//   - A 写出的 Update 结果是 "Sa|U1|"，Run 的结果是 "Sa|U1|Sb|Sc|"，与冷重放相同；
//   - History 里没有 WorkflowTaskFailed，各 Workflow Task 依次由 A、B、A、A 完成。
func TestStaleExecutionCacheCatchesUpOnForeignWorkflowTasks(t *testing.T) {
	t.Parallel()
	f := newStaleCacheFixture(t)
	f.start()

	// 第 2 个 WFT（Signal a）投给 sticky 的 A，A 不领取；回落后 B 从普通通道领到，冷恢复后执行并调度 timer。
	f.signal("a")
	f.fallBack()
	f.apiB.polls <- struct{}{}
	f.completedBy(2)
	if n := countHistoryEvents(f.events(), history.EventTimerScheduled); n != 1 {
		t.Fatalf("TimerScheduled after worker B's workflow task = %d, want 1", n)
	}

	// 第 3 个 WFT（Update u-1）投给 sticky 的 B，B 不领取；回落后 A 领到。A 的缓存仍停在第 1 个 WFT 的边界。
	f.update("u-1")
	f.fallBack()
	f.apiA.polls <- struct{}{}
	f.completedBy(3)

	activations, completions := f.apiA.recorded()
	if len(activations) != 1 || len(completions) != 2 {
		t.Fatalf("worker A activations = %d completions = %d, want the stale-cursor delta and two completions", len(activations), len(completions))
	}
	foreign := false
	for _, event := range activations[0].Events {
		if event.WorkflowTaskCompleted != nil && event.WorkflowTaskCompleted.WorkerIdentity == "worker-b" {
			foreign = true
		}
	}
	if !foreign {
		t.Fatalf("worker A delta = %+v, want it to contain worker B's committed workflow task", activations[0].Events)
	}
	if commands := completions[1].Commands; len(commands) != 1 || commands[0].Type != history.CmdCompleteWorkflowUpdate {
		t.Fatalf("worker A commands after catching up = %+v, want only the update completion (no repeated timer)", commands)
	}
	if snapshot := f.cacheA.Snapshot(); snapshot.Admissions != 1 || snapshot.Hits != 1 || len(snapshot.Evictions) != 0 {
		t.Fatalf("worker A cache after catching up = %+v, want one admission, one hit, no eviction", snapshot)
	}

	// 第 4 个 WFT（Signal b、c）投给 sticky 的 A，A 完成 Run。
	f.signal("b")
	f.signal("c")
	f.apiA.polls <- struct{}{}
	waitForRunStatus(t, f.server, f.runID, history.StatusCompleted)

	events := f.events()
	if failures := workflowFailures(events); len(failures) != 0 {
		t.Fatalf("unexpected workflow task failures: %v", failures)
	}
	if n := countHistoryEvents(events, history.EventTimerScheduled); n != 1 {
		t.Fatalf("TimerScheduled = %d, want 1", n)
	}
	var updateOrder string
	var output map[string]any
	for _, event := range events {
		if completed := event.WorkflowUpdateCompleted; completed != nil {
			if completed.Outcome == nil || completed.Outcome.Success == nil || completed.Outcome.Success.Decode(&updateOrder) != nil {
				t.Fatalf("update outcome = %+v", completed.Outcome)
			}
		}
		if event.WorkflowCompleted != nil {
			output = event.WorkflowCompleted.Output
		}
	}
	if updateOrder != "Sa|U1|" {
		t.Fatalf("update result = %q, want %q (worker A must replay worker B's workflow task before the update)", updateOrder, "Sa|U1|")
	}
	if want := map[string]any{"order": "Sa|U1|Sb|Sc|"}; !reflect.DeepEqual(output, want) {
		t.Fatalf("run output = %v, want %v", output, want)
	}
	if got, want := f.completedBy(4), []string{"worker-a", "worker-b", "worker-a", "worker-a"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("workflow tasks completed by %v, want %v", got, want)
	}
	// Run 结束时 Worker 按回执的 Terminal 逐出 session（invalidated），这是唯一一次逐出。
	if snapshot := f.cacheA.Snapshot(); snapshot.Admissions != 1 || snapshot.Hits != 2 || len(snapshot.Evictions) != 1 || snapshot.Evictions[protocol.ExecutionCacheEvictionInvalid] != 1 {
		t.Fatalf("worker A cache = %+v, want one admission, two hits and only the terminal eviction", snapshot)
	}
	if snapshot := f.cacheB.Snapshot(); snapshot.Admissions != 1 || snapshot.Hits != 0 {
		t.Fatalf("worker B cache = %+v, want one cold admission", snapshot)
	}
}

// TestStaleExecutionCacheRejectsForeignWorkflowTaskThatDoesNotReplay 是反例：第 2 个 WFT 由另一个 Worker 以与 Program 不符
// 的命令完成（timer ID 被改过）。A 追赶时重放这一批，与已提交的命令事件比对不一致：A 不能继续执行最后一批、不能提交第 3 个
// WFT，而是报告失败（不确定性），Run 不推进。
func TestStaleExecutionCacheRejectsForeignWorkflowTaskThatDoesNotReplay(t *testing.T) {
	t.Parallel()
	f := newStaleCacheFixture(t)
	f.start()

	// 第 2 个 WFT（Signal a）回落到普通通道后，由测试以 worker-b 的身份领取，提交一个 Program 不会写出的 timer。
	f.signal("a")
	f.fallBack()
	pollCtx, cancel := context.WithTimeout(protocol.WithWorkerInfo(context.Background(), protocol.WorkerInfo{
		Identity: "worker-b", BuildID: "build-1", WorkflowCapabilities: program.CurrentWLangCapabilities(),
	}), 30*time.Second)
	defer cancel()
	lease, err := f.server.PollWorkflowTask(pollCtx)
	if err != nil {
		t.Fatal(err)
	}
	forged := []history.Command{{Type: history.CmdScheduleTimer, TimerID: "forged-timer", Delay: time.Hour}}
	if err := f.server.HandleWorkflowTaskCompleted(protocol.WithWorkflowTaskToken(context.Background(), lease.Task.TaskToken),
		f.runID, lease.Task.ScheduledEventID, forged, "worker-b"); err != nil {
		t.Fatal(err)
	}
	f.completedBy(2)

	// 第 3 个 WFT（Update u-1）由 A 用停在第 1 个 WFT 边界的缓存领取。
	f.update("u-1")
	f.apiA.polls <- struct{}{}
	events := f.waitFor("worker A to fail the third workflow task", func(events []history.Event) bool {
		return countHistoryEvents(events, history.EventWorkflowTaskFailed) > 0
	})
	if _, completions := f.apiA.recorded(); len(completions) != 1 {
		t.Fatalf("worker A submitted %d completions, want only the first workflow task's", len(completions))
	}
	if got := f.completedBy(2); len(got) != 2 {
		t.Fatalf("workflow tasks completed by %v, want the third one not completed", got)
	}
	if n := countHistoryEvents(events, history.EventWorkflowUpdateCompleted); n != 0 {
		t.Fatalf("update completed %d times after a non-deterministic catch-up", n)
	}
	for _, event := range events {
		if failed := event.WorkflowTaskFailed; failed != nil {
			t.Logf("third workflow task failed: cause=%s reason=%s", failed.Cause, failed.Reason)
		}
	}
}
