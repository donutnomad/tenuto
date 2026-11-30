package engine_test

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/internal/executor"
	"github.com/donutnomad/tenuto/internal/worker"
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
// 执行会改变 order，Update 的结果与 Run 的结果都会不同。
const staleCacheSource = `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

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
// 停在第 1 个 Workflow Task 的边界，第 2 个 Workflow Task（Signal a）由 Worker B 冷恢复后完成，第 3 个 Workflow Task
// （Update u-1）回到 A。A 的 session 游标落后，GetWorkflowActivation 给出的增量里夹着 B 已提交的 Workflow Task。A 不能把
// 这段增量当作一批新事实继续执行（那样 Update handler 会抢在 Signal a 之前运行，得到 "U1|"）：它必须先按 B 的那一批
// 重放并与 B 写下的命令事件比对，与冷恢复的分批相同，再执行最后一批。断言：
//   - A 第 3 个 Workflow Task 的增量确实含 B 的 WorkflowTaskCompleted（缓存命中陈旧的 session，没有逐出）；
//   - A 写出的 Update 结果是 "Sa|U1|"，Run 的结果是 "Sa|U1|Sb|Sc|"，与冷重放相同；
//   - History 里没有 WorkflowTaskFailed，各 Workflow Task 依次由 A、B、A、A 完成。
func TestStaleExecutionCacheCatchesUpOnForeignWorkflowTasks(t *testing.T) {
	clk := clocktest.NewFake(time.Date(2026, 11, 30, 8, 0, 0, 0, time.UTC))
	mgr := memory.NewExecutionManager().WithClock(clk)
	server := assembly.NewServer(assembly.Options{Stores: assembly.Stores{Executions: mgr}, WorkflowQueue: memory.NewTaskQueue(16), ActivityRouter: engine.QueueActivityRouter{Queue: memory.NewTaskQueue(16)}, Clock: clk})
	registerGeneratedWorkflow(t, server, "stale-cache", staleCacheSource, execution.RunPolicyPinned)

	newWorker := func(identity string) (*gatedWorkflowAPI, *executor.ExecutionCache) {
		cache, err := executor.NewExecutionCache(executor.ExecutionCacheConfig{MaxEntries: 10, MaxEstimatedBytes: 16 << 20, IdleTTL: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		api := newGatedWorkflowAPI(server)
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
	apiA, cacheA := newWorker("worker-a")
	apiB, cacheB := newWorker("worker-b")
	var runID string
	// completedBy 等到 History 里有 n 个 WorkflowTaskCompleted，返回完成它们的 Worker。
	completedBy := func(n int) []string {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for {
			events, err := mgr.GetEvents(runID)
			if err != nil {
				t.Fatal(err)
			}
			var identities []string
			for _, event := range events {
				if event.WorkflowTaskCompleted != nil {
					identities = append(identities, event.WorkflowTaskCompleted.WorkerIdentity)
				}
			}
			if len(identities) >= n {
				return identities
			}
			if time.Now().After(deadline) {
				t.Fatalf("workflow tasks completed by %v, want %d completions", identities, n)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	// fallBack 让 sticky schedule-to-start 期限过去：兜底扫描清除会话，open WFT 改投普通通道，另一个 Worker 才能领到。
	fallBack := func() {
		t.Helper()
		clk.Advance(10 * time.Second)
		if _, err := server.ScanDue(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	signal := func(v string) {
		t.Helper()
		if _, err := server.SignalWorkflow(context.Background(), "", "", runID, "s", "", map[string]any{"v": v}); err != nil {
			t.Fatal(err)
		}
	}

	// 第 1 个 WFT：A 冷启动执行，等 Signal。
	apiA.polls <- struct{}{}
	var err error
	if runID, err = startedRunID(server.StartWorkflow(context.Background(), "", "stale-cache", "stale-cache", "", nil)); err != nil {
		t.Fatal(err)
	}
	completedBy(1)

	// 第 2 个 WFT（Signal a）投给 sticky 的 A，A 不领取；回落后 B 从普通通道领到，冷恢复后执行。
	signal("a")
	fallBack()
	apiB.polls <- struct{}{}
	completedBy(2)

	// 第 3 个 WFT（Update u-1）投给 sticky 的 B，B 不领取；回落后 A 领到。A 的缓存仍停在第 1 个 WFT 的边界。
	arg, err := protocol.NewJSONPayload("1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := server.UpdateWorkflow(context.Background(), "", "", runID, "u", "u-1", protocol.UpdateWaitStageEnums.Accepted, protocol.Payloads{arg}); err != nil {
		t.Fatal(err)
	}
	fallBack()
	apiA.polls <- struct{}{}
	completedBy(3)

	activations, _ := apiA.recorded()
	if len(activations) != 1 {
		t.Fatalf("worker A activations = %d, want the stale-cursor delta of the third workflow task", len(activations))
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

	// 第 4 个 WFT（Signal b、c）投给 sticky 的 A，A 完成 Run。
	signal("b")
	signal("c")
	apiA.polls <- struct{}{}
	waitForRunStatus(t, server, runID, history.StatusCompleted)

	events, err := mgr.GetEvents(runID)
	if err != nil {
		t.Fatal(err)
	}
	if failures := workflowFailures(events); len(failures) != 0 {
		t.Fatalf("unexpected workflow task failures: %v", failures)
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
	if got, want := completedBy(4), []string{"worker-a", "worker-b", "worker-a", "worker-a"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("workflow tasks completed by %v, want %v", got, want)
	}
	if snapshot := cacheA.Snapshot(); snapshot.Admissions != 1 || snapshot.Hits != 2 || snapshot.Evictions[protocol.ExecutionCacheEvictionGeneration] != 0 || snapshot.Evictions[protocol.ExecutionCacheEvictionInvalid] > 1 {
		t.Fatalf("worker A cache = %+v, want one admission and hits on the stale session", snapshot)
	}
	if snapshot := cacheB.Snapshot(); snapshot.Admissions != 1 || snapshot.Hits != 0 {
		t.Fatalf("worker B cache = %+v, want one cold admission", snapshot)
	}
}
