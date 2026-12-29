package integration

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/internal/worker"
	"github.com/donutnomad/tenuto/protocol"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/server/app/assembly"
	"github.com/donutnomad/tenuto/server/biz/service/engine"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// 收满 want 条 Signal 后结束；Query "count" 返回已处理的 Signal 数。
const bufferedSignalCounterSrc = `package flows

import (
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type Params struct {
	Want int ` + "`json:\"want\"`" + `
}

type Tick struct {
	V int ` + "`json:\"v\"`" + `
}

type State struct {
	N     int ` + "`json:\"n\"`" + `
	Total int ` + "`json:\"total\"`" + `
}

func W(ctx workflow.Context, p Params) (State, error) {
	s := State{}
	if err := workflow.SetQueryHandler(ctx, "count", func(ctx workflow.Context, _ map[string]any) map[string]any {
		return map[string]any{"n": s.N}
	}); err != nil {
		return s, err
	}
	if err := workflow.SetUpdateHandler(ctx, "peek", func(ctx workflow.Context, v int) (int, error) {
		return s.N + v, nil
	}); err != nil {
		return s, err
	}
	for i := 0; i < p.Want; i++ {
		var t Tick
		if err := workflow.WaitSignal(ctx, "tick").Get(ctx, &t); err != nil {
			return s, err
		}
		s.Total += t.V
		s.N++
	}
	return s, nil
}
`

// slowWorkflowTaskServer 是 Worker 看到的 Server：上报 Workflow Task 结果之前人为延迟（模拟执行很久的 Workflow Task），
// gate 打开时先报告进入、等测试放行。
type slowWorkflowTaskServer struct {
	*engine.Server
	delay   atomic.Int64 // 纳秒
	gate    atomic.Bool
	entered chan struct{}
	proceed chan struct{}
	done    chan struct{} // 测试结束时关闭，放行仍等在 gate 上的上报
}

func (s *slowWorkflowTaskServer) hold() {
	if s.gate.Load() {
		select {
		case s.entered <- struct{}{}:
		case <-s.done:
			return
		}
		select {
		case <-s.proceed:
		case <-s.done:
			return
		}
	}
	time.Sleep(time.Duration(s.delay.Load()))
}

func (s *slowWorkflowTaskServer) HandleWorkflowTaskCompleted(ctx context.Context, runID string, scheduledEventID int64, commands []historypkg.Command, workerIdentity string) error {
	s.hold()
	return s.Server.HandleWorkflowTaskCompleted(ctx, runID, scheduledEventID, commands, workerIdentity)
}

func (s *slowWorkflowTaskServer) CompleteWorkflowActivation(ctx context.Context, request historypkg.WorkflowTaskCompletionRequest) (historypkg.WorkflowTaskCompletionAck, error) {
	s.hold()
	return s.Server.CompleteWorkflowActivation(ctx, request)
}

// 长 Workflow Task 期间持续到达的 Signal（设计 A §8.2）：Signal 进缓冲区、应答事件 ID 为 0，Query 在这个 Workflow Task
// 完成之前看不到它；每个 Workflow Task 的 WorkflowTaskStarted 之后紧跟它的关闭事件；带 request ID 的重发（含缓冲中的
// 重发）只记一条，全部 Signal 不丢不重。
func TestLongWorkflowTaskBuffersSignals(t *testing.T) {
	t.Parallel()
	server := assembly.NewServer(assembly.Options{Stores: assembly.Stores{Executions: memory.NewExecutionManager()},
		WorkflowQueue: memory.NewTaskQueue(64), ActivityRouter: memory.NewActivityQueueRouter(64)})
	slow := &slowWorkflowTaskServer{Server: server, entered: make(chan struct{}), proceed: make(chan struct{}), done: make(chan struct{})}
	w := worker.New(slow, server, engine.NewActivityRuntimeService(server), activity.NewRegistry(),
		worker.WorkerOptions{WorkflowConcurrency: 2, ActivityConcurrency: 1, ActivityWorkerVersionRegistry: server, Identity: "slow-worker"})
	w.Start(context.Background())
	t.Cleanup(func() {
		close(slow.done)
		w.Stop()
		server.Stop()
	})
	h := &goWorkerHarness{t: t, server: server}
	h.register("buffered-signals", bufferedSignalCounterSrc)

	const wfID = "buffered-signals-1"
	const storm = 40
	runID := h.start("buffered-signals", wfID, map[string]any{"want": storm + 2})
	ctx := context.Background()
	count := func() int {
		t.Helper()
		q, err := server.QueryWorkflow(ctx, protocol.DefaultNamespace, wfID, runID, "count", nil)
		if err != nil {
			t.Fatal(err)
		}
		if q.QueryRejected {
			t.Fatalf("query rejected: %s", q.QueryError)
		}
		n, _ := q.QueryResult["n"].(int64)
		if f, ok := q.QueryResult["n"].(float64); ok {
			n = int64(f)
		}
		return int(n)
	}

	// 第一个 Workflow Task 完成之后（Query handler 已注册）拦住下一个：Signal A 写入 History 并调度它，它 started
	// 之后、完成之前到达的 Signal B 进缓冲区，应答 0；History 与 Query 都看不到 B。
	waitFor(t, 10*time.Second, func() bool {
		q, err := server.QueryWorkflow(ctx, protocol.DefaultNamespace, wfID, runID, "count", nil)
		return err == nil && !q.QueryRejected
	}, "the first workflow task to complete")
	slow.gate.Store(true)
	idA, err := server.SignalWorkflow(ctx, "", wfID, "", "tick", "sig-a", map[string]any{"v": 1})
	if err != nil {
		t.Fatal(err)
	}
	if idA == 0 {
		t.Errorf("signal without a started workflow task answered event ID 0, want its History event ID")
	}
	select {
	case <-slow.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the workflow task for signal A never reached completion")
	}
	idB, err := server.SignalWorkflow(ctx, "", wfID, "", "tick", "sig-b", map[string]any{"v": 1})
	if err != nil {
		t.Fatal(err)
	}
	if idB != 0 {
		t.Errorf("signal during a started workflow task answered event ID %d, want 0 (buffered)", idB)
	}
	if again, err := server.SignalWorkflow(ctx, "", wfID, "", "tick", "sig-b", map[string]any{"v": 1}); err != nil || again != 0 {
		t.Errorf("resent buffered signal = (%d, %v), want (0, nil)", again, err)
	}
	if n := countEvent(h.events(runID), historypkg.EventWorkflowSignaled); n != 1 {
		t.Errorf("history has %d WorkflowSignaled while signal B is buffered, want 1 (signal A)", n)
	}
	q, err := server.QueryWorkflow(ctx, protocol.DefaultNamespace, wfID, runID, "count", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(q.Signals) != 1 || q.Signals[0].EventID != idA {
		t.Errorf("query signals = %+v while signal B is buffered, want only signal A (event %d)", q.Signals, idA)
	}
	if n := count(); n != 0 {
		t.Errorf("query handler sees %d signals while their workflow task is started, want 0", n)
	}
	// 同一个 WFT 进行期间接受的 Update：只等 Accepted 的应答 accepted_event_id 为 0；等 Completed 的应答在 WFT 关闭、
	// WorkflowUpdateAccepted 写入 History 之后补上真实事件 ID。
	accepted, err := server.UpdateWorkflow(ctx, "", wfID, "", "peek", "upd-accepted", protocol.UpdateWaitStageEnums.Accepted, jsonPayloads(t, 0))
	if err != nil || accepted.AcceptedEventID != 0 {
		t.Errorf("update accepted while the workflow task is started = (%+v, %v), want accepted_event_id 0", accepted, err)
	}
	completedCh := make(chan protocol.WorkflowUpdateResult, 1)
	go func() {
		r, err := server.UpdateWorkflow(ctx, "", wfID, "", "peek", "upd-completed", protocol.UpdateWaitStageEnums.Completed, jsonPayloads(t, 0))
		if err != nil {
			t.Errorf("update waiting for completion: %v", err)
		}
		completedCh <- r
	}()
	waitFor(t, 10*time.Second, func() bool {
		state, err := server.GetWorkflowExecutionState(runID)
		return err == nil && state.BufferedEventCount == 3
	}, "the second update to be buffered")
	slow.gate.Store(false)
	slow.proceed <- struct{}{}
	// 这个 Workflow Task 完成时 B 写入 History，下一个 Workflow Task 处理它之后 Query 看到 A 与 B。
	waitFor(t, 10*time.Second, func() bool { return count() == 2 }, "query to see signals A and B")
	var completed protocol.WorkflowUpdateResult
	select {
	case completed = <-completedCh:
	case <-time.After(30 * time.Second):
		t.Fatal("update waiting for completion never returned")
	}
	var acceptedEventID int64
	for _, event := range h.events(runID) {
		if a := event.WorkflowUpdateAccepted; a != nil && a.UpdateID == "upd-completed" {
			acceptedEventID = event.ID
		}
	}
	if completed.Stage != protocol.UpdateReachedStageEnums.Completed || acceptedEventID == 0 || completed.AcceptedEventID != acceptedEventID {
		t.Errorf("update waiting for completion = %+v, want stage Completed and accepted_event_id %d", completed, acceptedEventID)
	}

	// Workflow Task 每次延迟 50ms 上报，Signal 每 5ms 一条，每 4 条重发一次上一条的 request ID。
	slow.delay.Store(int64(50 * time.Millisecond))
	var wg sync.WaitGroup
	var buffered atomic.Int64
	for i := 0; i < storm; i++ {
		requestID := fmt.Sprintf("sig-%d", i)
		id, err := server.SignalWorkflow(ctx, "", wfID, "", "tick", requestID, map[string]any{"v": 1})
		if err != nil {
			t.Fatalf("signal %d: %v", i, err)
		}
		if id == 0 {
			buffered.Add(1)
		}
		if i%4 == 3 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if _, err := server.SignalWorkflow(ctx, "", wfID, "", "tick", requestID, map[string]any{"v": 1}); err != nil {
					t.Errorf("resend %s: %v", requestID, err)
				}
			}()
		}
		time.Sleep(5 * time.Millisecond)
	}
	wg.Wait()
	output := h.output(runID)
	if output["n"] != int64(storm+2) || output["total"] != int64(storm+2) {
		t.Errorf("output = %v, want n = total = %d", output, storm+2)
	}
	if buffered.Load() == 0 {
		t.Errorf("no signal of the storm was buffered: the workflow tasks were not long enough")
	}

	events := h.events(runID)
	if n := countEvent(events, historypkg.EventWorkflowSignaled); n != storm+2 {
		t.Errorf("history has %d WorkflowSignaled, want %d", n, storm+2)
	}
	requestIDs := map[string]int{}
	for i, event := range events {
		if event.WorkflowSignaled != nil {
			requestIDs[event.WorkflowSignaled.RequestID]++
		}
		started := event.WorkflowTaskStarted
		if started == nil || i+1 == len(events) {
			continue
		}
		if next := events[i+1]; !historypkg.IsWorkflowTaskCloseEventType(next.EventType()) || next.FlatScheduledEventID() != started.ScheduledEventID {
			t.Errorf("WorkflowTaskStarted %d is followed by %s %d, want its close event: %s", event.ID, next.EventType(), next.ID, eventTypes(events))
		}
	}
	for requestID, n := range requestIDs {
		if n != 1 {
			t.Errorf("signal %s recorded %d times", requestID, n)
		}
	}
	state, err := server.GetWorkflowExecutionState(runID)
	if err != nil {
		t.Fatal(err)
	}
	if state.BufferedEventCount != 0 {
		t.Errorf("closed run keeps %d buffered events", state.BufferedEventCount)
	}
	t.Logf("%d of %d storm signals were buffered; history has %d events", buffered.Load(), storm, len(events))
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
