package engine

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/program/programtest"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/clock/clocktest"
	"github.com/donutnomad/tenuto/server/biz/domain/dispatch"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/domain/sticky"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// ============================================
// sticky schedule-to-start 回落（到期事项 DueStickyFallback）
// ============================================
// - Happy Path: 定向投递挂上加速 timer，期限一到清除会话；队列不自己回落时（内存队列）同时改投普通队列。
// - Happy Path: 提交副本退出后，共用后端的另一个 Server 由到期扫描挂上同一个期限，按期限回落。
// - Edge Case: TaskQ 这类自己在 routing deadline 回落的队列只清除会话、不再投。
// - Edge Case: 期限之前不回落；已被领取的 WFT 不回落，且它的回落 timer 随领取停掉、回落 handler 不开加锁事务。
// - Edge Case: 会话已失效（执行代数变了）时到期，内存队列也按普通路由改投，改投沿用投递意图的 TraceContext。
// - Concurrency: 回落与 sticky Worker 的迟到领取只有一方开始 WFT；回落之后原 Worker 领到的定向投递按已改投处理。
// ============================================

// countingStickyQueue 只计数，不交付任务；handlesDeadline 模拟 TaskQ 自己在 routing deadline 回落。
type countingStickyQueue struct {
	handlesDeadline bool
	normalEnqueues  atomic.Int32
	stickyEnqueues  atomic.Int32
	lastNormal      atomic.Pointer[protocol.Task]
}

func (q *countingStickyQueue) HandlesStickyRoutingDeadline() bool { return q.handlesDeadline }

func (q *countingStickyQueue) Enqueue(_ context.Context, task protocol.Task) error {
	q.lastNormal.Store(&task)
	q.normalEnqueues.Add(1)
	return nil
}

func (q *countingStickyQueue) EnqueueSticky(context.Context, string, protocol.Task) error {
	q.stickyEnqueues.Add(1)
	return nil
}

func (*countingStickyQueue) Dequeue(context.Context) (protocol.TaskLease, error) {
	return protocol.TaskLease{}, context.Canceled
}

func (*countingStickyQueue) DequeueForWorker(context.Context, string) (protocol.TaskLease, error) {
	return protocol.TaskLease{}, context.Canceled
}

func (*countingStickyQueue) Ack(context.Context, protocol.TaskLease) error  { return nil }
func (*countingStickyQueue) Nack(context.Context, protocol.TaskLease) error { return nil }

// stickyFallbackFixture 是一个 Run：首个 WFT 由 owner-worker 增量完成、会话随完成事务绑定给它；一分钟后调度的下一个
// WFT（scheduledEventID）定向投给 owner-worker，期限 deadline。
type stickyFallbackFixture struct {
	srv              *Server
	mgr              *memory.ExecutionManager
	clk              *clocktest.Fake
	runID            string
	scheduledEventID int64
	deadline         time.Time
}

func newStickyFallbackFixture(t *testing.T, queue dispatch.TaskQueue) stickyFallbackFixture {
	t.Helper()
	mgr := memory.NewExecutionManager()
	clk := clocktest.NewFake(testClockStart)
	srv := assembleServerWithClock(mgr, queue, newTestTaskQueue(), clk)
	t.Cleanup(srv.Stop)
	if _, err := srv.Definitions().RegisterWorkflowInNamespace(protocol.DefaultNamespace, &program.WorkflowConfig{Type: "sticky-fallback", Program: programtest.Noop()}); err != nil {
		t.Fatal(err)
	}
	runID, err := startedRunID(srv.StartWorkflow(context.Background(), "", "sticky-fallback", "sticky-fallback", "", nil))
	if err != nil {
		t.Fatal(err)
	}
	if memQueue, ok := queue.(*memory.TaskQueue); ok {
		if _, ok := takeQueued(memQueue); !ok {
			t.Fatal("start did not dispatch the first workflow task")
		}
	}
	state, err := mgr.GetWorkflowExecutionState(runID)
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.RunInTx(func(tx execution.ExecutionTx) error {
		completedID, _, err := tx.AppendWorkflowTaskClosed(runID, runID, runID, history.NewWorkflowTaskCompletedEvent(state.OpenWorkflowTaskEventID, "owner-worker"))
		if err != nil {
			return err
		}
		_, err = execution.CommitWorkflowTaskStickySession(tx, runID, completedID, "owner-worker", "build-1")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	// 绑定不随时间失效：一分钟后调度的 WFT 仍投给 sticky Worker。
	clk.Advance(time.Minute)
	if err := srv.scheduleWorkflowTask(context.Background(), runID, execution.ScheduleWorkflowTaskOptions{Resume: true}); err != nil {
		t.Fatal(err)
	}
	session, state, err := mgr.GetStickySession(runID)
	if err != nil {
		t.Fatal(err)
	}
	deadline, ok := session.Deadline(state.WorkflowTaskView())
	if !ok || !deadline.Equal(clk.Now().Add(sticky.ScheduleToStartTimeout)) {
		t.Fatalf("sticky schedule-to-start deadline = %v ok=%v, want %v", deadline, ok, clk.Now().Add(sticky.ScheduleToStartTimeout))
	}
	return stickyFallbackFixture{srv: srv, mgr: mgr, clk: clk, runID: runID, scheduledEventID: state.OpenWorkflowTaskEventID, deadline: deadline}
}

func (f stickyFallbackFixture) session(t *testing.T) sticky.Session {
	t.Helper()
	session, _, err := f.mgr.GetStickySession(f.runID)
	if err != nil {
		t.Fatal(err)
	}
	return session
}

// advanceTo 把假时钟推进到 at，期间到期的 timer（加速 timer 与扫描器挂上的）同步触发。
func (f stickyFallbackFixture) advanceTo(at time.Time) { f.clk.Advance(at.Sub(f.clk.Now())) }

func (f stickyFallbackFixture) startedCount(t *testing.T) int {
	t.Helper()
	events, err := f.mgr.GetEvents(f.runID)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, event := range events {
		if event.EventType() == history.EventWorkflowTaskStarted && event.WorkflowTaskStarted.ScheduledEventID == f.scheduledEventID {
			count++
		}
	}
	return count
}

// 定向投递挂上的加速 timer 按期限触发：期限前 1ms 会话不变、不再投；到期时清除会话，内存队列的定向投递不会自己回落，
// 同时按普通路由再投一份。不经兜底扫描的补投。
func TestStickyFallbackRedispatchesAtDeadline(t *testing.T) {
	t.Parallel()
	queue := &countingStickyQueue{}
	f := newStickyFallbackFixture(t, queue)
	if queue.stickyEnqueues.Load() != 1 {
		t.Fatalf("sticky enqueues = %d, want the workflow task routed sticky", queue.stickyEnqueues.Load())
	}
	normalAtStart := queue.normalEnqueues.Load()

	f.advanceTo(f.deadline.Add(-time.Millisecond))
	if session := f.session(t); session.WorkerIdentity != "owner-worker" || queue.normalEnqueues.Load() != normalAtStart {
		t.Fatalf("sticky fell back before its deadline: identity=%q normal enqueues=%d", session.WorkerIdentity, queue.normalEnqueues.Load())
	}
	f.advanceTo(f.deadline)
	if session := f.session(t); session.WorkerIdentity != "" {
		t.Fatalf("sticky session not cleared at its deadline: %+v", session)
	}
	if queue.normalEnqueues.Load() != normalAtStart+1 || queue.stickyEnqueues.Load() != 1 {
		t.Fatalf("enqueues after fallback: normal=%d sticky=%d, want %d/1", queue.normalEnqueues.Load(), queue.stickyEnqueues.Load(), normalAtStart+1)
	}
}

// 队列自己在 routing deadline 把定向投递交给普通 poller 时（TaskQ），回落只清除会话、不再投。
func TestStickyFallbackOnlyClearsWhenQueueHandlesDeadline(t *testing.T) {
	t.Parallel()
	queue := &countingStickyQueue{handlesDeadline: true}
	f := newStickyFallbackFixture(t, queue)
	normalAtStart := queue.normalEnqueues.Load()
	f.advanceTo(f.deadline)
	if session := f.session(t); session.WorkerIdentity != "" || session.Generation != 2 {
		t.Fatalf("sticky session after the deadline = %+v, want cleared at generation 2", session)
	}
	if queue.normalEnqueues.Load() != normalAtStart || queue.stickyEnqueues.Load() != 1 {
		t.Fatalf("enqueues: normal=%d sticky=%d, want %d/1", queue.normalEnqueues.Load(), queue.stickyEnqueues.Load(), normalAtStart)
	}
}

// 提交副本 A 定向投递后退出（它的 timer 随之停掉）：共用后端的 B 是到期扫描者，期限进入扫描窗口时挂上，按期限回落。
func TestStickyFallbackByScannerAfterCommitterStops(t *testing.T) {
	t.Parallel()
	queue := &countingStickyQueue{}
	f := newStickyFallbackFixture(t, queue)
	f.srv.Stop()
	normalAtStart := queue.normalEnqueues.Load()
	scanner := assembleServerWithClock(f.mgr, queue, newTestTaskQueue(), f.clk)
	t.Cleanup(scanner.Stop)

	f.advanceTo(f.deadline.Add(-time.Millisecond))
	if session := f.session(t); session.WorkerIdentity != "owner-worker" {
		t.Fatalf("sticky fell back before its deadline: %+v", session)
	}
	f.advanceTo(f.deadline)
	if session := f.session(t); session.WorkerIdentity != "" {
		t.Fatalf("scanner did not fall back at the deadline: %+v", session)
	}
	if queue.normalEnqueues.Load() != normalAtStart+1 {
		t.Fatalf("normal enqueues = %d, want %d", queue.normalEnqueues.Load(), normalAtStart+1)
	}
}

// 期限过后才成为扫描者的 Server（例如 leader 切换）在第一轮扫描就挂上已过期的事项，立即回落。
func TestStickyFallbackOverdueFiresOnFirstScan(t *testing.T) {
	t.Parallel()
	queue := &countingStickyQueue{}
	f := newStickyFallbackFixture(t, queue)
	f.srv.Stop()
	f.advanceTo(f.deadline.Add(DefaultDueScanInterval))
	if session := f.session(t); session.WorkerIdentity != "owner-worker" {
		t.Fatalf("stopped server fell back: %+v", session)
	}
	scanner := assembleServerWithClock(f.mgr, queue, newTestTaskQueue(), f.clk)
	t.Cleanup(scanner.Stop)
	waitFor(t, "the overdue sticky fallback", func() bool { return f.session(t).WorkerIdentity == "" })
}

// 已被领取的 WFT 留给领取它的 Worker：期限过后会话不变、不再投。
func TestStickyFallbackLeavesStartedWorkflowTaskAlone(t *testing.T) {
	t.Parallel()
	queue := memory.NewTaskQueue(16)
	f := newStickyFallbackFixture(t, queue)
	ctx, cancel := context.WithTimeout(stickyWorkerContext("owner-worker"), 30*time.Second)
	defer cancel()
	lease, err := f.srv.PollWorkflowTask(ctx)
	if err != nil || lease.Task.ScheduledEventID != f.scheduledEventID || lease.Task.WorkflowTaskRoute != protocol.WorkflowTaskRouteSticky {
		t.Fatalf("sticky poll = %+v err=%v, want the sticky delivery", lease.Task, err)
	}
	// 推到期限之后、WFT start-to-close 超时（10s）之前：超时之后会话失效，另由下一个 WFT 的期限清除。
	f.advanceTo(f.deadline.Add(2 * time.Second))
	if session := f.session(t); session.WorkerIdentity != "owner-worker" || session.Generation != 1 {
		t.Fatalf("session of a started workflow task changed: %+v", session)
	}
	if _, ok := takeQueued(queue); ok {
		t.Fatal("a started workflow task was redispatched")
	}
}

// 回落之后的两份投递（原 Worker 的定向投递与改投的普通投递）只有一份开始 WFT：先领取的那份按普通投递开始（会话已清除），
// 另一份领取时 WFT 已 started，被丢弃。两种先后各测一次：普通 Worker 先领，原 Worker 的迟到领取按已改投处理；原 Worker
// 先领，普通投递被丢弃。
func TestStickyFallbackThenLateClaimStartsOnce(t *testing.T) {
	t.Parallel()
	for _, first := range []string{"other-worker", "owner-worker"} {
		t.Run(first+" first", func(t *testing.T) {
			queue := memory.NewTaskQueue(16)
			f := newStickyFallbackFixture(t, queue)
			f.advanceTo(f.deadline)
			if session := f.session(t); session.WorkerIdentity != "" {
				t.Fatalf("sticky session not cleared at its deadline: %+v", session)
			}
			ctx, cancel := context.WithTimeout(stickyWorkerContext(first), 30*time.Second)
			lease, err := f.srv.PollWorkflowTask(ctx)
			cancel()
			if err != nil || lease.Task.ScheduledEventID != f.scheduledEventID || lease.Task.WorkflowTaskRoute != protocol.WorkflowTaskRouteNormal {
				t.Fatalf("%s poll = %+v err=%v, want the workflow task as a normal delivery", first, lease.Task, err)
			}
			// 剩下的一份由原 Worker 领取（它能领到定向给它的与普通的两种）：WFT 已 started，丢弃，长轮询到期。
			ctx, cancel = context.WithTimeout(stickyWorkerContext("owner-worker"), 200*time.Millisecond)
			late, err := f.srv.PollWorkflowTask(ctx)
			cancel()
			if err == nil {
				t.Fatalf("late claim started the workflow task again: %+v", late.Task)
			}
			if n := f.startedCount(t); n != 1 {
				t.Fatalf("workflow task started %d times, want 1", n)
			}
		})
	}
}

// 回落与 sticky Worker 的迟到领取并发：两者都取 Run 的 state 行锁，先拿到的一方生效。领取先：WFT started，回落不写；
// 回落先：会话清除、改投一份，原 Worker 领到的定向投递按普通投递开始。无论先后 WFT 只开始一次。
func TestStickyFallbackRacesLateClaim(t *testing.T) {
	t.Parallel()
	for i := range 20 {
		queue := memory.NewTaskQueue(16)
		f := newStickyFallbackFixture(t, queue)
		// 停掉加速 timer，把时钟推过期限，由两个 goroutine 同时触发回落与领取。
		f.srv.timers.StopAll()
		f.clk.Advance(f.deadline.Sub(f.clk.Now()))
		var wg sync.WaitGroup
		wg.Go(func() { f.srv.handleStickyFallbackDue(context.Background(), f.runID) })
		var lease protocol.TaskLease
		var pollErr error
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(stickyWorkerContext("owner-worker"), 30*time.Second)
			defer cancel()
			lease, pollErr = f.srv.PollWorkflowTask(ctx)
		})
		wg.Wait()
		if pollErr != nil || lease.Task.ScheduledEventID != f.scheduledEventID {
			t.Fatalf("round %d: owner poll = %+v err=%v", i, lease.Task, pollErr)
		}
		ctx, cancel := context.WithTimeout(stickyWorkerContext("other-worker"), 100*time.Millisecond)
		if late, err := f.srv.PollWorkflowTask(ctx); err == nil {
			t.Fatalf("round %d: the other delivery started the workflow task again: %+v", i, late.Task)
		}
		cancel()
		if n := f.startedCount(t); n != 1 {
			t.Fatalf("round %d: workflow task started %d times, want 1", i, n)
		}
		f.srv.Stop()
	}
}

// pollDeadlineRecordingQueue 记录每次 DequeueForWorker 收到的期限，并立即以长轮询到期结束。
type pollDeadlineRecordingQueue struct {
	countingStickyQueue
	mu        sync.Mutex
	deadlines []time.Time
}

func (q *pollDeadlineRecordingQueue) DequeueForWorker(ctx context.Context, _ string) (protocol.TaskLease, error) {
	deadline, _ := ctx.Deadline()
	q.mu.Lock()
	q.deadlines = append(q.deadlines, deadline)
	q.mu.Unlock()
	return protocol.TaskLease{}, protocol.ErrTaskPollTimeout
}

// Workflow Task 长轮询按调用方的期限进行，不截成每秒一轮：sticky 期限的回落由到期事项触发，与队列是否自己处理
// sticky 期限无关。
func TestWorkflowTaskPollUsesCallerDeadline(t *testing.T) {
	t.Parallel()
	for _, handles := range []bool{true, false} {
		queue := &pollDeadlineRecordingQueue{countingStickyQueue: countingStickyQueue{handlesDeadline: handles}}
		server := assembleServer(memory.NewExecutionManager(), queue, newTestTaskQueue())
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		callerDeadline, _ := ctx.Deadline()
		_, err := server.dequeueWorkflowTask(ctx, "worker-a")
		cancel()
		server.Stop()
		if err != protocol.ErrTaskPollTimeout {
			t.Fatalf("handles=%v: err = %v, want the queue's poll timeout", handles, err)
		}
		if len(queue.deadlines) != 1 || !queue.deadlines[0].Equal(callerDeadline) {
			t.Fatalf("handles=%v: poll deadlines = %v, want the caller's %v", handles, queue.deadlines, callerDeadline)
		}
	}
}

// fallbackTxCountingManager 统计回落 handler 的读取与事务：回落的加锁事务经 RunInTx 开，不加锁的预判走 GetStickySession。
type fallbackTxCountingManager struct {
	*memory.ExecutionManager
	txs         atomic.Int64
	stickyReads atomic.Int64
}

func (m *fallbackTxCountingManager) RunInTx(fn func(tx execution.ExecutionTx) error) error {
	m.txs.Add(1)
	return m.ExecutionManager.RunInTx(fn)
}

func (m *fallbackTxCountingManager) GetStickySession(runID string) (sticky.Session, *execution.WorkflowExecutionState, error) {
	m.stickyReads.Add(1)
	return m.ExecutionManager.GetStickySession(runID)
}

// sticky WFT 被及时领取后，Run 活过 sticky 期限：回落 timer 随领取停掉，期限过后回落 handler 一次都不跑；直接调用
// handler（例如另一个副本的 timer）时只花一条不加锁的读，不开加锁事务。
func TestStickyFallbackClaimedWorkflowTaskOpensNoLockedTx(t *testing.T) {
	t.Parallel()
	queue := memory.NewTaskQueue(16)
	f := newStickyFallbackFixture(t, queue)
	counting := &fallbackTxCountingManager{ExecutionManager: f.mgr}
	f.srv.mgr = counting
	ctx, cancel := context.WithTimeout(stickyWorkerContext("owner-worker"), 30*time.Second)
	defer cancel()
	if _, err := f.srv.PollWorkflowTask(ctx); err != nil {
		t.Fatal(err)
	}
	txsAfterClaim, readsAfterClaim := counting.txs.Load(), counting.stickyReads.Load()

	f.advanceTo(f.deadline.Add(2 * time.Second))
	if n := counting.stickyReads.Load() - readsAfterClaim; n != 0 {
		t.Fatalf("sticky fallback handler ran %d times after the workflow task was claimed, want its timer stopped", n)
	}
	f.srv.handleStickyFallbackDue(context.Background(), f.runID)
	if n := counting.txs.Load() - txsAfterClaim; n != 0 {
		t.Fatalf("fallback handler opened %d transactions for a claimed workflow task, want 0", n)
	}
}

// 会话已失效（执行代数变了，例如 ActivityReset）的 WFT 到期：会话只清除，内存队列也按普通路由改投一份，改投的任务带着
// 投递意图的 TraceContext。
func TestStickyFallbackRedispatchesAfterInvalidatedSession(t *testing.T) {
	t.Parallel()
	queue := &countingStickyQueue{}
	f := newStickyFallbackFixture(t, queue)
	key := execution.RunTaskKey{RunID: f.runID, Kind: execution.RunTaskWorkflowTask, ScheduledEventID: f.scheduledEventID}
	intent, err := f.mgr.GetRunTask(key)
	if err != nil || intent == nil {
		t.Fatalf("workflow task intent = %v err=%v", intent, err)
	}
	intent.TraceContext = map[string]string{"traceparent": "00-trace-span-01"}
	if err := f.mgr.RunInTx(func(tx execution.ExecutionTx) error {
		session, err := tx.GetStickySessionForUpdate(f.runID)
		if err != nil {
			return err
		}
		session.ExecutionGeneration += 100
		if err := tx.UpdateStickySession(session); err != nil {
			return err
		}
		return tx.UpsertRunTask(intent)
	}); err != nil {
		t.Fatal(err)
	}
	normalBefore := queue.normalEnqueues.Load()
	f.srv.handleStickyFallbackDue(context.Background(), f.runID)
	if session := f.session(t); session.WorkerIdentity != "" {
		t.Fatalf("invalidated session not cleared: %+v", session)
	}
	if n := queue.normalEnqueues.Load() - normalBefore; n != 1 {
		t.Fatalf("normal enqueues after clearing an invalidated session = %d, want 1", n)
	}
	if task := queue.lastNormal.Load(); task == nil || task.TraceContext["traceparent"] != "00-trace-span-01" {
		t.Fatalf("redispatched task = %+v, want the intent's trace context", task)
	}
	if task, err := f.mgr.GetRunTask(key); err != nil || task == nil {
		t.Fatalf("workflow task intent = %v err=%v, want it kept", task, err)
	}
}
