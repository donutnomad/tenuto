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
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/clock/clocktest"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/domain/sticky"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// ============================================
// 投递丢失：投递意图记过投递，队列里却没有可领取的投递
// ============================================
// 测试策略（2026-11-12 tenuto-cluster failover 里 WFT 28 永久停住）:
// - Error Case: sticky 会话在投递交到目标 Worker 之后、领取之前被清除（TaskQ 负责 sticky 期限时引擎只清 sticky），
//   这份投递仍是 open WFT 唯一的投递，按普通投递开始执行，不被丢弃。
// - Error Case: 队列丢失了 open WFT 的投递，扫描器在补投等待后补投。
// - Error Case: 早于投递意图的版本留下的 Scheduled Activity 没有意图：全量补偿补写，扫描器投递并在丢失后补投。
// - Error Case: 准备 lease 之后、领取事务之前 sticky 会话被清除：这份投递放回队列按当前代数重新准备，
//   不等可见性超时。
// - Edge Case: 已 started 的 WFT 不补投（由 start-to-close 超时接管）；等待时长按投递次数翻倍。
// ============================================

func newLostDeliveryServer(t *testing.T) (*Server, *memory.ExecutionManager, *memory.TaskQueue, *memory.TaskQueue) {
	t.Helper()
	mgr := memory.NewExecutionManager()
	workflowTasks := memory.NewTaskQueue(16)
	activityTasks := memory.NewTaskQueue(16)
	srv := assembleServer(mgr, workflowTasks, activityTasks)
	t.Cleanup(srv.Stop)
	return srv, mgr, workflowTasks, activityTasks
}

func startLostDeliveryRun(t *testing.T, srv *Server, id string) string {
	t.Helper()
	return startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: id, Program: programtest.Noop()})
}

// takeQueued 取出队列里现有的一份任务；队列为空时 ok 为 false。
func takeQueued(queue *memory.TaskQueue) (protocol.TaskLease, bool) {
	// 已取消的 ctx 不领任务；短超时让空队列很快返回。
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	lease, err := queue.Dequeue(ctx)
	return lease, err == nil
}

func stickyWorkerContext(identity string) context.Context {
	return protocol.WithWorkerInfo(context.Background(), protocol.WorkerInfo{
		Identity: identity, BuildID: "build-1", WorkflowCapabilities: program.CurrentWLangCapabilities(),
	})
}

// 故障注入里的丢失路径：WFT 投给 sticky Worker，TaskQ 在 sticky 期限前把它交给目标 Worker；Server 准备这份
// lease 之前，sticky 回落（队列负责回落时只清 sticky、不重投）清除了会话。修复前准备时按代数不匹配 Ack
// 丢弃，WFT 没有任何投递，Run 永久停住。
func TestStickyDeliveryOfOpenWorkflowTaskSurvivesStickyClear(t *testing.T) {
	t.Parallel()
	srv, mgr, workflowTasks, _ := newLostDeliveryServer(t)
	runID := startLostDeliveryRun(t, srv, "wf-sticky-cleared-in-flight")
	if _, ok := takeQueued(workflowTasks); !ok {
		t.Fatal("start did not dispatch the first workflow task")
	}
	state, err := mgr.GetWorkflowExecutionState(runID)
	if err != nil {
		t.Fatal(err)
	}
	bound := bindStickyForTest(t, mgr, runID, "worker-a")
	stickyGeneration := bound.Generation
	if err := workflowTasks.EnqueueSticky(context.Background(), "worker-a", protocol.Task{
		Namespace: protocol.DefaultNamespace, Type: protocol.TaskTypeWorkflow, RunID: runID,
		ScheduledEventID: state.OpenWorkflowTaskEventID, ExecutionGeneration: state.ExecutionGeneration, StickyGeneration: stickyGeneration,
	}); err != nil {
		t.Fatal(err)
	}
	clearStickyForTest(t, mgr, runID)

	ctx, cancel := context.WithTimeout(stickyWorkerContext("worker-a"), 2*time.Second)
	defer cancel()
	lease, err := srv.PollWorkflowTask(ctx)
	if err != nil {
		t.Fatalf("the only delivery of the open workflow task was dropped: %v", err)
	}
	if lease.Task.ScheduledEventID != state.OpenWorkflowTaskEventID || lease.Task.WorkflowTaskRoute != protocol.WorkflowTaskRouteNormal {
		t.Fatalf("lease = %+v, want the open workflow task as a normal delivery", lease.Task)
	}
	events, err := mgr.GetEvents(runID)
	if err != nil {
		t.Fatal(err)
	}
	if countEngineEvents(events, historypkg.EventWorkflowTaskStarted) != 1 {
		t.Fatalf("expected the delivery to start the workflow task, history %+v", events)
	}
}

// newFakeClockLostDeliveryServer 用假时钟与内存队列装配 Server，测试经 clk.Advance 推进补投等待。
func newFakeClockLostDeliveryServer(t *testing.T) (*Server, *memory.ExecutionManager, *memory.TaskQueue, *memory.TaskQueue, *clocktest.Fake) {
	t.Helper()
	mgr := memory.NewExecutionManager()
	workflowTasks := memory.NewTaskQueue(16)
	activityTasks := memory.NewTaskQueue(16)
	clk := clocktest.NewFake(testClockStart)
	srv := assembleServerWithClock(mgr, workflowTasks, activityTasks, clk)
	t.Cleanup(srv.Stop)
	return srv, mgr, workflowTasks, activityTasks, clk
}

func scanDue(t *testing.T, srv *Server) DueScanResult {
	t.Helper()
	result, err := srv.ScanDue(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return result
}

// 队列丢失 open WFT 的投递（任何原因）：投递意图留到领取事务删除，扫描器在补投等待之后再投一份。
func TestScanDueRedeliversLostWorkflowTask(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, mgr, workflowTasks, _, clk := newFakeClockLostDeliveryServer(t)
	runID := startLostDeliveryRun(t, srv, "wf-lost-delivery")
	if _, ok := takeQueued(workflowTasks); !ok {
		t.Fatal("start did not dispatch the first workflow task")
	}
	wftID := openWorkflowTaskForTest(t, mgr, runID)

	// 等待时长未到：投递可能只是还在队列里等 Worker，不补投。
	clk.Advance(execution.RunTaskRedeliveryBase - time.Millisecond)
	if result := scanDue(t, srv); result.Delivered != 0 {
		t.Fatalf("scan before the wait = %+v", result)
	}
	if _, ok := takeQueued(workflowTasks); ok {
		t.Fatal("redelivered before the wait elapsed")
	}

	clk.Advance(time.Millisecond)
	if result := scanDue(t, srv); result.Delivered != 1 {
		t.Fatalf("scan after the wait = %+v, want one workflow task redelivered", result)
	}
	lease, ok := takeQueued(workflowTasks)
	if !ok || lease.Task.RunID != runID || lease.Task.ScheduledEventID != wftID {
		t.Fatalf("redelivered lease = %+v ok=%v", lease, ok)
	}
	intents := runTasksOfRun(t, mgr, runID)
	if len(intents) != 1 || intents[0].Deliveries != 2 || !intents[0].FireAt.Equal(clk.Now().Add(execution.RunTaskRedeliveryWait(2))) {
		t.Fatalf("intent after redelivery = %+v, want deliveries 2 and the doubled wait", intents)
	}

	// 补投的这份开始执行后，领取事务删除投递意图：不再补投，由 start-to-close 超时接管。
	if err := workflowTasks.Enqueue(ctx, lease.Task); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.PollWorkflowTask(capableWorkerContext(ctx)); err != nil {
		t.Fatal(err)
	}
	if intents := runTasksOfRun(t, mgr, runID); len(intents) != 0 {
		t.Fatalf("intents after the workflow task started = %+v", intents)
	}
	// 推进不到 WFT 的 start-to-close 超时（到期会调度新的 WFT）。
	clk.Advance(execution.RunTaskRedeliveryBase / 10)
	if result := scanDue(t, srv); result.Delivered != 0 {
		t.Fatalf("scan after start = %+v", result)
	}
	if _, ok := takeQueued(workflowTasks); ok {
		t.Fatal("a started workflow task was redelivered")
	}
}

// 早于投递意图的版本调度的 Activity（Scheduled、没有投递意图）：全量补偿补写意图，扫描器在补投等待之后投递；
// 投递在队列里丢失时同样按翻倍的等待再投。
func TestFullReconcileEnsuresIntentAndScanDeliversActivity(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, mgr, _, activityTasks, clk := newFakeClockLostDeliveryServer(t)
	runID := startLostDeliveryRun(t, srv, "wf-lost-activity")
	seedScheduledActivityState(t, mgr, runID, 50, "#a1", nil)

	result, err := srv.DispatchPendingTasks(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if result.ActivityTasks != 1 {
		t.Fatalf("full reconcile = %+v, want one activity intent ensured", result)
	}
	if again, err := srv.DispatchPendingTasks(ctx); err != nil || again.ActivityTasks != 0 {
		t.Fatalf("second full reconcile = %+v err=%v, want the existing intent kept", again, err)
	}
	// 首个 WFT 的投递（快路径投过一次、没有被领取）同时到了补投时刻：这一轮投出两份。
	clk.Advance(execution.RunTaskRedeliveryBase)
	if scanned := scanDue(t, srv); scanned.Delivered != 2 {
		t.Fatalf("scan = %+v, want the activity and the unclaimed workflow task delivered", scanned)
	}
	lease, ok := takeQueued(activityTasks)
	if !ok || lease.Task.RunID != runID || lease.Task.ScheduledEventID != 50 || lease.Task.Attempt != 1 {
		t.Fatalf("delivered activity lease = %+v ok=%v", lease, ok)
	}
	clk.Advance(execution.RunTaskRedeliveryWait(1))
	if scanned := scanDue(t, srv); scanned.Delivered != 1 {
		t.Fatalf("scan after the redelivery wait = %+v, want the lost activity redelivered", scanned)
	}
	if _, ok := takeQueued(activityTasks); !ok {
		t.Fatal("activity was not redelivered")
	}
}

// runTasksOfRun 返回 runID 的全部投递意图。
func runTasksOfRun(t *testing.T, mgr execution.ExecutionManager, runID string) []*execution.RunTask {
	t.Helper()
	all, err := mgr.ListDueRunTasks(time.Date(9000, 1, 1, 0, 0, 0, 0, time.UTC), 1000)
	if err != nil {
		t.Fatal(err)
	}
	var tasks []*execution.RunTask
	for _, task := range all {
		if task.RunID == runID {
			tasks = append(tasks, task)
		}
	}
	return tasks
}

// bindStickyForTest 在一个事务里把 Run 的 sticky 会话绑定给 worker（与增量完成的事务相同），返回会话。绑定事件取
// open WFT 的前一个事件，open WFT 因此按 sticky 路由。
func bindStickyForTest(t *testing.T, mgr execution.ExecutionManager, runID, worker string) sticky.Session {
	t.Helper()
	state, err := mgr.GetWorkflowExecutionState(runID)
	if err != nil {
		t.Fatal(err)
	}
	var session sticky.Session
	if err := mgr.RunInTx(func(tx execution.ExecutionTx) error {
		var err error
		session, err = execution.CommitWorkflowTaskStickySession(tx, runID, state.OpenWorkflowTaskEventID-1, worker, "build-1")
		return err
	}); err != nil {
		t.Fatalf("bind sticky: %v", err)
	}
	return session
}

// clearStickyForTest 在一个事务里清除 Run 的 sticky 会话（与全量完成、sticky 回落的清除相同）。
func clearStickyForTest(t *testing.T, mgr execution.ExecutionManager, runID string) {
	t.Helper()
	if err := mgr.RunInTx(func(tx execution.ExecutionTx) error {
		session, err := tx.GetStickySessionForUpdate(runID)
		if err != nil {
			return err
		}
		return tx.UpdateStickySession(session.Cleared())
	}); err != nil {
		t.Fatalf("clear sticky: %v", err)
	}
}

// afterPrepareReadManager 在 armed 之后第一次读 sticky 会话（准备 lease 时）之后执行 afterRead 一次：lease 按读到的
// 会话与代数准备，领取事务看到 afterRead 之后的状态。
type afterPrepareReadManager struct {
	*memory.ExecutionManager
	armed     atomic.Bool
	once      sync.Once
	afterRead func(runID string, session sticky.Session, state *execution.WorkflowExecutionState)
}

func (m *afterPrepareReadManager) GetStickySession(runID string) (sticky.Session, *execution.WorkflowExecutionState, error) {
	session, state, err := m.ExecutionManager.GetStickySession(runID)
	if err == nil && m.armed.Load() {
		m.once.Do(func() { m.afterRead(runID, session, state) })
	}
	return session, state, err
}

// sticky 会话在准备 lease 之后、领取事务之前被清除：sticky 不参与 fence，这份投递照常开始，不需要放回队列重新准备。
func TestStickyClearedBetweenPrepareAndStartStillStarts(t *testing.T) {
	t.Parallel()
	mgr := &afterPrepareReadManager{ExecutionManager: memory.NewExecutionManager()}
	mgr.afterRead = func(runID string, _ sticky.Session, _ *execution.WorkflowExecutionState) {
		clearStickyForTest(t, mgr.ExecutionManager, runID)
	}
	workflowTasks := memory.NewTaskQueue(16)
	srv := assembleServer(mgr, workflowTasks, memory.NewTaskQueue(16))
	t.Cleanup(srv.Stop)
	runID := startLostDeliveryRun(t, srv, "wf-sticky-cleared-before-start")
	if _, ok := takeQueued(workflowTasks); !ok {
		t.Fatal("start did not dispatch the first workflow task")
	}
	state, err := mgr.GetWorkflowExecutionState(runID)
	if err != nil {
		t.Fatal(err)
	}
	bound := bindStickyForTest(t, mgr, runID, "worker-a")
	stickyGeneration := bound.Generation
	if err := workflowTasks.EnqueueSticky(context.Background(), "worker-a", protocol.Task{
		Namespace: protocol.DefaultNamespace, Type: protocol.TaskTypeWorkflow, RunID: runID,
		ScheduledEventID: state.OpenWorkflowTaskEventID, ExecutionGeneration: state.ExecutionGeneration, StickyGeneration: stickyGeneration,
	}); err != nil {
		t.Fatal(err)
	}
	mgr.armed.Store(true)

	ctx, cancel := context.WithTimeout(stickyWorkerContext("worker-a"), 2*time.Second)
	defer cancel()
	lease, err := srv.PollWorkflowTask(ctx)
	if err != nil {
		t.Fatalf("poll: %v", err)
	}
	if lease.Task.ScheduledEventID != state.OpenWorkflowTaskEventID || lease.Task.StickyGeneration != stickyGeneration {
		t.Fatalf("lease = %+v, want the open workflow task prepared at sticky generation %d", lease.Task, stickyGeneration)
	}
	events, err := mgr.GetEvents(runID)
	if err != nil {
		t.Fatal(err)
	}
	if countEngineEvents(events, historypkg.EventWorkflowTaskStarted) != 1 {
		t.Fatalf("expected one WorkflowTaskStarted, history %+v", events)
	}
	if session, _, err := mgr.GetStickySession(runID); err != nil || session.WorkerIdentity != "" {
		t.Fatalf("session = %+v err=%v, want the clear kept", session, err)
	}
}

// bumpExecutionGeneration 让 Run 的执行代数加一（追加一个 ActivityReset 事件），模拟准备 lease 之后的 Activity reset。
func bumpExecutionGeneration(mgr *memory.ExecutionManager, runID string) {
	run, err := mgr.Get(runID)
	if err != nil {
		return
	}
	branch, err := execution.DeserializeBranchToken(run.BranchToken)
	if err != nil {
		return
	}
	_, _ = mgr.Append(runID, branch.TreeID, branch.BranchID, historypkg.NewActivityResetEvent(historypkg.ActivityResetEvent{ScheduledEventID: 1, Attempt: 1}))
}

// cancelOnDequeueQueue 在交出 lease 的同时让 poll 的 ctx 到期，Ack/Nack 与 TaskQ frontend 一样拒绝已结束的 ctx。
type cancelOnDequeueQueue struct {
	*memory.TaskQueue
	cancel context.CancelFunc
}

func (q *cancelOnDequeueQueue) DequeueForWorker(ctx context.Context, workerIdentity string) (protocol.TaskLease, error) {
	lease, err := q.TaskQueue.DequeueForWorker(ctx, workerIdentity)
	if err == nil {
		q.cancel()
	}
	return lease, err
}

func (q *cancelOnDequeueQueue) Ack(ctx context.Context, lease protocol.TaskLease) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return q.TaskQueue.Ack(ctx, lease)
}

func (q *cancelOnDequeueQueue) Nack(ctx context.Context, lease protocol.TaskLease) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return q.TaskQueue.Nack(ctx, lease)
}

// poll 的期限在 lease 交出时到期：需要放回队列的投递仍立即放回。修复前 Nack 带着已结束的 ctx 失败，这份投递
// 既不确认也不放回，要等可见性超时（TaskQ 默认 60s），无故障压测里由 reconciler 的兜底约 56 秒后补投。
func TestPollDeadlineAfterDequeueStillRequeuesDelivery(t *testing.T) {
	t.Parallel()
	// 准备 lease 之后执行代数变了：领取事务的激活 fence 拒绝这份投递，它要立即放回队列。
	mgr := &afterPrepareReadManager{}
	mgr.ExecutionManager = memory.NewExecutionManager()
	mgr.afterRead = func(runID string, _ sticky.Session, _ *execution.WorkflowExecutionState) {
		bumpExecutionGeneration(mgr.ExecutionManager, runID)
	}
	ctx, cancel := context.WithCancel(stickyWorkerContext("worker-a"))
	defer cancel()
	workflowTasks := &cancelOnDequeueQueue{TaskQueue: memory.NewTaskQueue(16), cancel: cancel}
	srv := assembleServer(mgr, workflowTasks, memory.NewTaskQueue(16))
	t.Cleanup(srv.Stop)
	runID := startLostDeliveryRun(t, srv, "wf-poll-deadline-after-dequeue")
	if _, ok := takeQueued(workflowTasks.TaskQueue); !ok {
		t.Fatal("start did not dispatch the first workflow task")
	}
	state, err := mgr.GetWorkflowExecutionState(runID)
	if err != nil {
		t.Fatal(err)
	}
	bound := bindStickyForTest(t, mgr, runID, "worker-a")
	stickyGeneration := bound.Generation
	if err := workflowTasks.EnqueueSticky(context.Background(), "worker-a", protocol.Task{
		Namespace: protocol.DefaultNamespace, Type: protocol.TaskTypeWorkflow, RunID: runID,
		ScheduledEventID: state.OpenWorkflowTaskEventID, ExecutionGeneration: state.ExecutionGeneration, StickyGeneration: stickyGeneration,
	}); err != nil {
		t.Fatal(err)
	}
	mgr.armed.Store(true)

	if _, err := srv.PollWorkflowTask(ctx); err == nil {
		t.Fatal("poll returned a lease after its context ended")
	}
	takeCtx, takeCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer takeCancel()
	lease, err := workflowTasks.TaskQueue.DequeueForWorker(takeCtx, "worker-a")
	if err != nil || lease.Task.RunID != runID || lease.Task.ScheduledEventID != state.OpenWorkflowTaskEventID {
		t.Fatalf("requeued delivery = %+v (err %v), want the open workflow task back in the queue", lease.Task, err)
	}
}
