package engine

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/domain/sticky"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

func TestAtomicStickyRoutingDeadlineClearsAssignmentWithoutRedispatch(t *testing.T) {
	run := &execution.Run{ID: "run-deadline", WorkflowID: "workflow-deadline", WorkflowType: "workflow-deadline", Status: history.StatusRunning}
	mgr := newStickyDeadlineTestManager(run, stickyTestState(run.ID, time.Now().Add(-sticky.ScheduleToStartTimeout-time.Second)))
	queue := &atomicDeadlineTestQueue{}
	server := assembleServer(mgr, queue, newTestTaskQueue())

	if result, err := server.ScanDue(context.Background()); err != nil || result.StickyFallbacks != 1 {
		t.Fatalf("scan = %+v err=%v, want one sticky session cleared", result, err)
	}
	if session := mgr.stickySession(); session.WorkerIdentity != "" || session.Generation != 4 {
		t.Fatalf("sticky session = %+v", session)
	}
	if queue.normalEnqueues != 0 || queue.stickyEnqueues != 0 {
		t.Fatalf("queue enqueues: normal=%d sticky=%d", queue.normalEnqueues, queue.stickyEnqueues)
	}
}

type atomicDeadlineTestQueue struct {
	normalEnqueues int
	stickyEnqueues int
}

func (*atomicDeadlineTestQueue) HandlesStickyRoutingDeadline() bool { return true }

func (q *atomicDeadlineTestQueue) Enqueue(context.Context, protocol.Task) error {
	q.normalEnqueues++
	return nil
}

func (*atomicDeadlineTestQueue) Dequeue(context.Context) (protocol.TaskLease, error) {
	return protocol.TaskLease{}, context.Canceled
}

func (*atomicDeadlineTestQueue) Ack(context.Context, protocol.TaskLease) error  { return nil }
func (*atomicDeadlineTestQueue) Nack(context.Context, protocol.TaskLease) error { return nil }

func (q *atomicDeadlineTestQueue) EnqueueSticky(context.Context, string, protocol.Task) error {
	q.stickyEnqueues++
	return nil
}

func (*atomicDeadlineTestQueue) DequeueForWorker(context.Context, string) (protocol.TaskLease, error) {
	return protocol.TaskLease{}, context.Canceled
}

// stickyDeadlineTestManager 只有一个 Run 的 execution state 与 sticky 会话，回落候选的判据与 MySQL 的查询相同。
type stickyDeadlineTestManager struct {
	execution.ExecutionManager
	stateMu sync.Mutex
	state   *execution.WorkflowExecutionState
	session sticky.Session
	// scheduledAtColumn 非空时代替 state 的 OpenScheduledAt 作为 open_workflow_task_scheduled_at 列选候选：模拟滚动升级
	// 期间上一版本副本领取了 WFT、没有清这一列，投影 JSON 里也没有调度时间。
	scheduledAtColumn *time.Time
}

// stickyTestState 是有 open、未领取 WFT（调度事件 42，调度于 scheduledAt）的运行中 Run；它的 sticky 会话见
// newStickyDeadlineTestManager。
func stickyTestState(runID string, scheduledAt time.Time) *execution.WorkflowExecutionState {
	return &execution.WorkflowExecutionState{
		RunID:                   runID,
		Status:                  history.StatusRunning,
		ExecutionGeneration:     1,
		OpenWorkflowTaskEventID: 42,
		OpenWaits:               map[int64]execution.WaitingState{42: {Type: execution.WaitingWorkflowTask}},
		WorkflowTask:            execution.WorkflowTaskProjection{OpenScheduledAt: &scheduledAt},
	}
}

// newStickyDeadlineTestManager 的会话在调度事件 42 之前绑定给 owner-worker，代数 3。
func newStickyDeadlineTestManager(run *execution.Run, state *execution.WorkflowExecutionState) *stickyDeadlineTestManager {
	mgr := &stickyDeadlineTestManager{
		ExecutionManager: memory.NewExecutionManager(),
		state:            execution.CloneWorkflowExecutionState(state),
		session: sticky.Session{RunID: run.ID, WorkerIdentity: "owner-worker", WorkerBuildID: "workflow-v1",
			Generation: 3, ExecutionGeneration: state.ExecutionGeneration, BoundEventID: 40},
	}
	_ = mgr.RunInTx(func(tx execution.ExecutionTx) error { return tx.CreateRun(WithRootBranch(run)) })
	return mgr
}

func (m *stickyDeadlineTestManager) stickySession() sticky.Session {
	m.stateMu.Lock()
	defer m.stateMu.Unlock()
	return m.session
}

func (m *stickyDeadlineTestManager) GetWorkflowExecutionState(string) (*execution.WorkflowExecutionState, error) {
	m.stateMu.Lock()
	defer m.stateMu.Unlock()
	return execution.CloneWorkflowExecutionState(m.state), nil
}

func (m *stickyDeadlineTestManager) ListWorkflowExecutionStates([]string) (map[string]*execution.WorkflowExecutionState, error) {
	m.stateMu.Lock()
	defer m.stateMu.Unlock()
	return map[string]*execution.WorkflowExecutionState{m.state.RunID: execution.CloneWorkflowExecutionState(m.state)}, nil
}

func (m *stickyDeadlineTestManager) GetStickySession(string) (sticky.Session, *execution.WorkflowExecutionState, error) {
	m.stateMu.Lock()
	defer m.stateMu.Unlock()
	return m.session, execution.CloneWorkflowExecutionState(m.state), nil
}

// ListStickyFallbackCandidates 与 MySQL 的 WHERE 语义一致：会话有 Worker、Run 运行中、open WFT 未领取且调度不晚于 scheduledBefore。
func (m *stickyDeadlineTestManager) ListStickyFallbackCandidates(scheduledBefore time.Time, _ int) ([]execution.StickyFallbackCandidate, error) {
	m.stateMu.Lock()
	defer m.stateMu.Unlock()
	scheduledAt := m.state.WorkflowTask.OpenScheduledAt
	if m.scheduledAtColumn != nil {
		scheduledAt = m.scheduledAtColumn
	}
	if m.session.WorkerIdentity == "" || m.state.Status != history.StatusRunning || scheduledAt == nil || scheduledAt.After(scheduledBefore) {
		return nil, nil
	}
	return []execution.StickyFallbackCandidate{{Session: m.session, State: execution.CloneWorkflowExecutionState(m.state)}}, nil
}

func (m *stickyDeadlineTestManager) ClearStickySession(seen sticky.Session) (int64, bool, error) {
	m.stateMu.Lock()
	defer m.stateMu.Unlock()
	if m.session.Generation != seen.Generation || m.session.BoundEventID != seen.BoundEventID {
		return m.session.Generation, false, nil
	}
	m.session = m.session.Cleared()
	return m.session.Generation, true, nil
}

// pollDeadlineRecordingQueue 记录每次 DequeueForWorker 收到的期限，并立即以长轮询到期结束。
type pollDeadlineRecordingQueue struct {
	atomicDeadlineTestQueue
	handlesDeadline bool
	mu              sync.Mutex
	deadlines       []time.Time
}

func (q *pollDeadlineRecordingQueue) HandlesStickyRoutingDeadline() bool { return q.handlesDeadline }

func (q *pollDeadlineRecordingQueue) DequeueForWorker(ctx context.Context, _ string) (protocol.TaskLease, error) {
	deadline, _ := ctx.Deadline()
	q.mu.Lock()
	q.deadlines = append(q.deadlines, deadline)
	q.mu.Unlock()
	return protocol.TaskLease{}, protocol.ErrTaskPollTimeout
}

// Workflow Task 长轮询按调用方的期限进行，不截成每秒一轮：sticky 期限的回落由兜底扫描负责，与队列是否自己处理
// sticky 期限无关。
func TestWorkflowTaskPollUsesCallerDeadline(t *testing.T) {
	for _, handles := range []bool{true, false} {
		queue := &pollDeadlineRecordingQueue{handlesDeadline: handles}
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
