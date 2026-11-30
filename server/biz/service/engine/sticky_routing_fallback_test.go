package engine

import (
	"context"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/program/programtest"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/clock/clocktest"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// nonDeadlineStickyQueue 不自己处理 sticky 期限，使 fallback 走到「清除 sticky + 投递意图推到当下」的分支
// （atomicDeadlineTestQueue 只清除 sticky）。
type nonDeadlineStickyQueue struct {
	normalEnqueues int
	stickyEnqueues int
}

func (q *nonDeadlineStickyQueue) Enqueue(context.Context, protocol.Task) error {
	q.normalEnqueues++
	return nil
}

func (*nonDeadlineStickyQueue) HandlesStickyRoutingDeadline() bool { return false }

func (*nonDeadlineStickyQueue) Dequeue(context.Context) (protocol.TaskLease, error) {
	return protocol.TaskLease{}, context.Canceled
}

func (*nonDeadlineStickyQueue) Ack(context.Context, protocol.TaskLease) error  { return nil }
func (*nonDeadlineStickyQueue) Nack(context.Context, protocol.TaskLease) error { return nil }

func (q *nonDeadlineStickyQueue) EnqueueSticky(context.Context, string, protocol.Task) error {
	q.stickyEnqueues++
	return nil
}

func (*nonDeadlineStickyQueue) DequeueForWorker(context.Context, string) (protocol.TaskLease, error) {
	return protocol.TaskLease{}, context.Canceled
}

// 已被 Worker 领取的 Workflow Task 在 sticky 过期后保持原状：重投会签发新的激活 ID，
// 新任务过不了激活 fence，原 Worker 的提交又被清除 sticky 后的代数 fence 拒绝。
// 领取它的 Worker 若已下线，由 Server 侧的 start-to-close 超时重新调度（见 server_workflow_task_timeout_test.go）。
func TestStickyFallbackLeavesStartedWorkflowTaskAlone(t *testing.T) {
	run := &execution.Run{ID: "run-started-sticky", WorkflowID: "workflow-started-sticky", WorkflowType: "workflow-started-sticky", Status: history.StatusRunning}
	expiredSticky := time.Now().Add(-time.Second)
	mgr := newStickyDeadlineTestManager(run, &execution.WorkflowExecutionState{
		RunID:                   run.ID,
		Status:                  history.StatusRunning,
		ExecutionGeneration:     1,
		StickyGeneration:        3,
		StickyWorkerIdentity:    "owner-worker",
		StickyWorkerBuildID:     "workflow-v1",
		StickyExpiresAt:         &expiredSticky,
		OpenWorkflowTaskEventID: 42,
		CurrentActivationID:     "activation-1",
		WorkflowTask:            execution.WorkflowTaskProjection{StartedScheduledEventID: 42},
	})
	queue := &nonDeadlineStickyQueue{}
	server := assembleServer(mgr, queue, newTestTaskQueue())

	if _, err := server.ScanDue(context.Background()); err != nil {
		t.Fatal(err)
	}
	if queue.normalEnqueues != 0 || queue.stickyEnqueues != 0 {
		t.Fatalf("queue enqueues: normal=%d sticky=%d, want 0/0", queue.normalEnqueues, queue.stickyEnqueues)
	}
	state, err := mgr.GetWorkflowExecutionState(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if state.StickyWorkerIdentity != "owner-worker" || state.StickyGeneration != 3 {
		t.Fatalf("sticky = %q gen %d, want owner-worker gen 3", state.StickyWorkerIdentity, state.StickyGeneration)
	}
}

// sticky 绑定之后调度的 WFT 投给 sticky Worker，从调度时刻起计 sticky schedule-to-start：期限之前不回落；假时钟
// 推进到期限后，兜底扫描清除 sticky，把未领取的 WFT 的投递意图推到当下，同一轮按普通队列重投。
func TestStickyFallbackRedispatchesAfterStickyExpires(t *testing.T) {
	const stickyTTL = execution.StickyScheduleToStartTimeout
	mgr := memory.NewExecutionManager()
	queue := &nonDeadlineStickyQueue{}
	clk := clocktest.NewFake(testClockStart)
	server := assembleServerWithClock(mgr, queue, newTestTaskQueue(), clk)
	t.Cleanup(server.Stop)
	if _, err := server.Definitions().RegisterWorkflowInNamespace(protocol.DefaultNamespace, &program.WorkflowConfig{Type: "sticky-expiry", Program: programtest.Noop()}); err != nil {
		t.Fatal(err)
	}
	runID, err := startedRunID(server.StartWorkflow(context.Background(), "", "sticky-expiry", "sticky-expiry", "", nil))
	if err != nil {
		t.Fatal(err)
	}
	state, err := mgr.GetWorkflowExecutionState(runID)
	if err != nil {
		t.Fatal(err)
	}
	if _, assigned, err := mgr.AssignStickyExecution(runID, state.ExecutionGeneration, state.StickyGeneration, "owner-worker", "workflow-v1"); err != nil || !assigned {
		t.Fatalf("assign sticky: assigned=%v err=%v", assigned, err)
	}
	// 首个 WFT 在绑定之前调度，走普通队列；完成它之后，下一个 WFT 在一段长于 sticky 期限的间隔后才调度，
	// 仍投给 sticky Worker（绑定不随时间失效）。
	if _, _, err := mgr.AppendWorkflowTaskClosed(runID, runID, runID, history.NewWorkflowTaskCompletedEvent(state.OpenWorkflowTaskEventID, "owner-worker")); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Minute)
	if err := server.scheduleWorkflowTask(context.Background(), runID, execution.ScheduleWorkflowTaskOptions{Resume: true}); err != nil {
		t.Fatal(err)
	}
	if queue.stickyEnqueues != 1 {
		t.Fatalf("sticky enqueues = %d, want the workflow task scheduled a minute after completion routed sticky", queue.stickyEnqueues)
	}
	enqueuedAtStart := queue.normalEnqueues
	if state, _ := mgr.GetWorkflowExecutionState(runID); state.StickyExpiresAt == nil || !state.StickyExpiresAt.Equal(clk.Now().Add(stickyTTL)) {
		t.Fatalf("sticky schedule-to-start deadline = %v, want %v", state.StickyExpiresAt, clk.Now().Add(stickyTTL))
	}

	clk.Advance(stickyTTL - time.Millisecond)
	if _, err := server.ScanDue(context.Background()); err != nil {
		t.Fatal(err)
	}
	if state, _ := mgr.GetWorkflowExecutionState(runID); state.StickyWorkerIdentity != "owner-worker" || queue.normalEnqueues != enqueuedAtStart {
		t.Fatalf("sticky fell back before it expired: identity=%q enqueues=%d", state.StickyWorkerIdentity, queue.normalEnqueues)
	}

	clk.Advance(time.Millisecond)
	if _, err := server.ScanDue(context.Background()); err != nil {
		t.Fatal(err)
	}
	if state, _ := mgr.GetWorkflowExecutionState(runID); state.StickyWorkerIdentity != "" {
		t.Fatalf("sticky not cleared after it expired: %q", state.StickyWorkerIdentity)
	}
	if queue.normalEnqueues != enqueuedAtStart+1 || queue.stickyEnqueues != 1 {
		t.Fatalf("enqueues after fallback: normal=%d sticky=%d, want %d/1", queue.normalEnqueues, queue.stickyEnqueues, enqueuedAtStart+1)
	}
}
