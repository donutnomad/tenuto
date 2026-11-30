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
	"github.com/donutnomad/tenuto/server/biz/domain/sticky"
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

// 已被 Worker 领取的 Workflow Task 在 sticky 过期后保持原状：会话不清除、不重投。正常情况下调度时间在领取时清空，它不是
// 回落候选；这里模拟滚动升级期间上一版本副本领取的 WFT：open_workflow_task_scheduled_at 列没清、投影 JSON 里没有调度
// 时间，它仍被选为候选，扫描也要跳过它——清除会话会让 sticky_generation 加一，上一版本副本按旧 fence 拒绝这个 WFT 的
// 合法完成。领取它的 Worker 若已下线，由 Server 侧的 start-to-close 超时重新调度（见 server_workflow_task_timeout_test.go）。
func TestStickyFallbackLeavesStartedWorkflowTaskAlone(t *testing.T) {
	run := &execution.Run{ID: "run-started-sticky", WorkflowID: "workflow-started-sticky", WorkflowType: "workflow-started-sticky", Status: history.StatusRunning}
	state := stickyTestState(run.ID, time.Now().Add(-time.Hour))
	state.CurrentActivationID = "activation-1"
	state.WorkflowTask = execution.WorkflowTaskProjection{StartedScheduledEventID: 42}
	mgr := newStickyDeadlineTestManager(run, state)
	column := time.Now().Add(-time.Hour)
	mgr.scheduledAtColumn = &column
	queue := &nonDeadlineStickyQueue{}
	server := assembleServer(mgr, queue, newTestTaskQueue())

	if candidates, err := mgr.ListStickyFallbackCandidates(time.Now(), 0); err != nil || len(candidates) != 1 {
		t.Fatalf("the started workflow task is not a fallback candidate: %+v err=%v", candidates, err)
	}
	if result, err := server.ScanDue(context.Background()); err != nil || result.StickyFallbacks != 0 {
		t.Fatalf("scan = %+v err=%v, want no sticky session cleared", result, err)
	}
	if queue.normalEnqueues != 0 || queue.stickyEnqueues != 0 {
		t.Fatalf("queue enqueues: normal=%d sticky=%d, want 0/0", queue.normalEnqueues, queue.stickyEnqueues)
	}
	if session := mgr.stickySession(); session.WorkerIdentity != "owner-worker" || session.Generation != 3 {
		t.Fatalf("sticky = %+v, want owner-worker gen 3", session)
	}
}

// sticky 绑定之后调度的 WFT 投给 sticky Worker，sticky schedule-to-start 从它的调度时刻推导：期限之前不回落；假时钟
// 推进到期限后，兜底扫描清除 sticky，把未领取的 WFT 的投递意图推到当下，同一轮按普通队列重投。
func TestStickyFallbackRedispatchesAfterStickyExpires(t *testing.T) {
	const stickyTTL = sticky.ScheduleToStartTimeout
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
	// 首个 WFT 由 owner-worker 增量完成，会话随完成事务绑定给它；下一个 WFT 在一段长于 sticky 期限的间隔后才调度，
	// 仍投给 sticky Worker（绑定不随时间失效）。
	if err := mgr.RunInTx(func(tx execution.ExecutionTx) error {
		completedID, _, err := tx.AppendWorkflowTaskClosed(runID, runID, runID, history.NewWorkflowTaskCompletedEvent(state.OpenWorkflowTaskEventID, "owner-worker"))
		if err != nil {
			return err
		}
		_, err = execution.CommitWorkflowTaskStickySession(tx, runID, completedID, "owner-worker", "workflow-v1")
		return err
	}); err != nil {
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
	if session, state, _ := mgr.GetStickySession(runID); !deadlineIs(session, state, clk.Now().Add(stickyTTL)) {
		t.Fatalf("sticky schedule-to-start deadline of %+v, want %v", session, clk.Now().Add(stickyTTL))
	}

	clk.Advance(stickyTTL - time.Millisecond)
	if _, err := server.ScanDue(context.Background()); err != nil {
		t.Fatal(err)
	}
	if session, _, _ := mgr.GetStickySession(runID); session.WorkerIdentity != "owner-worker" || queue.normalEnqueues != enqueuedAtStart {
		t.Fatalf("sticky fell back before it expired: identity=%q enqueues=%d", session.WorkerIdentity, queue.normalEnqueues)
	}

	clk.Advance(time.Millisecond)
	if _, err := server.ScanDue(context.Background()); err != nil {
		t.Fatal(err)
	}
	if session, _, _ := mgr.GetStickySession(runID); session.WorkerIdentity != "" {
		t.Fatalf("sticky not cleared after it expired: %q", session.WorkerIdentity)
	}
	if queue.normalEnqueues != enqueuedAtStart+1 || queue.stickyEnqueues != 1 {
		t.Fatalf("enqueues after fallback: normal=%d sticky=%d, want %d/1", queue.normalEnqueues, queue.stickyEnqueues, enqueuedAtStart+1)
	}
}

// deadlineIs 报告会话对 open WFT 的 sticky schedule-to-start 期限是否是 want。
func deadlineIs(session sticky.Session, state *execution.WorkflowExecutionState, want time.Time) bool {
	deadline, ok := session.Deadline(state.WorkflowTaskView())
	return ok && deadline.Equal(want)
}
