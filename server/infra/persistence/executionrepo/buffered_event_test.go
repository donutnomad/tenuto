package executionrepo

import (
	"fmt"
	"sync"
	"testing"

	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// startBufferedRun 建一个 WFT 已 started 的 Run：WorkflowStarted(1)、WorkflowTaskScheduled(2)、WorkflowTaskStarted(3)。
func startBufferedRun(t *testing.T, repo *Repository, runID string) {
	t.Helper()
	createTestRun(t, repo, runID)
	for _, event := range []history.Event{
		history.NewWorkflowStartedEvent(nil, runID, "", "test-wf", "flow", 0),
		history.NewWorkflowTaskScheduledEvent(0),
		history.NewWorkflowTaskStartedEvent(2, "worker-1", "", 0),
	} {
		if _, _, err := execution.AppendEvent(repo, runID, runID, runID, event); err != nil {
			t.Fatal(err)
		}
	}
}

func countBufferedRows(t *testing.T, repo *Repository, runID string) int64 {
	t.Helper()
	var n int64
	if err := repo.db.Raw("SELECT COUNT(*) FROM tenuto_buffered_events WHERE run_id = ?", runID).Scan(&n).Error; err != nil {
		t.Fatal(err)
	}
	return n
}

// 快照陷阱回归：事务先做一次普通读建立一致性读快照，另一个事务随后提交一条缓冲行，本事务再取 state 行锁并 flush。
// flush 用加锁读读到这条行并写入 History；普通读会漏掉它，随后按 run_id 的 DELETE 却会把它删掉。
func TestFlushSeesBufferedRowsCommittedAfterTheSnapshot(t *testing.T) {
	repo := newTestStore(t)
	defer execution.SetBufferAdmissionForTest(true)()
	const runID = "run-snapshot-trap"
	startBufferedRun(t, repo, runID)

	if err := repo.inTx(func(tx *gormExecutionTx) error {
		var n int64
		if err := tx.db.Raw("SELECT COUNT(*) FROM tenuto_buffered_events WHERE run_id = ?", runID).Scan(&n).Error; err != nil {
			return err
		}
		if n != 0 {
			t.Fatalf("buffered rows before the other transaction = %d", n)
		}
		// 另一个事务（另一条连接）在本事务的快照之后提交缓冲行。
		if id, err := repo.Append(runID, runID, runID, history.NewWorkflowSignaledEvent("late", nil)); err != nil || id != execution.BufferedEventID {
			t.Fatalf("signal from the other transaction = (%d, %v), want BufferedEventID", id, err)
		}
		_, _, err := tx.AppendWorkflowTaskClosed(runID, runID, runID, history.NewWorkflowTaskTimedOutEvent(2, "timeout"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	events, err := repo.GetEvents(runID)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 5 || events[3].WorkflowTaskTimedOut == nil || events[4].WorkflowSignaled == nil {
		t.Fatalf("history = %+v, want the late signal flushed after WorkflowTaskTimedOut", events)
	}
	if n := countBufferedRows(t, repo, runID); n != 0 {
		t.Fatalf("buffered rows after the flush = %d, want 0", n)
	}
}

// 多个 goroutine 持续发 Signal 的同时反复完成 WFT：每条 Signal 恰好写入 History 一次，缓冲区最后为空，每个 WFT 的
// WorkflowTaskStarted 与它的关闭事件相邻。
func TestConcurrentSignalsWhileCompletingWorkflowTasks(t *testing.T) {
	repo := newTestStore(t)
	defer execution.SetBufferAdmissionForTest(true)()
	const runID = "run-buffer-concurrency"
	startBufferedRun(t, repo, runID)

	const senders, perSender = 4, 25
	var wg sync.WaitGroup
	done := make(chan struct{})
	errs := make(chan error, senders)
	for s := range senders {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perSender {
				event := history.NewWorkflowSignaledEvent("tick", nil)
				event.WorkflowSignaled.RequestID = fmt.Sprintf("s%d-%d", s, i)
				if _, _, err := repo.AppendIdempotent(runID, runID, runID, event); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	go func() { wg.Wait(); close(done) }()

	// 主循环：完成 started 的 WFT、调度并开始下一个，直到发送结束后再收尾一次。
	scheduled := int64(2)
	finish := func(last bool) {
		t.Helper()
		var next int64
		if err := repo.RunInTx(func(tx execution.ExecutionTx) error {
			next = 0
			result, err := tx.AppendWorkflowTaskCompleted(runID, runID, runID, history.NewWorkflowTaskCompletedEvent(scheduled, "worker-1"), nil)
			if err != nil || !result.ClosedInserted || last {
				return err
			}
			id, _, err := tx.AppendWorkflowTaskScheduled(runID, runID, runID, history.NewWorkflowTaskScheduledEvent(0))
			if err != nil {
				return err
			}
			next = id
			_, err = tx.Append(runID, runID, runID, history.NewWorkflowTaskStartedEvent(id, "worker-1", "", 0))
			return err
		}); err != nil {
			t.Fatal(err)
		}
		scheduled = next
	}
	for running := true; running; {
		select {
		case <-done:
			running = false
		case err := <-errs:
			t.Fatal(err)
		default:
			finish(false)
		}
	}
	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}
	finish(true)

	events, err := repo.GetEvents(runID)
	if err != nil {
		t.Fatal(err)
	}
	signals := map[string]int{}
	for i, event := range events {
		if event.ID != int64(i+1) {
			t.Fatalf("history has event %d at position %d", event.ID, i+1)
		}
		if event.WorkflowSignaled != nil {
			signals[event.WorkflowSignaled.RequestID]++
		}
		if event.WorkflowTaskStarted != nil {
			if i+1 >= len(events) || !history.IsWorkflowTaskCloseEventType(events[i+1].EventType()) {
				t.Fatalf("WorkflowTaskStarted %d is not followed by its close event: %+v", event.ID, events[i+1:])
			}
		}
	}
	if len(signals) != senders*perSender {
		t.Fatalf("history has %d distinct signals, want %d", len(signals), senders*perSender)
	}
	for requestID, n := range signals {
		if n != 1 {
			t.Fatalf("signal %s written %d times", requestID, n)
		}
	}
	if n := countBufferedRows(t, repo, runID); n != 0 {
		t.Fatalf("buffered rows after the last close = %d, want 0", n)
	}
}
