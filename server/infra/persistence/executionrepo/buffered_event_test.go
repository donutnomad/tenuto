package executionrepo

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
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

// deadlockCounter 数 inTx 记下的死锁重放 WARN。
type deadlockCounter struct {
	slog.Handler
	n *atomic.Int64
}

func (h deadlockCounter) Handle(ctx context.Context, record slog.Record) error {
	if strings.Contains(record.Message, "deadlock victim") {
		h.n.Add(1)
	}
	return h.Handler.Handle(ctx, record)
}

// 两个 Run ID 相邻的 Run 同时收进缓冲区的 Signal（带 request_id，先查重再插入）：缓冲行只按主键等值访问，不锁相邻 Run 共享的
// 间隙，两边的插入不互相等待，没有死锁（按 run_id 的范围加锁读会让两个事务各自扑空后插入意向锁互挡）。
func TestAdjacentRunsBufferSignalsWithoutDeadlock(t *testing.T) {
	repo := newTestStore(t)
	defer execution.SetBufferAdmissionForTest(true)()
	var deadlocks atomic.Int64
	previous := slog.Default()
	// 包一层新的 handler：包 slog 的缺省 handler 会经 log 包绕回自己而卡死。
	slog.SetDefault(slog.New(deadlockCounter{Handler: slog.NewTextHandler(os.Stderr, nil), n: &deadlocks}))
	defer slog.SetDefault(previous)
	// 去重键在唯一索引 (run_id, dedupe_key) 上相邻：前一个 Run 的新键总比它已有的大，后一个 Run 的新键总比它已有的小，
	// 两个事务按键查重扑空时落在同一个间隙里。
	runIDs := []string{"run-adjacent-1", "run-adjacent-2"}
	for _, runID := range runIDs {
		startBufferedRun(t, repo, runID)
	}
	const perRun = 60
	var wg sync.WaitGroup
	errs := make(chan error, len(runIDs))
	for r, runID := range runIDs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perRun {
				n := i
				if r == 1 {
					n = 999 - i
				}
				// recordInteraction 的顺序：事务内先按去重键查，再写入同一个键。
				if err := repo.RunInTx(func(tx execution.ExecutionTx) error {
					event := history.NewWorkflowSignaledEvent("tick", nil)
					event.WorkflowSignaled.RequestID = fmt.Sprintf("%03d", n)
					key, _ := history.DedupeKey(event)
					if _, found, err := tx.GetEventIDByDedupeKey(runID, runID, key); err != nil || found {
						return err
					}
					_, _, err := tx.AppendIdempotent(runID, runID, runID, event)
					return err
				}); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if n := deadlocks.Load(); n != 0 {
		t.Fatalf("%d deadlock replays while buffering signals of adjacent runs", n)
	}
	for _, runID := range runIDs {
		if n := countBufferedRows(t, repo, runID); n != perRun {
			t.Fatalf("run %s has %d buffered rows, want %d", runID, n, perRun)
		}
		if _, _, err := repo.AppendWorkflowTaskClosed(runID, runID, runID, history.NewWorkflowTaskTimedOutEvent(2, "timeout")); err != nil {
			t.Fatal(err)
		}
		if n := countBufferedRows(t, repo, runID); n != 0 {
			t.Fatalf("run %s has %d buffered rows after the flush", runID, n)
		}
	}
}

// 缓冲区里的事实已经旁路写进了 History（N+1 回滚到旧版本期间的数据）：flush 跳过这一行，WFT 照常关闭，不再卡住这个 Run。
func TestFlushSkipsBufferedEventAlreadyInHistory(t *testing.T) {
	repo := newTestStore(t)
	defer execution.SetBufferAdmissionForTest(true)()
	const runID = "run-flush-dup"
	startBufferedRun(t, repo, runID)
	signal := history.NewWorkflowSignaledEvent("tick", nil)
	signal.WorkflowSignaled.RequestID = "req-dup"
	if id, _, err := repo.AppendIdempotent(runID, runID, runID, signal); err != nil || id != execution.BufferedEventID {
		t.Fatalf("buffered signal = (%d, %v)", id, err)
	}
	key, _ := history.DedupeKey(signal)
	if err := repo.inTx(func(tx *gormExecutionTx) error {
		state, err := tx.lockedState(runID)
		if err != nil {
			return err
		}
		_, _, err = tx.insertEvent(state, runID, runID, execution.StampEvent(signal, repo.clock.Now()), &key, true)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := repo.AppendWorkflowTaskClosed(runID, runID, runID, history.NewWorkflowTaskTimedOutEvent(2, "timeout")); err != nil {
		t.Fatalf("close with a buffered event already in history: %v", err)
	}
	events, err := repo.GetEvents(runID)
	if err != nil {
		t.Fatal(err)
	}
	signals := 0
	for _, event := range events {
		if event.WorkflowSignaled != nil {
			signals++
		}
	}
	if signals != 1 || events[len(events)-1].WorkflowTaskTimedOut == nil || countBufferedRows(t, repo, runID) != 0 {
		t.Fatalf("history = %+v, want the signal once and the close event last with an empty buffer", events)
	}
}
