package memory

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/domain/execution/executiontest"
	"github.com/donutnomad/tenuto/server/infra/systemclock"
)

// pauseClock 让置位后第一次满足 when 的 Now 停在原地，直到 release 关闭：commit 在写入中途取时间，测试借此在提交的中间读存储。
type pauseClock struct {
	systemclock.Clock
	armed   atomic.Bool
	paused  chan struct{}
	release chan struct{}
	when    func() bool
}

func (c *pauseClock) Now() time.Time {
	if c.armed.Load() && c.when() && c.armed.CompareAndSwap(true, false) {
		close(c.paused)
		<-c.release
	}
	return c.Clock.Now()
}

// 提交中途开始的读只看到整个提交之前或之后的数据。
func TestReadersSeeWholeCommit(t *testing.T) {
	readers := map[string]func(m *ExecutionManager) (committed bool){
		"events":       func(m *ExecutionManager) bool { e, _ := m.GetEvents("run-1"); return len(e) == 2 },
		"events range": func(m *ExecutionManager) bool { e, _ := m.GetEventsRange("run-1", 0, 10); return len(e) == 2 },
		"history page": func(m *ExecutionManager) bool {
			p, _ := m.GetEventPage(execution.HistoryPageRequest{RunID: "run-1", PageSize: 10})
			return len(p.Events) == 2
		},
		"run": func(m *ExecutionManager) bool { r, _ := m.Get("run-1"); return r.ResetRunID == "run-2" },
		"current run": func(m *ExecutionManager) bool {
			id, _ := m.GetCurrentRunID("", "wf")
			return id == "run-2"
		},
		"list": func(m *ExecutionManager) bool {
			r, _ := m.List(execution.StoreListFilter{Limit: 10})
			return len(r.Runs) == 2
		},
		"execution state": func(m *ExecutionManager) bool {
			s, _ := m.GetWorkflowExecutionState("run-1")
			return s.LastEventID == 2
		},
		"activity state":  func(m *ExecutionManager) bool { _, ok, _ := m.GetActivityState("run-1", 1); return ok },
		"activity states": func(m *ExecutionManager) bool { s, _ := m.ListActivityStates("run-1"); return len(s) == 1 },
		"timer state":     func(m *ExecutionManager) bool { _, ok, _ := m.GetTimerState("run-1", 2); return ok },
		"child state":     func(m *ExecutionManager) bool { _, ok, _ := m.GetChildWorkflowState("run-1", 3); return ok },
		"recovery": func(m *ExecutionManager) bool {
			ids, _ := m.ListRecoveryRunIDs()
			return len(ids) > 0
		},
	}
	for name, read := range readers {
		t.Run(name, func(t *testing.T) {
			clk := &pauseClock{paused: make(chan struct{}), release: make(chan struct{})}
			mgr := NewExecutionManager().WithClock(clk)
			// 事件已写入底层存储、提交还没有结束的时刻。
			clk.when = func() bool { e, _ := mgr.EventStore.GetEvents("run-1"); return len(e) == 2 }
			run := &execution.Run{ID: "run-1", WorkflowID: "wf", BranchToken: executiontest.BranchToken("run-1"), Status: history.StatusRunning}
			if err := mgr.RunInTx(func(tx execution.ExecutionTx) error {
				if err := tx.CreateRun(run); err != nil {
					return err
				}
				_, err := tx.SetCurrentRunCAS("default", "wf", "", "run-1")
				return err
			}); err != nil {
				t.Fatal(err)
			}
			if read(mgr) {
				t.Fatal("读方在提交前就满足了提交后的条件")
			}
			done := make(chan error, 1)
			go func() {
				done <- mgr.RunInTx(func(tx execution.ExecutionTx) error {
					if err := tx.CreateRun(&execution.Run{ID: "run-2", WorkflowID: "wf", BranchToken: executiontest.BranchToken("run-2"), Status: history.StatusRunning}); err != nil {
						return err
					}
					if _, err := tx.SetCurrentRunCAS("default", "wf", "run-1", "run-2"); err != nil {
						return err
					}
					for _, id := range []string{"a", "b"} {
						if _, _, err := tx.AppendIdempotent("run-1", "run-1", "run-1", history.NewActivityScheduledEvent(history.ActivityScheduledEvent{ActivityID: id})); err != nil {
							return err
						}
					}
					updated, err := tx.GetRunForUpdate("run-1")
					if err != nil {
						return err
					}
					if err := tx.UpdateRun(updated); err != nil {
						return err
					}
					if err := tx.SetResetRunID("run-1", "run-2"); err != nil {
						return err
					}
					if err := tx.UpsertActivityState(&execution.ActivityState{RunID: "run-1", ScheduledEventID: 1, Status: execution.ActivityStatusEnums.Scheduled}); err != nil {
						return err
					}
					if err := tx.UpsertTimerState(&execution.TimerState{RunID: "run-1", ScheduledEventID: 2, Status: execution.TimerStatusEnums.Scheduled}); err != nil {
						return err
					}
					if err := tx.UpsertChildWorkflowState(&execution.ChildWorkflowState{RunID: "run-1", ScheduledEventID: 3}); err != nil {
						return err
					}
					clk.armed.Store(true)
					return nil
				})
			}()
			<-clk.paused
			// 先读到任何一项新数据之后，后续的读都看得到整个提交：依次读事件、本例的数据与最后写入的子关联。
			torn := make(chan bool, 1)
			after := make(chan bool, 1)
			go func() {
				events := readers["events"](mgr)
				own := read(mgr)
				child := readers["child state"](mgr)
				torn <- events && !own || own && !child
				after <- own
			}()
			// 读方要么读到提交前的数据后返回，要么等到提交结束：两种情况下放行提交，结果都确定。
			var result bool
			var early bool
			select {
			case result = <-torn:
				early = true
			case <-time.After(20 * time.Millisecond):
			}
			close(clk.release)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if !early {
				result = <-torn
			}
			if result {
				t.Error("读方看到了半个提交")
			}
			if own := <-after; !early && !own {
				t.Error("等到提交结束的读方没有看到提交的写入")
			}
			if !read(mgr) {
				t.Error("提交之后读不到写入")
			}
		})
	}
}

// 事务一次追加多条事件，并发读方看到的条数总是整批的倍数。
func TestReadersNeverSeePartialEventBatch(t *testing.T) {
	const batch, commits = 20, 50
	mgr := NewExecutionManager()
	if err := mgr.RunInTx(func(tx execution.ExecutionTx) error {
		return tx.CreateRun(&execution.Run{ID: "run-1", BranchToken: executiontest.BranchToken("run-1"), Status: history.StatusRunning})
	}); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	partial := make(chan int, 1)
	go func() {
		defer close(partial)
		for {
			select {
			case <-done:
				return
			default:
			}
			if events, _ := mgr.GetEventsRange("run-1", 0, batch*commits); len(events)%batch != 0 {
				partial <- len(events)
				return
			}
		}
	}()
	for commit := range commits {
		if err := mgr.RunInTx(func(tx execution.ExecutionTx) error {
			for range batch {
				if _, err := tx.Append("run-1", "run-1", "run-1", history.NewActivityScheduledEvent(history.ActivityScheduledEvent{ActivityID: "a"})); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("commit %d: %v", commit, err)
		}
	}
	close(done)
	if n, ok := <-partial; ok {
		t.Fatalf("读到 %d 条事件，提交以 %d 条为单位", n, batch)
	}
}
