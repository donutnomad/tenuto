package engine

// SignalWithStart / UpdateWithStart 与并发启动同一 Workflow ID 的请求交错。两个副本是两个共享同一存储的 Server，
// 它们的 keyed lock 互不相干。interleavingManager 把另一个副本的请求插在固定的位置，让交错是确定的：
//   - 读完 current 之后：第一个副本看到的 current 已经过时；
//   - 第一个写事务之前：第一个副本已经决定启动新 Run，current CAS 会输。

import (
	"context"
	"testing"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/program/programtest"
	"github.com/donutnomad/tenuto/protocol"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// interleavingManager 执行一次挂上的函数，之后照常转发。
type interleavingManager struct {
	execution.ExecutionManager
	afterCurrentRead, beforeTx func()
}

func runOnce(hook *func()) {
	if f := *hook; f != nil {
		*hook = nil
		f()
	}
}

func (m *interleavingManager) GetCurrentRunID(namespace, workflowID string) (string, error) {
	id, err := m.ExecutionManager.GetCurrentRunID(namespace, workflowID)
	runOnce(&m.afterCurrentRead)
	return id, err
}

func (m *interleavingManager) RunInTx(fn func(tx execution.ExecutionTx) error) error {
	runOnce(&m.beforeTx)
	return m.ExecutionManager.RunInTx(fn)
}

// newReplicas 装配两个共享存储的 Server；第一个经 interleavingManager 访问存储。
func newReplicas(t *testing.T) (*interleavingManager, *Server, *Server) {
	t.Helper()
	shared := memory.NewExecutionManager()
	hooked := &interleavingManager{ExecutionManager: shared}
	servers := make([]*Server, 2)
	for i, mgr := range []execution.ExecutionManager{hooked, shared} {
		servers[i] = assembleServer(mgr, newTestTaskQueue(), newTestTaskQueue())
		t.Cleanup(servers[i].Stop)
		if _, err := servers[i].Definitions().RegisterWorkflowInNamespace(protocol.DefaultNamespace, &program.WorkflowConfig{Type: "wf", Program: programtest.Noop()}); err != nil {
			t.Fatal(err)
		}
	}
	return hooked, servers[0], servers[1]
}

type withStartCall struct {
	name string
	// delivered 是这次调用写在 Run 上的事件。
	delivered historypkg.EventType
	call      func(ctx context.Context, s *Server) (runID string, eventID int64, err error)
}

var withStartCalls = []withStartCall{
	{"signal", historypkg.EventWorkflowSignaled, func(ctx context.Context, s *Server) (string, int64, error) {
		return s.SignalWithStart(ctx, "", "wf", "order-1", nil, "notify", "req-1", nil)
	}},
	{"update", historypkg.EventWorkflowUpdateAccepted, func(ctx context.Context, s *Server) (string, int64, error) {
		runID, _, err := s.UpdateWithStart(ctx, "", "wf", "order-1", nil, "notify", "upd-1", nil, protocol.UpdateWaitStageEnums.Accepted)
		return runID, 0, err
	}},
}

func requireSingleDelivery(t *testing.T, s *Server, runID string, delivered historypkg.EventType) {
	t.Helper()
	current, err := s.mgr.GetCurrentRunID(protocol.DefaultNamespace, "order-1")
	if err != nil || current != runID {
		t.Fatalf("current run = %q (%v), want %q", current, err, runID)
	}
	events, err := s.GetEvents(runID)
	if err != nil {
		t.Fatal(err)
	}
	if n := countEngineEvents(events, delivered); n != 1 {
		t.Fatalf("%s count = %d, want 1", delivered, n)
	}
}

// current CAS 输给另一个副本的 StartWorkflow：调用不返回冲突，Signal / Update 落到胜出的 Run。
func TestWithStartDeliversToRunStartedByAnotherReplica(t *testing.T) {
	t.Parallel()
	for _, c := range withStartCalls {
		t.Run(c.name, func(t *testing.T) {
			hooked, first, second := newReplicas(t)
			var winner string
			hooked.beforeTx = func() {
				run, err := second.StartWorkflow(t.Context(), "", "wf", "order-1", "", nil)
				if err != nil {
					t.Fatal(err)
				}
				winner = run.ID
			}
			runID, _, err := c.call(t.Context(), first)
			if err != nil {
				t.Fatal(err)
			}
			if winner == "" || runID != winner {
				t.Fatalf("run = %q, want the winner %q", runID, winner)
			}
			requireSingleDelivery(t, first, winner, c.delivered)
		})
	}
}

// 同一个 requestID / updateID 同时到达两个副本，胜出的 Run 立即结束：另一个副本返回同一个 Run，不再启动。
func TestWithStartSameRequestDoesNotStartTwiceAfterWinnerClosed(t *testing.T) {
	t.Parallel()
	points := map[string]func(m *interleavingManager, f func()){
		"after current read":     func(m *interleavingManager, f func()) { m.afterCurrentRead = f },
		"before first write txn": func(m *interleavingManager, f func()) { m.beforeTx = f },
	}
	for _, c := range withStartCalls {
		for point, install := range points {
			t.Run(c.name+"/"+point, func(t *testing.T) {
				hooked, first, second := newReplicas(t)
				var winner string
				var winnerEventID int64
				install(hooked, func() {
					var err error
					if winner, winnerEventID, err = c.call(t.Context(), second); err != nil {
						t.Fatal(err)
					}
					if err := second.TerminateWorkflow(t.Context(), "", "", winner, "done"); err != nil {
						t.Fatal(err)
					}
				})
				runID, eventID, err := c.call(t.Context(), first)
				if err != nil {
					t.Fatal(err)
				}
				if winner == "" || runID != winner || eventID != winnerEventID {
					t.Fatalf("result = (%q, %d), want the winner (%q, %d)", runID, eventID, winner, winnerEventID)
				}
				requireSingleDelivery(t, first, winner, c.delivered)
			})
		}
	}
}
