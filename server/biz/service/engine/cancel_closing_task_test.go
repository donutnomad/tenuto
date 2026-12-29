package engine

// 取消 Run 之后，Workflow 常在同一个 Workflow Task 里请求取消未开始的 Activity 并结束 Run。Activity 在这一批里立即
// 取消时，关闭事件之后不能再追加 ActivityCancelled：完成、取消与 continue-as-new 的提交要成功，未关闭的 Activity 由
// 关闭 Run 的清理收掉。FailWorkflow 的关闭事件在命令之后追加，History 保留 ActivityCancelled。

import (
	"fmt"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

func setCurrentRunForTest(t *testing.T, mgr execution.ExecutionManager, runID string) {
	t.Helper()
	run, err := mgr.Get(runID)
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.RunInTx(func(tx execution.ExecutionTx) error {
		if ok, err := tx.SetCurrentRunCAS(run.Namespace, run.WorkflowID, "", runID); err != nil || !ok {
			return fmt.Errorf("set current run: ok=%v err=%w", ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestCancelActivityInClosingWorkflowTask(t *testing.T) {
	t.Parallel()
	pending := []struct {
		name  string
		setup func(t *testing.T) (*buildRoutingHarness, string, int64)
	}{
		{"queued", func(t *testing.T) (*buildRoutingHarness, string, int64) {
			return newCancelHarness(t, "close-queued", historypkg.Command{})
		}},
		{"retry backoff", func(t *testing.T) (*buildRoutingHarness, string, int64) {
			h, runID, scheduledID := newCancelHarness(t, "close-backoff", historypkg.Command{RetryPolicy: retryAfterSecond})
			first := h.mustClaim("pay-1", "pay@1", cancelQueue, 1)
			if err := h.server.HandleActivityFailed(t.Context(), runID, first.ScheduledEventID, first.Attempt, first.Stamp, protocol.Failure{Message: "temporary"}); err != nil {
				t.Fatal(err)
			}
			return h, runID, scheduledID
		}},
	}
	closes := []struct {
		command       historypkg.Command
		status        historypkg.Status
		wantCancelled int // History 里的 ActivityCancelled 条数
	}{
		{historypkg.Command{Type: historypkg.CmdCancelWorkflow}, historypkg.StatusCancelled, 0},
		{historypkg.Command{Type: historypkg.CmdCompleteWorkflow}, historypkg.StatusCompleted, 0},
		{historypkg.Command{Type: historypkg.CmdContinueAsNew}, historypkg.StatusContinuedAsNew, 0},
		{historypkg.Command{Type: historypkg.CmdFailWorkflow, Error: "boom"}, historypkg.StatusFailed, 1},
	}
	for _, p := range pending {
		for _, c := range closes {
			t.Run(p.name+"/"+string(c.command.Type), func(t *testing.T) {
				h, runID, scheduledID := p.setup(t)
				setCurrentRunForTest(t, h.mgr, runID) // continue-as-new 以 current CAS 接替旧 Run
				if err := h.server.CancelWorkflow(t.Context(), "", "", runID, "stop"); err != nil {
					t.Fatal(err)
				}
				h.decide(runID, cancelCharge(), c.command) // 提交失败时 decide 终止测试

				run, err := h.mgr.Get(runID)
				if err != nil || run.Status != c.status {
					t.Fatalf("run = %+v err=%v, want status %s", run, err, c.status)
				}
				events := h.events(runID)
				if n := countEngineEvents(events, historypkg.EventActivityCancelRequested); n != 1 {
					t.Fatalf("ActivityCancelRequested count = %d, want 1", n)
				}
				if n := countEngineEvents(events, historypkg.EventActivityCancelled); n != c.wantCancelled {
					t.Fatalf("ActivityCancelled count = %d, want %d", n, c.wantCancelled)
				}
				if state, ok, err := h.server.GetActivityState(runID, scheduledID); err != nil || (ok && !state.IsTerminal()) {
					t.Fatalf("activity state = %+v ok=%v err=%v, want no pending activity", state, ok, err)
				}
				for _, task := range runTasksOfRun(t, h.mgr, runID) {
					if task.ScheduledEventID == scheduledID {
						t.Fatalf("activity run task left after close: %+v", task)
					}
				}
				h.clk.Advance(time.Minute)
				if task, ok := h.poll("pay-1", "pay@1", cancelQueue, 100*time.Millisecond); ok {
					if result := h.begin(task); result.Execute {
						t.Fatalf("attempt %d started after the run closed", task.Attempt)
					}
				}
			})
		}
	}
}
