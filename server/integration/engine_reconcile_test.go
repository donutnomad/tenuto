package integration

import (
	"context"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/internal/worker"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/server/app/assembly"
	"github.com/donutnomad/tenuto/server/biz/domain/clock/clocktest"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/service/engine"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// 内嵌的 Engine 重启后不重建进程内 timer：远期 timer 由 Engine 运行的到期扫描（engine.DueScanner，每
// DefaultDueScanInterval 一轮）在进入窗口时挂上，并在截止时间准点触发。
func TestEngineRestartFiresTimerFromDueScan(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stores := newWorkflowStores(t)
	clk := clocktest.NewFake(time.Now().UTC().Truncate(time.Millisecond))
	deadline := clk.Now().Add(10 * time.Minute)

	// 重启前的进程留下一个已处理完首个 WFT、正在等 10 分钟后 timer 的 Run。
	const runID = "run-engine-restart-timer"
	run := execution.NewRun(execution.NewRunOptions{ID: runID, WorkflowID: "wf-" + runID, WorkflowType: "wf", WorkflowConfigVersion: "v1", CreatedAt: clk.Now()})
	var timerEventID int64
	if err := stores.Executions.RunInTx(func(tx execution.ExecutionTx) error {
		if err := tx.CreateRun(run); err != nil {
			return err
		}
		for _, event := range []historypkg.Event{
			historypkg.NewWorkflowStartedEvent(nil, runID, "", run.WorkflowID, "Workflow", 0),
			historypkg.NewWorkflowTaskScheduledEvent(0),
			historypkg.NewWorkflowTaskStartedEvent(2, "worker-1", "build-1", 0),
			historypkg.NewWorkflowTaskCompletedEvent(2, "worker-1"),
			{TimerScheduled: &historypkg.TimerScheduledEvent{TimerID: "t1"}},
		} {
			id, err := tx.Append(runID, runID, runID, event)
			if err != nil {
				return err
			}
			timerEventID = id
		}
		return tx.UpsertTimerState(&execution.TimerState{
			RunID: runID, ScheduledEventID: timerEventID, TimerID: "t1", Kind: execution.TimerKindEnums.UserTimer,
			Deadline: deadline, Status: execution.TimerStatusEnums.Scheduled, CreatedAt: clk.Now(), UpdatedAt: clk.Now(),
		})
	}); err != nil {
		t.Fatal(err)
	}

	eng := assembly.NewEngine(assembly.Options{
		Stores: stores, WorkflowQueue: memory.NewTaskQueue(16), ActivityRouter: memory.NewActivityQueueRouter(16),
		Clock: clk, ReconcileFullScanInterval: time.Hour,
	}, activity.NewRegistry(), worker.WorkerOptions{WorkflowConcurrency: 1, ActivityConcurrency: 1})
	eng.Start(ctx)
	defer eng.Stop()

	timerFired := func() bool {
		events, err := stores.Executions.GetEvents(runID)
		if err != nil {
			t.Fatal(err)
		}
		for _, event := range events {
			if event.TimerFired != nil {
				return true
			}
		}
		return false
	}
	// 截止时间进入窗口：等一轮扫描（真实时间的扫描间隔）把 timer 挂上，此时还没到期。
	clk.Advance(deadline.Sub(clk.Now()) - time.Second)
	time.Sleep(engine.DefaultDueScanInterval + 500*time.Millisecond)
	if timerFired() {
		t.Fatal("timer fired before its deadline")
	}
	clk.Advance(time.Second)
	waitUntil := time.Now().Add(30 * time.Second)
	for !timerFired() {
		if time.Now().After(waitUntil) {
			t.Fatal("timer never fired from the due scan after an Engine restart")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
