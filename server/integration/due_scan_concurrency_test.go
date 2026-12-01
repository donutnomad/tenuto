package integration

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen/sdkgentest"
	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/program/programtest"
	"github.com/donutnomad/tenuto/protocol"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/app/assembly"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/service/engine"
	"github.com/donutnomad/tenuto/server/infra/memory"
	"github.com/donutnomad/tenuto/server/infra/persistence"
	"github.com/donutnomad/tenuto/server/infra/persistence/mysqltest"
	"gorm.io/gorm"
)

// 到期扫描触发与业务事务争同一个 Run：两个 Server（同一个库，MySQL 下各自的连接池）同时反复扫描，到期的 Timer 与
// Activity ScheduleToStart 超时各只生效一次；同时到达的 Signal 全部落库，没有事务因死锁或锁序违例失败（测试二进制里
// 锁序违例让事务失败，Signal 会返回错误）。
func TestDueScanTriggersRaceBusinessTransactions(t *testing.T) {
	ctx := context.Background()
	openStores := newReopenableWorkflowStores(t)
	stores := openStores()
	newServer := func(stores assembly.Stores) *engine.Server {
		server := assembly.NewServer(assembly.Options{Stores: stores, WorkflowQueue: memory.NewTaskQueue(64), ActivityRouter: memory.NewActivityQueueRouter(64)})
		t.Cleanup(server.Stop)
		return server
	}
	first := newServer(stores)
	second := newServer(openStores())
	wf := sdkgentest.Sequential(t, &program.WorkflowConfig{Type: "due-scan-race"},
		sdkgentest.Step{Type: "never_started", Options: `ScheduleToStartTimeout: 300 * time.Millisecond, StartToCloseTimeout: time.Minute`},
	)
	for _, server := range []*engine.Server{first, second} {
		registerActivityRoutes(t, server, "never_started")
		if _, err := server.Definitions().RegisterWorkflowInNamespace(protocol.DefaultNamespace, wf); err != nil {
			t.Fatal(err)
		}
	}
	runID, err := startedRunID(first.StartWorkflow(ctx, "", wf.Type, wf.Type, "", nil))
	if err != nil {
		t.Fatal(err)
	}
	wftID := openWorkflowTaskID(t, first, runID)
	if err := first.HandleWorkflowTaskCompleted(workflowTaskContext(t, ctx, first, stores.Executions, runID, wftID), runID, wftID, []historypkg.Command{
		{Type: historypkg.CmdScheduleActivity, ActivityID: "#a1", ActivityType: "never_started", ScheduleToStartTimeout: 300 * time.Millisecond, StartToCloseTimeout: time.Minute},
		{Type: historypkg.CmdScheduleTimer, TimerID: "race", Delay: 300 * time.Millisecond},
	}, ""); err != nil {
		t.Fatal(err)
	}

	const signalers, signalsEach = 4, 15
	stop := make(chan struct{})
	var scanners, senders sync.WaitGroup
	for _, server := range []*engine.Server{first, second, first, second} {
		scanners.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := server.ScanDue(ctx); err != nil {
					t.Errorf("scan: %v", err)
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
		})
	}
	signalErrs := make(chan error, signalers*signalsEach)
	for i := range signalers {
		server := []*engine.Server{first, second}[i%2]
		senders.Go(func() {
			for j := range signalsEach {
				if _, err := server.SignalWorkflow(ctx, "", "", runID, "poke", fmt.Sprintf("sig-%d-%d", i, j), map[string]any{"i": i, "j": j}); err != nil {
					signalErrs <- err
				}
				time.Sleep(20 * time.Millisecond)
			}
		})
	}
	senders.Wait()
	waitForServerEventCount(t, first, runID, historypkg.EventTimerFired, 1, 10*time.Second)
	waitForServerEventCount(t, first, runID, historypkg.EventActivityTimedOut, 1, 10*time.Second)
	// 再扫一会儿：已生效的事项不再读出，重复触发不写入。
	time.Sleep(200 * time.Millisecond)
	close(stop)
	scanners.Wait()
	close(signalErrs)
	for err := range signalErrs {
		t.Errorf("signal failed while due items fired: %v", err)
	}

	events, err := first.GetEvents(runID)
	if err != nil {
		t.Fatal(err)
	}
	counts := map[historypkg.EventType]int{}
	for _, event := range events {
		counts[event.EventType()]++
	}
	if counts[historypkg.EventTimerFired] != 1 || counts[historypkg.EventActivityTimedOut] != 1 || counts[historypkg.EventWorkflowSignaled] != signalers*signalsEach {
		t.Fatalf("TimerFired=%d ActivityTimedOut=%d WorkflowSignaled=%d, want 1, 1, %d",
			counts[historypkg.EventTimerFired], counts[historypkg.EventActivityTimedOut], counts[historypkg.EventWorkflowSignaled], signalers*signalsEach)
	}
}

// 已 started 的 WFT 的 start-to-close 超时由两个 Server 的扫描反复触发，同时 Signal 不断到达（进 Run 的缓冲区）：超时
// 只记一次、同事务调度下一个 WFT，缓冲的 Signal 全部写入 History，没有事务失败。MySQL 上这一行另外带着上一版本副本
// 留下的旧 workflow_task_retry_at（Run 不在 blocked）：扫描每轮读出它、触发的事务加锁读到这一行时把它改写为 NULL
// （dueColumnsStale）。
func TestDueScanWorkflowTaskTimeoutRacesSignals(t *testing.T) {
	ctx := context.Background()
	var stores, secondStores assembly.Stores
	var db *gorm.DB
	if mysqltest.Enabled() {
		db = mysqltest.NewDB(t)
		stores = assembly.Persistent(openWorkflowStore(t, db, persistence.Config{}))
		secondStores = assembly.Persistent(openWorkflowStore(t, db, persistence.Config{}))
	} else {
		stores = newWorkflowStores(t)
		secondStores = stores
	}
	newServer := func(stores assembly.Stores) *engine.Server {
		server := assembly.NewServer(assembly.Options{Stores: stores, WorkflowQueue: memory.NewTaskQueue(64), ActivityRouter: memory.NewActivityQueueRouter(64)})
		t.Cleanup(server.Stop)
		return server
	}
	first, second := newServer(stores), newServer(secondStores)
	wf := &program.WorkflowConfig{Type: "due-scan-wft-timeout-race", Program: programtest.Noop()}
	for _, server := range []*engine.Server{first, second} {
		if _, err := server.Definitions().RegisterWorkflowInNamespace(protocol.DefaultNamespace, wf); err != nil {
			t.Fatal(err)
		}
	}
	runID, err := startedRunID(first.StartWorkflow(ctx, "", wf.Type, wf.Type, "", nil))
	if err != nil {
		t.Fatal(err)
	}
	// 像 Worker 领取一样 started 这个 WFT，start-to-close 300ms，之后没有 Worker 关闭它。
	scheduledEventID := openWorkflowTaskID(t, first, runID)
	run, err := stores.Executions.Get(runID)
	if err != nil {
		t.Fatal(err)
	}
	branch, err := execution.DeserializeBranchToken(run.BranchToken)
	if err != nil {
		t.Fatal(err)
	}
	state, err := stores.Executions.GetWorkflowExecutionState(runID)
	if err != nil {
		t.Fatal(err)
	}
	if err := stores.Executions.RunInTx(func(tx execution.ExecutionTx) error {
		_, err := execution.StartWorkflowTask(tx, execution.WorkflowTaskStart{
			RunID: runID, TreeID: branch.TreeID, BranchID: branch.BranchID, ScheduledEventID: scheduledEventID,
			ExecutionGeneration: state.ExecutionGeneration, ProgramVersion: run.WorkflowConfigVersion,
			Timeout: 300 * time.Millisecond, Now: time.Now(),
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if db != nil {
		if err := db.Exec("UPDATE tenuto_execution_states SET workflow_task_retry_at = ? WHERE run_id = ?", time.Now().Add(-time.Minute), runID).Error; err != nil {
			t.Fatal(err)
		}
	}

	const signalers, signalsEach = 4, 10
	stop := make(chan struct{})
	var scanners, senders sync.WaitGroup
	for _, server := range []*engine.Server{first, second, first, second} {
		scanners.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := server.ScanDue(ctx); err != nil {
					t.Errorf("scan: %v", err)
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
		})
	}
	signalErrs := make(chan error, signalers*signalsEach)
	for i := range signalers {
		server := []*engine.Server{first, second}[i%2]
		senders.Go(func() {
			for j := range signalsEach {
				if _, err := server.SignalWorkflow(ctx, "", "", runID, "poke", fmt.Sprintf("sig-%d-%d", i, j), map[string]any{"i": i, "j": j}); err != nil {
					signalErrs <- err
				}
				time.Sleep(25 * time.Millisecond)
			}
		})
	}
	senders.Wait()
	waitForServerEventCount(t, first, runID, historypkg.EventWorkflowTaskTimedOut, 1, 10*time.Second)
	time.Sleep(200 * time.Millisecond)
	close(stop)
	scanners.Wait()
	close(signalErrs)
	for err := range signalErrs {
		t.Errorf("signal failed while the workflow task timed out: %v", err)
	}

	events, err := first.GetEvents(runID)
	if err != nil {
		t.Fatal(err)
	}
	counts := map[historypkg.EventType]int{}
	for _, event := range events {
		counts[event.EventType()]++
	}
	if counts[historypkg.EventWorkflowTaskTimedOut] != 1 || counts[historypkg.EventWorkflowSignaled] != signalers*signalsEach || counts[historypkg.EventWorkflowTaskScheduled] != 2 {
		t.Fatalf("WorkflowTaskTimedOut=%d WorkflowSignaled=%d WorkflowTaskScheduled=%d, want 1, %d, 2",
			counts[historypkg.EventWorkflowTaskTimedOut], counts[historypkg.EventWorkflowSignaled], signalers*signalsEach, counts[historypkg.EventWorkflowTaskScheduled])
	}
	if db != nil {
		var stale int64
		if err := db.Raw("SELECT COUNT(*) FROM tenuto_execution_states WHERE run_id = ? AND workflow_task_retry_at IS NOT NULL", runID).Scan(&stale).Error; err != nil {
			t.Fatal(err)
		}
		if stale != 0 {
			t.Fatal("the stale workflow_task_retry_at left by an older version was not rewritten")
		}
	}
}
