package integration

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen/sdkgentest"
	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/app/assembly"
	"github.com/donutnomad/tenuto/server/biz/service/engine"
	"github.com/donutnomad/tenuto/server/infra/memory"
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
