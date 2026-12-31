package integration

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/program/programtest"
	"github.com/donutnomad/tenuto/protocol"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/app/assembly"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/service/engine"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// 外部 Workflow 操作在两个 Server（同一个库）上：两个 Run 同时互发 Signal（各自的动作在对方的锁下写入，不交叉持锁），
// 再同时对同一个实体执行同一个 UpdateID 的 Update-With-Start；实体只接受一次 Update，完成后两个调用方都得到结果，
// 投递意图全部删除。MySQL（TENUTO_TEST_MYSQL=1）与内存后端都跑。
func TestExternalWorkflowAcrossServers(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	openStores := newReopenableWorkflowStores(t)
	stores := openStores()
	newServer := func(stores assembly.Stores) *engine.Server {
		server := assembly.NewServer(assembly.Options{Stores: stores, WorkflowQueue: memory.NewTaskQueue(256), ActivityRouter: memory.NewActivityQueueRouter(64)})
		t.Cleanup(server.Stop)
		return server
	}
	servers := []*engine.Server{newServer(stores), newServer(openStores())}
	callerWF, entityWF := &program.WorkflowConfig{Type: "ext-int-caller", Program: programtest.Noop()}, &program.WorkflowConfig{Type: "ext-int-entity", Program: programtest.Noop()}
	for _, server := range servers {
		for _, wf := range []*program.WorkflowConfig{callerWF, entityWF} {
			if _, err := server.Definitions().RegisterWorkflowInNamespace(protocol.DefaultNamespace, wf); err != nil {
				t.Fatal(err)
			}
		}
	}
	mgr := stores.Executions
	workflowIDs := []string{"ext-int-a", "ext-int-b"}
	runIDs := make([]string, 2)
	for i, workflowID := range workflowIDs {
		runID, err := startedRunID(servers[i].StartWorkflow(ctx, "", callerWF.Type, workflowID, "", nil))
		if err != nil {
			t.Fatal(err)
		}
		runIDs[i] = runID
	}

	var racers sync.WaitGroup
	for i := range runIDs {
		racers.Go(func() {
			if err := commitQuietly(ctx, servers[i], mgr, runIDs[i], historypkg.Command{
				Type: historypkg.CmdSignalExternalWorkflow, ExternalID: "#sig", TargetWorkflowID: workflowIDs[1-i], Name: "ping",
			}); err != nil {
				t.Errorf("caller %d: signal: %v", i, err)
			}
		})
	}
	racers.Wait()
	for _, runID := range runIDs {
		waitEvents(t, mgr, runID, historypkg.EventExternalWorkflowSignaled, 1)
		waitEvents(t, mgr, runID, historypkg.EventWorkflowSignaled, 1)
	}

	for i := range runIDs {
		racers.Go(func() {
			if err := commitQuietly(ctx, servers[i], mgr, runIDs[i], historypkg.Command{
				Type: historypkg.CmdUpdateWithStartWorkflow, ExternalID: "#upd", TargetWorkflowID: "ext-int-entity-1",
				WorkflowType: entityWF.Type, Name: "acquire", UpdateID: "shared", UpdateArgs: protocol.Payloads{},
			}); err != nil {
				t.Errorf("caller %d: update: %v", i, err)
			}
		})
	}
	racers.Wait()
	entityRunID := ""
	deadline := time.Now().Add(30 * time.Second)
	for entityRunID == "" && time.Now().Before(deadline) {
		if runID, err := mgr.GetCurrentRunID(protocol.DefaultNamespace, "ext-int-entity-1"); err == nil {
			if events, err := mgr.GetEvents(runID); err == nil && countEvents(events, historypkg.EventWorkflowUpdateAccepted) > 0 {
				entityRunID = runID
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	if entityRunID == "" {
		t.Fatal("entity never accepted the update")
	}
	// 两个调用方的 Update 都绑定接受它的 Run（经存储读回调用方的 execution state），恢复时只在这个 Run 上取结果。
	for bound := 0; bound < len(runIDs); {
		bound = 0
		for _, runID := range runIDs {
			state, err := mgr.GetWorkflowExecutionState(runID)
			if err != nil {
				t.Fatal(err)
			}
			for id, wait := range state.OpenWaits {
				if wait.Type == execution.WaitingExternalUpdate && execution.ExternalTargetRunID(state, id) == entityRunID {
					bound++
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d updates bound to the accepting run", bound, len(runIDs))
		}
		time.Sleep(5 * time.Millisecond)
	}
	success, err := protocol.NewJSONPayload(map[string]any{"slot": 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := commitQuietly(ctx, servers[0], mgr, entityRunID, historypkg.Command{
		Type: historypkg.CmdCompleteWorkflowUpdate, Name: "acquire", UpdateID: "shared", UpdateOutcome: &protocol.UpdateOutcome{Success: &success},
	}); err != nil {
		t.Fatal(err)
	}
	for _, runID := range runIDs {
		waitEvents(t, mgr, runID, historypkg.EventExternalWorkflowUpdateCompleted, 1)
	}
	events, err := mgr.GetEvents(entityRunID)
	if err != nil {
		t.Fatal(err)
	}
	if got := countEvents(events, historypkg.EventWorkflowUpdateAccepted); got != 1 {
		t.Fatalf("entity accepted %d updates, want 1", got)
	}
	deadline = time.Now().Add(30 * time.Second)
	for {
		rows, err := mgr.ListDueRunTasks(time.Date(9000, 1, 1, 0, 0, 0, 0, time.UTC), 10000)
		if err != nil {
			t.Fatal(err)
		}
		left := 0
		for _, row := range rows {
			if execution.IsExternalRunTask(row.Kind) {
				left++
			}
		}
		if left == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d external intents left behind", left)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func countEvents(events []historypkg.Event, typ historypkg.EventType) int {
	count := 0
	for _, event := range events {
		if event.EventType() == typ {
			count++
		}
	}
	return count
}

func waitEvents(t *testing.T, mgr execution.ExecutionManager, runID string, typ historypkg.EventType, want int) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		events, err := mgr.GetEvents(runID)
		if err != nil {
			t.Fatal(err)
		}
		if got := countEvents(events, typ); got == want {
			return
		} else if got > want || time.Now().After(deadline) {
			t.Fatalf("run %s: %d %s events, want %d", runID, got, typ, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
