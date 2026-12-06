package integration

import (
	"context"
	"fmt"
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

// 子 Workflow 与关闭后动作的投递意图（D13，写入打开）在父子 Run 同时关闭、取消请求与子完成的竞态里：两个 Server（同一个库）
// 的快路径与反复运行的扫描器同时处理同一批行，没有事务因死锁或锁序违例失败（测试二进制里锁序违例让事务失败），每个子
// Workflow 与它的子关联最终都落到终态，行全部删除。三种竞态轮流：
//   - 子 Run 完成与父 Run 被终止（父关闭策略终止子 Run）；
//   - 父 Run 的取消请求与子 Run 完成；
//   - 父 Run 完成（父关闭策略请求取消子 Run）与子 Run 失败。
func TestChildOutboxRacesCloseCancelAndScan(t *testing.T) {
	defer execution.SetChildOutboxForTest(true)()
	ctx := context.Background()
	openStores := newReopenableWorkflowStores(t)
	stores := openStores()
	newServer := func(stores assembly.Stores) *engine.Server {
		server := assembly.NewServer(assembly.Options{Stores: stores, WorkflowQueue: memory.NewTaskQueue(256), ActivityRouter: memory.NewActivityQueueRouter(64)})
		t.Cleanup(server.Stop)
		return server
	}
	servers := []*engine.Server{newServer(stores), newServer(openStores())}
	parentWF, childWF := &program.WorkflowConfig{Type: "child-outbox-parent", Program: programtest.Noop()}, &program.WorkflowConfig{Type: "child-outbox-child", Program: programtest.Noop()}
	for _, server := range servers {
		for _, wf := range []*program.WorkflowConfig{parentWF, childWF} {
			if _, err := server.Definitions().RegisterWorkflowInNamespace(protocol.DefaultNamespace, wf); err != nil {
				t.Fatal(err)
			}
		}
	}

	stop := make(chan struct{})
	var scanners sync.WaitGroup
	for _, server := range []*engine.Server{servers[0], servers[1], servers[0], servers[1]} {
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
	defer func() {
		close(stop)
		scanners.Wait()
	}()

	commit := func(server *engine.Server, runID string, commands ...historypkg.Command) error {
		return commitQuietly(ctx, server, stores.Executions, runID, commands...)
	}
	policies := []protocol.ParentClosePolicy{protocol.ParentClosePolicyTerminate, protocol.ParentClosePolicyRequestCancel, protocol.ParentClosePolicyRequestCancel}
	for round := range 9 {
		variant := round % 3
		server, other := servers[round%2], servers[(round+1)%2]
		parentRunID, err := startedRunID(server.StartWorkflow(ctx, "", parentWF.Type, fmt.Sprintf("child-outbox-parent-%d", round), "", nil))
		if err != nil {
			t.Fatal(err)
		}
		if err := commit(server, parentRunID, historypkg.Command{
			Type: historypkg.CmdStartChildWorkflow, ChildID: "#c1", WorkflowType: childWF.Type, ParentClosePolicy: policies[variant],
		}); err != nil {
			t.Fatalf("round %d: start child: %v", round, err)
		}
		link := onlyChildLink(t, stores.Executions, parentRunID)
		childRunID := link.ChildRunID
		if variant > 0 {
			// 父 Run 需要一个 open WFT 才能提交取消请求与完成：一个 Signal 调度它。
			if _, err := server.SignalWorkflow(ctx, "", "", parentRunID, "poke", fmt.Sprintf("poke-%d", round), nil); err != nil {
				t.Fatalf("round %d: signal parent: %v", round, err)
			}
		}

		var racers sync.WaitGroup
		childClose := historypkg.Command{Type: historypkg.CmdCompleteWorkflow, Output: map[string]any{"round": round}}
		if variant == 2 {
			childClose = historypkg.Command{Type: historypkg.CmdFailWorkflow, Error: "boom", WorkflowFailure: &protocol.Failure{Message: "boom"}}
		}
		racers.Go(func() {
			// 子 Run 可能已被父关闭策略终止：此时完成被拒绝，由终态检查兜底。
			_ = commit(other, childRunID, childClose)
		})
		switch variant {
		case 0:
			racers.Go(func() {
				if err := server.TerminateWorkflow(ctx, "", "", parentRunID, "stop"); err != nil {
					t.Errorf("round %d: terminate parent: %v", round, err)
				}
			})
		case 1:
			racers.Go(func() {
				if err := commit(server, parentRunID, historypkg.Command{Type: historypkg.CmdRequestCancelChildWorkflow, ChildID: "#c1"}); err != nil {
					t.Errorf("round %d: request child cancellation: %v", round, err)
				}
			})
		default:
			racers.Go(func() {
				if err := commit(server, parentRunID, historypkg.Command{Type: historypkg.CmdCompleteWorkflow}); err != nil {
					t.Errorf("round %d: complete parent: %v", round, err)
				}
			})
		}
		racers.Wait()

		// 子 Run 还没有关闭（它的关闭提交输给了父关闭策略之外的竞争者）时收尾关闭，让终态断言成立；已终态的 Run 提交失败。
		var lastCloseErr error
		deadline := time.Now().Add(15 * time.Second)
		for {
			child, err := stores.Executions.Get(childRunID)
			if err != nil {
				t.Fatal(err)
			}
			if historypkg.IsTerminalStatus(child.Status) {
				stored, _, err := stores.Executions.GetChildWorkflowState(parentRunID, link.ScheduledEventID)
				if err == nil && stored.IsTerminal() && len(childRows(t, stores.Executions)) == 0 {
					break
				}
			} else {
				lastCloseErr = commit(other, childRunID, childClose)
			}
			if time.Now().After(deadline) {
				stored, _, _ := stores.Executions.GetChildWorkflowState(parentRunID, link.ScheduledEventID)
				t.Fatalf("round %d (variant %d): child %s, child link %+v, rows %+v, last close error %v",
					round, variant, child.Status, stored, childRows(t, stores.Executions), lastCloseErr)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

// commitQuietly 像 poll 一样领取 runID 的 open WFT 并提交 commands；Run 已终态、没有 open WFT 这类竞态里的正常失败只作为错误
// 返回，不让测试失败（与 workflowTaskContext 不同）。
func commitQuietly(ctx context.Context, server *engine.Server, mgr execution.ExecutionManager, runID string, commands ...historypkg.Command) error {
	state, err := mgr.GetWorkflowExecutionState(runID)
	if err != nil {
		return err
	}
	wftID := state.CurrentWorkflowTaskScheduledEventID()
	if state.IsTerminal() || wftID == 0 {
		return fmt.Errorf("run %s has no open workflow task to complete", runID)
	}
	if state.WorkflowTask.StartedScheduledEventID != wftID {
		run, err := mgr.Get(runID)
		if err != nil {
			return err
		}
		branch, err := execution.DeserializeBranchToken(run.BranchToken)
		if err != nil {
			return err
		}
		if err := mgr.RunInTx(func(tx execution.ExecutionTx) error {
			_, err := execution.StartWorkflowTask(tx, execution.WorkflowTaskStart{
				RunID: runID, TreeID: branch.TreeID, BranchID: branch.BranchID, ScheduledEventID: wftID,
				ExecutionGeneration: state.ExecutionGeneration, ProgramVersion: run.WorkflowConfigVersion, Now: time.Now(),
			})
			return err
		}); err != nil {
			return err
		}
	}
	token, err := server.TaskTokens().Encode(protocol.Task{
		Type: protocol.TaskTypeWorkflow, RunID: runID, ScheduledEventID: wftID, ExecutionGeneration: state.ExecutionGeneration,
	})
	if err != nil {
		return err
	}
	return server.HandleWorkflowTaskCompleted(protocol.WithWorkflowTaskToken(ctx, token), runID, wftID, commands, "")
}

func onlyChildLink(t *testing.T, mgr execution.ExecutionManager, parentRunID string) *execution.ChildWorkflowState {
	t.Helper()
	states, err := mgr.ListChildWorkflowStates(parentRunID)
	if err != nil || len(states) != 1 {
		t.Fatalf("child links of %s = %+v err=%v, want one", parentRunID, states, err)
	}
	return states[0]
}

func childRows(t *testing.T, mgr execution.ExecutionManager) []*execution.RunTask {
	t.Helper()
	all, err := mgr.ListDueRunTasks(time.Date(9000, 1, 1, 0, 0, 0, 0, time.UTC), 10000)
	if err != nil {
		t.Fatal(err)
	}
	var rows []*execution.RunTask
	for _, task := range all {
		if execution.IsChildRunTask(task.Kind) {
			rows = append(rows, task)
		}
	}
	return rows
}

// 多个父子 Run 同时进入终态（子 Run 完成、父 Run 终止）：终态事务各自写 child_close 与 parent_close_policy，同时按键删除自己
// 的投递意图。MySQL 上两个处理不同 Run 的终态事务不会因 tenuto_run_tasks 的间隙锁互相等待（日志里没有 deadlock victim 的
// 重放 WARN；测试只断言结果，重放次数由运行日志统计），所有子 Workflow 与子关联落到终态，行全部删除。
func TestChildOutboxConcurrentTerminalTransactions(t *testing.T) {
	defer execution.SetChildOutboxForTest(true)()
	ctx := context.Background()
	openStores := newReopenableWorkflowStores(t)
	stores := openStores()
	newServer := func(stores assembly.Stores) *engine.Server {
		server := assembly.NewServer(assembly.Options{Stores: stores, WorkflowQueue: memory.NewTaskQueue(256), ActivityRouter: memory.NewActivityQueueRouter(64)})
		t.Cleanup(server.Stop)
		return server
	}
	servers := []*engine.Server{newServer(stores), newServer(openStores())}
	parentWF, childWF := &program.WorkflowConfig{Type: "child-outbox-term-parent", Program: programtest.Noop()}, &program.WorkflowConfig{Type: "child-outbox-term-child", Program: programtest.Noop()}
	for _, server := range servers {
		for _, wf := range []*program.WorkflowConfig{parentWF, childWF} {
			if _, err := server.Definitions().RegisterWorkflowInNamespace(protocol.DefaultNamespace, wf); err != nil {
				t.Fatal(err)
			}
		}
	}

	const pairs = 12
	type pair struct {
		parentRunID, childRunID string
		link                    *execution.ChildWorkflowState
	}
	var all []pair
	for i := range pairs {
		server := servers[i%2]
		parentRunID, err := startedRunID(server.StartWorkflow(ctx, "", parentWF.Type, fmt.Sprintf("child-outbox-term-%d", i), "", nil))
		if err != nil {
			t.Fatal(err)
		}
		if err := commitQuietly(ctx, server, stores.Executions, parentRunID, historypkg.Command{
			Type: historypkg.CmdStartChildWorkflow, ChildID: "#c1", WorkflowType: childWF.Type, ParentClosePolicy: protocol.ParentClosePolicyRequestCancel,
		}); err != nil {
			t.Fatalf("pair %d: start child: %v", i, err)
		}
		link := onlyChildLink(t, stores.Executions, parentRunID)
		all = append(all, pair{parentRunID: parentRunID, childRunID: link.ChildRunID, link: link})
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	for i, p := range all {
		server, other := servers[i%2], servers[(i+1)%2]
		wg.Go(func() {
			<-start
			_ = commitQuietly(ctx, other, stores.Executions, p.childRunID, historypkg.Command{Type: historypkg.CmdCompleteWorkflow})
		})
		wg.Go(func() {
			<-start
			if err := server.TerminateWorkflow(ctx, "", "", p.parentRunID, "stop"); err != nil {
				t.Errorf("pair %d: terminate parent: %v", i, err)
			}
		})
	}
	close(start)
	wg.Wait()

	deadline := time.Now().Add(30 * time.Second)
	for {
		pending := 0
		for i, p := range all {
			stored, _, err := stores.Executions.GetChildWorkflowState(p.parentRunID, p.link.ScheduledEventID)
			if err != nil || !stored.IsTerminal() {
				pending++
				// 子 Run 的完成提交输给了竞争者（还没有 open WFT）时收尾关闭它。
				if child, err := stores.Executions.Get(p.childRunID); err == nil && !historypkg.IsTerminalStatus(child.Status) {
					_ = commitQuietly(ctx, servers[(i+1)%2], stores.Executions, p.childRunID, historypkg.Command{Type: historypkg.CmdCompleteWorkflow})
				}
			}
		}
		if pending == 0 && len(childRows(t, stores.Executions)) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d child links not terminal after the concurrent close, rows %+v", pending, childRows(t, stores.Executions))
		}
		for _, server := range servers {
			if _, err := server.ScanDue(ctx); err != nil {
				t.Fatalf("scan: %v", err)
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
}
