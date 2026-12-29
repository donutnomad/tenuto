package engine

import (
	"context"
	"testing"

	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// set-policy 只在 Run 确实从 ConfigError 暂停中恢复时重写 open WFT 的投递意图（暂停时删掉了它）。没有暂停的 Run 改策略时，
// open、未领取的 WFT 的投递意图已经在、已经投递过，不再改写也不再多投一份；暂停的 Run 恢复时照常写回并投递。
func TestSetRunPolicyRewritesWorkflowTaskIntentOnlyWhenResuming(t *testing.T) {
	t.Parallel()
	srv, mgr, workflowTasks, _ := newLostDeliveryServer(t)
	runID := startLostDeliveryRun(t, srv, "wf-set-policy-not-paused")
	if _, ok := takeQueued(workflowTasks); !ok {
		t.Fatal("start did not dispatch the first workflow task")
	}
	state, err := mgr.GetWorkflowExecutionState(runID)
	if err != nil {
		t.Fatal(err)
	}
	key := execution.RunTaskKey{RunID: runID, Kind: execution.RunTaskWorkflowTask, ScheduledEventID: state.OpenWorkflowTaskEventID}
	intent := func() *execution.RunTask {
		t.Helper()
		for _, task := range runTasksOfRun(t, mgr, runID) {
			if task.RunTaskKey == key {
				return task
			}
		}
		return nil
	}
	before := intent()
	if before == nil || before.Deliveries != 1 {
		t.Fatalf("intent after start = %+v, want one recorded delivery", before)
	}

	if _, err := srv.SetRunPolicy(context.Background(), "", runID, execution.RunPolicyPinned); err != nil {
		t.Fatal(err)
	}
	if lease, ok := takeQueued(workflowTasks); ok {
		t.Fatalf("set-policy on a running run dispatched another copy of the open workflow task: %+v", lease.Task)
	}
	if after := intent(); after == nil || after.Deliveries != before.Deliveries || !after.FireAt.Equal(before.FireAt) {
		t.Fatalf("intent after set-policy = %+v, want it unchanged (%+v)", after, before)
	}

	// 暂停的 Run：暂停删掉了投递意图，恢复时写回并投递一份。
	if err := srv.pauseRun(runID, "config error probe"); err != nil {
		t.Fatal(err)
	}
	if paused := intent(); paused != nil {
		t.Fatalf("paused run keeps its workflow task intent: %+v", paused)
	}
	if _, err := srv.SetRunPolicy(context.Background(), "", runID, execution.RunPolicyPinned); err != nil {
		t.Fatal(err)
	}
	lease, ok := takeQueued(workflowTasks)
	if !ok || lease.Task.ScheduledEventID != key.ScheduledEventID {
		t.Fatalf("resumed run did not dispatch its open workflow task: %+v ok=%v", lease.Task, ok)
	}
	if resumed := intent(); resumed == nil {
		t.Fatal("resumed run has no workflow task intent")
	}
}

// 没有暂停、也没有 open WFT 的 Run 执行 set-policy 时立即调度一个新的 WFT，新策略在它上面重新选版；WFT 失败退避中的
// Run 同样立即调度，不等退避到期（docs/qa.md 的 set-policy 行为）。
func TestSetRunPolicySchedulesWorkflowTaskWithoutOpenOne(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		close func(t *testing.T, srv *Server, runID string, open int64)
	}{
		{"idle", func(t *testing.T, srv *Server, runID string, open int64) {
			if err := srv.HandleWorkflowTaskCompleted(srv.WorkflowTaskContext(context.Background(), runID, open), runID, open, nil, "worker-1"); err != nil {
				t.Fatal(err)
			}
		}},
		{"blocked", func(t *testing.T, srv *Server, runID string, open int64) {
			if err := srv.HandleWorkflowTaskFailed(srv.WorkflowTaskContext(context.Background(), runID, open), runID, open, "workflow_task_failed", "boom"); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, mgr, workflowTasks, _ := newLostDeliveryServer(t)
			runID := startLostDeliveryRun(t, srv, "wf-set-policy-"+tc.name)
			if _, ok := takeQueued(workflowTasks); !ok {
				t.Fatal("start did not dispatch the first workflow task")
			}
			state, err := mgr.GetWorkflowExecutionState(runID)
			if err != nil {
				t.Fatal(err)
			}
			tc.close(t, srv, runID, state.OpenWorkflowTaskEventID)
			if state, err = mgr.GetWorkflowExecutionState(runID); err != nil || state.OpenWorkflowTaskEventID != 0 {
				t.Fatalf("before set-policy: open workflow task %d err=%v, want none", state.OpenWorkflowTaskEventID, err)
			}
			if tc.name == "blocked" && !state.Blocked.Blocked {
				t.Fatalf("run is not blocked after the workflow task failed: %+v", state.Blocked)
			}

			if _, err := srv.SetRunPolicy(context.Background(), "", runID, execution.RunPolicyAutoUpgrade); err != nil {
				t.Fatal(err)
			}
			state, err = mgr.GetWorkflowExecutionState(runID)
			if err != nil || state.OpenWorkflowTaskEventID == 0 {
				t.Fatalf("after set-policy: open workflow task %d err=%v, want a new one", state.OpenWorkflowTaskEventID, err)
			}
			if lease, ok := takeQueued(workflowTasks); !ok || lease.Task.ScheduledEventID != state.OpenWorkflowTaskEventID {
				t.Fatalf("set-policy did not dispatch the new workflow task: %+v ok=%v", lease.Task, ok)
			}
		})
	}
}
