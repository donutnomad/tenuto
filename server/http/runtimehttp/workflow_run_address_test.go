package runtimehttp

// 同时给 workflow_id 与 run_id 的请求要求两者指向同一个 Run：不匹配时应答 404，Run 保持原样。

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/donutnomad/tenuto/program/programtest"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/protocol/runtimeapi"
	"github.com/donutnomad/tenuto/server/app/assembly"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

func TestRunEndpointsRequireMatchingWorkflowID(t *testing.T) {
	store := memory.NewExecutionManager()
	server := assembly.NewServer(assembly.Options{Stores: assembly.Stores{Executions: store}, WorkflowQueue: memory.NewTaskQueue(64), ActivityRouter: memory.NewActivityQueueRouter(64)})
	t.Cleanup(server.Stop)
	handler := NewRuntimeHTTPHandler(server)
	if _, err := server.Definitions().RegisterWorkflowInNamespace(protocol.DefaultNamespace, programtest.Workflow("wf")); err != nil {
		t.Fatal(err)
	}

	// 每个端点用自己的 Run：一个已完成的 Workflow Task 作 reset 点，一个排队中的 Activity。
	startRun := func(t *testing.T, workflowID string) string {
		t.Helper()
		run, err := server.StartWorkflow(context.Background(), "", "wf", workflowID, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		// 首个 Workflow Task 调度了一个还没开始的 Activity。
		events, err := store.GetEvents(run.ID)
		if err != nil {
			t.Fatal(err)
		}
		var scheduled int64
		for _, event := range events {
			if event.EventType() == history.EventWorkflowTaskScheduled {
				scheduled = event.ID
			}
		}
		for _, event := range []history.Event{
			history.NewWorkflowTaskStartedEvent(scheduled, "worker", "", 0),
			history.NewWorkflowTaskCompletedEvent(scheduled, "worker"),
		} {
			if _, err := store.Append(run.ID, run.ID, run.ID, event); err != nil {
				t.Fatal(err)
			}
		}
		if err := store.UpsertActivityState(&execution.ActivityState{
			RunID: run.ID, ScheduledEventID: scheduled, ActivityID: "charge", ActivityType: "charge",
			Status: execution.ActivityStatusEnums.Scheduled, Attempt: 2, Stamp: 1, TaskQueue: "default",
		}); err != nil {
			t.Fatal(err)
		}
		return run.ID
	}
	snapshot := func(t *testing.T, runID string) string {
		t.Helper()
		run, err := store.Get(runID)
		if err != nil {
			t.Fatal(err)
		}
		events, err := store.GetEvents(runID)
		if err != nil {
			t.Fatal(err)
		}
		var scheduled int64
		for _, event := range events {
			if event.EventType() == history.EventWorkflowTaskScheduled && scheduled == 0 {
				scheduled = event.ID
			}
		}
		state, _, err := store.GetActivityState(runID, scheduled)
		if err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal([]any{run.Status, run.Policy, len(events), state})
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}

	endpoints := []struct {
		name, path string
		body       map[string]any
	}{
		{"reset", runtimeapi.WorkflowRuntimeResetPath, map[string]any{"reset_type": execution.ResetTypeEnums.FirstWorkflowTask}},
		{"reset-activity", runtimeapi.WorkflowRuntimeResetActivityPath, map[string]any{"activity_id": "charge"}},
		{"set-policy", runtimeapi.WorkflowRuntimeSetPolicyPath, map[string]any{"policy": execution.RunPolicyPinned}},
		{"activity-states", runtimeapi.WorkflowRuntimeActivityStatesPath, nil},
		{"get-config", runtimeapi.WorkflowRuntimeGetConfigPath, nil},
	}
	for _, endpoint := range endpoints {
		t.Run(endpoint.name, func(t *testing.T) {
			runID := startRun(t, "order-"+endpoint.name)
			startRun(t, "other-"+endpoint.name)
			post := func(address map[string]any) (int, string) {
				body := map[string]any{"namespace": protocol.DefaultNamespace}
				for _, m := range []map[string]any{endpoint.body, address} {
					for k, v := range m {
						body[k] = v
					}
				}
				data, err := json.Marshal(body)
				if err != nil {
					t.Fatal(err)
				}
				response := serveRuntimeHTTP(handler, http.MethodPost, endpoint.path, string(data))
				return response.Code, response.Body.String()
			}

			before := snapshot(t, runID)
			for _, workflowID := range []string{"other-" + endpoint.name, "missing"} {
				if code, body := post(map[string]any{"workflow_id": workflowID, "run_id": runID}); code != http.StatusNotFound {
					t.Fatalf("workflow_id %q = %d %q, want 404", workflowID, code, body)
				}
			}
			if after := snapshot(t, runID); after != before {
				t.Fatalf("run changed by a mismatched request:\n%s\n%s", before, after)
			}
			// reset 会终止 base Run，所以匹配的请求用另一个 Run 验证。
			matched := startRun(t, "matched-"+endpoint.name)
			if code, body := post(map[string]any{"workflow_id": "matched-" + endpoint.name, "run_id": matched}); code != http.StatusOK {
				t.Fatalf("matching workflow_id = %d %q, want 200", code, body)
			}
			if code, body := post(map[string]any{"run_id": runID}); code != http.StatusOK {
				t.Fatalf("run_id only = %d %q, want 200", code, body)
			}
		})
	}
}
