package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/internal/worker"
	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/program/programtest"
	"github.com/donutnomad/tenuto/protocol"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	wfsdk "github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/server/app/assembly"
	"github.com/donutnomad/tenuto/server/infra/taskqueue/taskq"
)

// 经真实 TaskQ：缺少能力的 Worker 放下执行不了的任务，排在后面的 Run 照常完成；之后启动的有能力 Worker
// 领到放回的任务。
func TestTaskQIncompatibleWorkflowTasksDoNotStallWorker(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h := newTaskQHarness(t, map[string]int{"workflow-tasks": 2, "activity-tasks": 2})
	defer h.close()
	server := assembly.NewServer(assembly.Options{Stores: assembly.Persistent(newMySQLWorkflowStore(t)), WorkflowQueue: taskq.NewQueue(h.frontend(t, "workflow-tasks")), ActivityRouter: h.activityRouter(t, nil)})
	defer server.Stop()
	for typ, lang := range map[string]string{"plain": program.WLangLanguageV1, "needs-v2": program.WLangLanguageV2} {
		noop := programtest.Noop()
		noop.Lang = lang
		if _, err := server.Definitions().RegisterWorkflowInNamespace(protocol.DefaultNamespace, &program.WorkflowConfig{Type: typ, Program: noop}); err != nil {
			t.Fatal(err)
		}
	}
	start := func(typ, workflowID string) string {
		t.Helper()
		runID, err := startedRunID(server.StartWorkflow(ctx, "", typ, workflowID, "", nil))
		if err != nil {
			t.Fatal(err)
		}
		return runID
	}
	var stuck []string
	for i := range 6 {
		stuck = append(stuck, start("needs-v2", fmt.Sprintf("stuck-%d", i)))
	}

	legacy := assembly.NewWorker(server, wfsdk.NewRegistry(), worker.WorkerOptions{Identity: "legacy", WorkflowConcurrency: 1, WorkflowCapabilities: []string{
		program.WLangProgramV2Capability, program.WLangTypeDescriptorV1Capability, program.WLangUpdateHandlerABIV1Capability,
	}})
	legacy.Start(ctx)
	defer legacy.Stop()
	// 让旧 Worker 先反复碰到执行不了的任务，再启动它能执行的 Run。
	time.Sleep(1500 * time.Millisecond)
	started := time.Now()
	waitForServerRunStatus(t, server, start("plain", "plain"), historypkg.StatusCompleted, 30*time.Second)
	t.Logf("plain run behind 6 incompatible tasks completed in %s", time.Since(started))

	current := assembly.NewWorker(server, wfsdk.NewRegistry(), worker.WorkerOptions{Identity: "current", WorkflowConcurrency: 1})
	current.Start(ctx)
	defer current.Stop()
	started = time.Now()
	for _, runID := range stuck {
		waitForServerRunStatus(t, server, runID, historypkg.StatusCompleted, 30*time.Second)
	}
	t.Logf("capable worker completed the 6 requeued runs in %s", time.Since(started))
}
