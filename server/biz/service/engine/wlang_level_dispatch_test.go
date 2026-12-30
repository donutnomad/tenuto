package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	programpkg "github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// 滚动升级期间，没有声明 wflang-semantics:v2 的旧 Worker 领不到 v2 Program 的任务（任务回队列等有能力的 Worker），
// 仍然能领取 v1 Program 的任务：v1 不新增能力要求。
func TestServerDispatchesByWLangSemanticsCapability(t *testing.T) {
	t.Parallel()
	legacy := protocol.WithWorkerInfo(context.Background(), protocol.WorkerInfo{
		Identity: "legacy-worker", BuildID: "legacy-build",
		WorkflowCapabilities: []string{programpkg.WLangProgramV2Capability, programpkg.WLangTypeDescriptorV1Capability, programpkg.WLangUpdateHandlerABIV1Capability},
	})
	current := protocol.WithWorkerInfo(context.Background(), protocol.WorkerInfo{
		Identity: "current-worker", BuildID: "current-build", WorkflowCapabilities: programpkg.CurrentWLangCapabilities(),
	})
	for _, tc := range []struct {
		lang        string
		legacyTakes bool
	}{
		{programpkg.WLangLanguageV1, true},
		{programpkg.WLangLanguageV2, false},
	} {
		t.Run(tc.lang, func(t *testing.T) {
			mgr := memory.NewExecutionManager()
			server := assembleServer(mgr, memory.NewTaskQueue(10), newTestTaskQueue())
			t.Cleanup(server.Stop)
			if _, err := server.Definitions().RegisterWorkflowInNamespace(protocol.DefaultNamespace, &programpkg.WorkflowConfig{
				Type: "level-workflow",
				Program: programpkg.WLangProgram{
					Schema:           programpkg.WLangProgramSchemaV2,
					Lang:             tc.lang,
					Program:          []any{map[string]any{"return": nil}},
					HandlerABISchema: programpkg.WLangHandlerABISchemaV1,
				},
				Activities: map[string]programpkg.ActivityRef{},
			}); err != nil {
				t.Fatal(err)
			}
			runID, err := startedRunID(server.StartWorkflow(context.Background(), "", "level-workflow", "level-workflow", "", nil))
			if err != nil {
				t.Fatal(err)
			}
			// 旧 Worker 的 poll 领不到 v2 任务也不返回能力错误：它放下这个任务继续等，直到自己的期限。
			ctx, cancel := context.WithTimeout(legacy, map[bool]time.Duration{true: 10 * time.Second, false: 300 * time.Millisecond}[tc.legacyTakes])
			defer cancel()
			_, err = server.PollWorkflowTask(ctx)
			switch {
			case tc.legacyTakes && err != nil:
				t.Fatalf("旧 Worker 应能领取 %s 任务: %v", tc.lang, err)
			case !tc.legacyTakes && !errors.Is(err, context.DeadlineExceeded):
				t.Fatalf("旧 Worker 领取 %s 任务的错误 = %v", tc.lang, err)
			}
			if !tc.legacyTakes {
				ctx, cancel := context.WithTimeout(current, 30*time.Second)
				defer cancel()
				if _, err := server.PollWorkflowTask(ctx); err != nil {
					t.Fatalf("当前 Worker 领取 %s 任务: %v", tc.lang, err)
				}
			}
			events, err := mgr.GetEvents(runID)
			if err != nil {
				t.Fatal(err)
			}
			if got := countEngineEvents(events, historypkg.EventWorkflowTaskStarted); got != 1 {
				t.Fatalf("WorkflowTaskStarted = %d, want 1", got)
			}
		})
	}
}
