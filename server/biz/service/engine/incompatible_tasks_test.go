package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	programpkg "github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// 缺少能力的 Worker 领到它执行不了的任务时，同一个 poll 继续等下一个任务：排在后面的任务照常领到，
// 不经 Worker 的失败退避；执行得了它们的 Worker 随后领到放回的任务。
func TestIncompatibleWorkflowTasksDoNotStallPoll(t *testing.T) {
	t.Parallel()
	server := assembleServer(memory.NewExecutionManager(), memory.NewTaskQueue(100), newTestTaskQueue())
	t.Cleanup(server.Stop)
	for typ, lang := range map[string]string{"plain": programpkg.WLangLanguageV1, "needs-v2": programpkg.WLangLanguageV2} {
		if _, err := server.Definitions().RegisterWorkflowInNamespace(protocol.DefaultNamespace, &programpkg.WorkflowConfig{
			Type: typ,
			Program: programpkg.WLangProgram{
				Schema: programpkg.WLangProgramSchemaV2, Lang: lang,
				Program:          []any{map[string]any{"return": nil}},
				HandlerABISchema: programpkg.WLangHandlerABISchemaV1,
			},
			Activities: map[string]programpkg.ActivityRef{},
		}); err != nil {
			t.Fatal(err)
		}
	}
	start := func(typ, workflowID string) {
		t.Helper()
		if _, err := server.StartWorkflow(context.Background(), "", typ, workflowID, "", nil); err != nil {
			t.Fatal(err)
		}
	}
	const stuck = 6
	for i := range stuck {
		start("needs-v2", fmt.Sprintf("stuck-%d", i))
	}
	start("plain", "plain")

	poll := func(identity string, capabilities []string, timeout time.Duration) (protocol.TaskLease, error) {
		ctx, cancel := context.WithTimeout(protocol.WithWorkerInfo(context.Background(), protocol.WorkerInfo{
			Identity: identity, BuildID: identity, WorkflowCapabilities: capabilities,
		}), timeout)
		defer cancel()
		return server.PollWorkflowTask(ctx)
	}
	legacy := []string{programpkg.WLangProgramV2Capability, programpkg.WLangTypeDescriptorV1Capability, programpkg.WLangUpdateHandlerABIV1Capability}
	lease, err := poll("legacy", legacy, 30*time.Second)
	if err != nil || lease.Task.WorkflowType != "plain" {
		t.Fatalf("legacy worker poll = %q, %v; want the plain task", lease.Task.WorkflowType, err)
	}
	// 放回的任务反复到达旧 Worker：它的 poll 一直等到自己的期限。
	if _, err := poll("legacy", legacy, 500*time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("legacy worker poll with only incompatible tasks = %v, want deadline exceeded", err)
	}
	taken := map[string]bool{}
	for range stuck {
		lease, err := poll("current", programpkg.CurrentWLangCapabilities(), 30*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		taken[lease.Task.RunID] = true
	}
	if len(taken) != stuck {
		t.Fatalf("current worker took %v, want all %d incompatible tasks", taken, stuck)
	}
}

// 停机时扣住的投递立即放回队列：队列随后关闭，留在手里的投递要等可见性超时才再出现。
func TestStopRequeuesHeldWorkflowTasks(t *testing.T) {
	t.Parallel()
	queue := memory.NewTaskQueue(10)
	server := assembleServer(memory.NewExecutionManager(), queue, newTestTaskQueue())
	if err := queue.Enqueue(context.Background(), protocol.Task{RunID: "run"}); err != nil {
		t.Fatal(err)
	}
	lease, err := queue.Dequeue(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	server.incompatible.hold(lease, time.Hour)
	server.Stop()
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(30*time.Second, cancel)
	defer cancel()
	if _, err := queue.Dequeue(ctx); err != nil {
		t.Fatalf("held task not requeued by Stop: %v", err)
	}
}
