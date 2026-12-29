package engine

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/domain/schedule"
	"github.com/donutnomad/tenuto/server/biz/usecase/schedules"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// hookCronFirer 在第一次 Cron 启动之前执行 beforeStart：另一个写入方插在 Overlap Policy 检查与启动事务之间。
type hookCronFirer struct {
	*Server
	beforeStart func()
}

func (f *hookCronFirer) StartWorkflowForCron(ctx context.Context, namespace, workflowType, workflowID string, input map[string]any, searchAttributes map[string]string, record execution.ScheduleStart) (string, error) {
	if hook := f.beforeStart; hook != nil {
		f.beforeStart = nil
		hook()
	}
	return f.Server.StartWorkflowForCron(ctx, namespace, workflowType, workflowID, input, searchAttributes, record)
}

// SKIP 的手动触发与到期触发都通过了检查时，启动事务里的比较让只有一方创建 Run：另一方的 Run 整个回滚。
func TestScheduleSkipStartsOneRunWhenTriggerRacesFire(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	mgr := memory.NewExecutionManager()
	server, clk := newFakeClockServer(mgr, newTestTaskQueue(), newTestTaskQueue())
	defer server.Stop()
	registerScheduleWorkflow(t, server, "wf-skip-race")
	uc := server.ScheduleUseCase()
	created, err := uc.Create(schedules.CreateRequest{WorkflowType: "wf-skip-race", CronExpression: "*/5 * * * *"})
	if err != nil {
		t.Fatal(err)
	}
	clk.Advance(created.NextRunAt.Sub(clk.Now()) + time.Second)
	// 时钟在到期点之后一秒：手动触发的 Workflow ID 与到期点的不同。
	firer := &hookCronFirer{Server: server, beforeStart: func() { uc.FireDue(ctx) }}
	manual := schedules.NewUseCase(mgr.Schedules(), firer, clk, slog.New(slog.DiscardHandler))

	_, _, err = manual.Trigger(ctx, "default", created.ID)

	if !errors.Is(err, schedule.ErrOverlapSkipped) {
		t.Fatalf("trigger that lost the race: err = %v, want ErrOverlapSkipped", err)
	}
	got := getSchedule(t, server, created.ID)
	if got.RunCount != 1 {
		t.Fatalf("run_count = %d, want 1", got.RunCount)
	}
	assertScheduleRun(t, mgr, got.LastRunID, got.LastWorkflowID, "wf-skip-race", history.StatusRunning)
	counts, err := mgr.CountRuns("default")
	if err != nil {
		t.Fatal(err)
	}
	if len(counts) != 1 || counts[0].Count != 1 {
		t.Fatalf("run counts = %+v, want a single run", counts)
	}
}
