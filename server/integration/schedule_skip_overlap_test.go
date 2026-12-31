package integration

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/schedule"
	"github.com/donutnomad/tenuto/server/biz/usecase/schedules"
	"github.com/donutnomad/tenuto/server/infra/systemclock"
)

// registerSignalFlow 登记一个等 Signal "go" 之后 continue-as-new 的 Workflow 类型。
func registerSignalFlow(t *testing.T, h *gcHarness, workflowType string) {
	t.Helper()
	src := `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

func W(ctx workflow.Context, input map[string]any) error {
	var in map[string]any
	if err := workflow.WaitSignal(ctx, "go").Get(ctx, &in); err != nil {
		return err
	}
	return workflow.ContinueAsNew(ctx, "", input)
}
`
	gen, err := sdkgen.GenerateFromSource([]byte(src), sdkgen.Options{WorkflowType: workflowType, FuncName: "W", Filename: "w.go"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.server.Definitions().RegisterWorkflowInNamespace(protocol.DefaultNamespace, gen.Workflow); err != nil {
		t.Fatal(err)
	}
}

// SKIP 的 Schedule 启动的执行链 continue-as-new、第一代被保留期回收之后，接续的一代仍在运行时照常跳过。
func TestScheduleSkipAfterRetentionOfTheFirstGeneration(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h := newGCHarness(t, gcTestRetention)
	registerSignalFlow(t, h, "skip-poller")
	h.start(t, ctx)
	uc := h.server.ScheduleUseCase()
	created, err := uc.Create(schedules.CreateRequest{WorkflowType: "skip-poller", CronExpression: "0 0 1 1 *"})
	if err != nil {
		t.Fatal(err)
	}
	workflowID, first, err := uc.Trigger(ctx, "", created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.server.SignalWorkflow(ctx, "", workflowID, "", "go", "", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	h.waitRunStatus(t, first, history.StatusContinuedAsNew, 30*time.Second)
	expireDeletionTasks(t, h.db(t))
	h.gc.RunOnce(ctx)
	if n := gcCountRows(t, h.db(t), "tenuto_runs", "id = ?", first); n != 0 {
		t.Fatalf("first generation was not reclaimed: %d rows", n)
	}
	time.Sleep(1100 * time.Millisecond) // 下一次手动触发取另一个 Workflow ID

	if _, _, err := uc.Trigger(ctx, "", created.ID); !errors.Is(err, schedule.ErrOverlapSkipped) {
		t.Fatalf("trigger while the continued run is running: err = %v, want ErrOverlapSkipped", err)
	}
	if n := gcCountRows(t, h.db(t), "tenuto_runs", "workflow_type = ?", "skip-poller"); n != 1 {
		t.Fatalf("runs = %d, want only the running generation", n)
	}
}

// 手动触发与到期触发并发（两个用例实例共享数据库）：SKIP 只启动一个 Run；ALLOW_ALL 各启动一个，run_count 逐个计数。
func TestScheduleConcurrentTriggerAndFire(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h := newGCHarness(t, gcTestRetention)
	registerSignalFlow(t, h, "skip-race")
	h.start(t, ctx)
	const rounds = 10
	for _, policy := range []string{"SKIP", "ALLOW_ALL"} {
		for round := range rounds {
			clk := &offsetClock{offset: time.Duration(round) * time.Hour}
			uc := schedules.NewUseCase(h.store.Schedules, h.server, clk, slog.New(slog.DiscardHandler))
			created, err := uc.Create(schedules.CreateRequest{WorkflowType: "skip-race", CronExpression: "* * * * *", OverlapPolicy: policy})
			if err != nil {
				t.Fatal(err)
			}
			// 到期点之后一秒：手动触发与到期点的 Workflow ID 不同。
			clk.offset += created.NextRunAt.Sub(clk.Now()) + time.Second
			var wg sync.WaitGroup
			var triggerErr error
			wg.Go(func() { uc.FireDue(ctx) })
			wg.Go(func() { _, _, triggerErr = uc.Trigger(ctx, "", created.ID) })
			wg.Wait()
			if triggerErr != nil && !(policy == "SKIP" && errors.Is(triggerErr, schedule.ErrOverlapSkipped)) {
				t.Fatalf("%s round %d: trigger: %v", policy, round, triggerErr)
			}
			want := 1
			if policy == "ALLOW_ALL" {
				want = 2
			}
			got, err := uc.Get("", created.ID)
			if err != nil {
				t.Fatal(err)
			}
			runs := gcCountRows(t, h.db(t), "tenuto_runs", "workflow_id LIKE ?", "schedule-"+created.ID+"-%")
			if got.RunCount != want || runs != int64(want) {
				t.Fatalf("%s round %d: run_count = %d, runs = %d, want %d", policy, round, got.RunCount, runs, want)
			}
			if err := uc.Delete("", created.ID); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// offsetClock 是带固定偏移的系统时钟。
type offsetClock struct {
	systemclock.Clock
	offset time.Duration
}

func (c *offsetClock) Now() time.Time { return c.Clock.Now().Add(c.offset) }
