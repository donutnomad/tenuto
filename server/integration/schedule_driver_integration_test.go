package integration

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen/sdkgentest"
	"github.com/donutnomad/tenuto/server/biz/usecase/schedules"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/server/app/assembly"
	"github.com/donutnomad/tenuto/server/biz/domain/clock/clocktest"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/domain/schedule"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// TestScheduleDriverAutoTriggersDueSchedule 覆盖"启动 driver 后 schedule 自动触发"路径。
//
// Integration: 持久化仓储（默认内存实现，TENUTO_TEST_MYSQL=1 时 MySQL）+ 真实 Server，验证 ScheduleDriverTask.Start 的 tick 循环
// 自动扫到到期 schedule 并触发其 workflow（schedule.Firer→fireSchedule→StartWorkflowInNamespace→CAS 推进）。
//
// 说明：本测试不经过 leader.Manager（dbleader 选主），直接验证 driver task 的触发逻辑端到端。
func TestScheduleDriverAutoTriggersDueSchedule(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stores := newWorkflowStores(t)

	workflowTasks := memory.NewTaskQueue(16)
	activityQueues := memory.NewActivityQueueRouter(16)
	server := assembly.NewServer(assembly.Options{Stores: stores, WorkflowQueue: workflowTasks, ActivityRouter: activityQueues})
	defer server.Stop()

	wf := sdkgentest.Sequential(t, &program.WorkflowConfig{Type: "cron-wf"},
		sdkgentest.Step{Type: "complete", Options: `StartToCloseTimeout: time.Minute`},
	)
	if _, err := server.Definitions().RegisterWorkflowInNamespace(protocol.DefaultNamespace, wf); err != nil {
		t.Fatal(err)
	}

	// 用例的时间固定在到期点之后一分钟：用真实时间时，跨过整点会多触发一次。
	due := time.Date(2026, 11, 10, 9, 0, 0, 0, time.UTC)
	now := due.Add(time.Minute)
	sch := &schedule.Schedule{
		ID:             "sch-auto",
		Namespace:      protocol.DefaultNamespace,
		WorkflowType:   wf.Type,
		CronExpression: "0 * * * *",
		Timezone:       "UTC",
		OverlapPolicy:  string(schedule.OverlapPolicyEnums.AllowAll),
		CatchupWindow:  schedule.DefaultCatchupWindow,
		NextRunAt:      &due,
		CreatedAt:      due,
		UpdatedAt:      due,
	}
	if err := stores.Schedules.CreateSchedule(sch); err != nil {
		t.Fatal(err)
	}

	// 启动 driver task（schedule.Firer 由 Server 实现），用真实 tick 循环
	task := schedules.NewDriverTask(schedules.NewUseCase(stores.Schedules, server, clocktest.NewFake(now), slog.New(slog.DiscardHandler)))
	driverCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() { _ = task.Start(driverCtx) }()

	// 轮询等待 schedule 被自动触发：tick interval 为 1s，上限 30s 只在机器很慢时用到。
	deadline := time.Now().Add(30 * time.Second)
	var triggered *schedule.Schedule
	for time.Now().Before(deadline) {
		got, err := stores.Schedules.GetSchedule(protocol.DefaultNamespace, "sch-auto")
		if err != nil {
			t.Fatal(err)
		}
		// 启动记录随启动提交，next_run_at 随后推进：两者都到位再检查。
		if got.LastRunID != "" && got.NextRunAt != nil && got.NextRunAt.After(now) {
			triggered = got
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	cancel()

	if triggered == nil {
		t.Fatal("schedule was not auto-triggered by driver within 30s")
	}
	if triggered.RunCount != 1 {
		t.Errorf("RunCount: want 1, got %d", triggered.RunCount)
	}
	if want := due.Add(time.Hour); !triggered.NextRunAt.Equal(want) {
		t.Errorf("NextRunAt = %v, want %v", triggered.NextRunAt, want)
	}
	// 触发的 run 确实存在于 store，且标记 Initiator=Cron
	firedRun, err := stores.Executions.Get(triggered.LastRunID)
	if err != nil {
		t.Errorf("triggered run %s not found in store: %v", triggered.LastRunID, err)
	} else if firedRun.Initiator != execution.InitiatorEnums.Cron {
		t.Errorf("cron-triggered run Initiator should be Cron, got %q", firedRun.Initiator)
	}
}
