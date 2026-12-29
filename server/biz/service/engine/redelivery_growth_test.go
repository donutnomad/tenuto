package engine

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/program/programtest"
	"github.com/donutnomad/tenuto/server/biz/domain/clock/clocktest"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// 没有 Worker 领取的任务（Worker 全部下线、积压）由扫描器补投，等待按投递次数翻倍、到 1 小时封顶：
// 队列里的份数随等待时长对数增长。
func TestUnclaimedTaskCopiesGrowLogarithmically(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	mgr := memory.NewExecutionManager()
	workflowTasks := memory.NewTaskQueue(4096)
	clk := clocktest.NewFake(testClockStart)
	srv := assembleServerWithClock(mgr, workflowTasks, memory.NewTaskQueue(16), clk)
	t.Cleanup(srv.Stop)
	startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "redelivery-growth", Program: programtest.Noop()})

	// 没有任何 Worker 轮询，每个扫描间隔扫描一次，共等待 8 小时。
	const waited = 8 * time.Hour
	for elapsed := time.Duration(0); elapsed < waited; elapsed += DefaultDueScanInterval {
		clk.Advance(DefaultDueScanInterval)
		if _, err := srv.ScanDue(ctx); err != nil {
			t.Fatal(err)
		}
	}
	copies := 0
	for {
		lease, ok := takeQueued(workflowTasks)
		if !ok || copies > 1000 {
			break
		}
		_ = workflowTasks.Ack(ctx, lease)
		copies++
	}
	// 快路径一份；第 k 次补投发生在累计等待 base·(2^k−1) 之后，到 1 小时封顶后每小时一份。
	base := execution.RunTaskRedeliveryBase
	doubling := int(math.Log2(float64(execution.MaxRunTaskRedeliveryWait/base))) + 1
	limit := 1 + doubling + int(waited/execution.MaxRunTaskRedeliveryWait) + 1
	if copies < 2 || copies > limit {
		t.Fatalf("queued copies of one unclaimed workflow task after %v = %d, want 2..%d (logarithmic, then hourly)", waited, copies, limit)
	}
}
