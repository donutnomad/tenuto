package dispatch_test

import (
	"context"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/server/biz/domain/clock/clocktest"
	"github.com/donutnomad/tenuto/server/biz/domain/dispatch"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

func TestServiceStampsEnqueueTimeFromClock(t *testing.T) {
	// Happy Path: 入队时间取自注入的时钟，schedule-to-start 指标按它计算。
	clk := clocktest.NewFake(time.Date(2026, 11, 10, 9, 0, 0, 0, time.UTC))
	activities := memory.NewActivityQueueRouter(1)
	service := dispatch.NewService(memory.NewTaskQueue(1), activities,
		func(task protocol.Task) (protocol.Task, error) { return task, nil },
		func(string, time.Time) (dispatch.StickyAssignment, bool) { return dispatch.StickyAssignment{}, false },
		clk)
	if err := service.DispatchActivity(context.Background(), protocol.Task{RunID: "run-1", ScheduledEventID: 7, TaskQueue: "default"}); err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	lease, err := activities.Dequeue(context.Background(), "default")
	if err != nil {
		t.Fatal(err)
	}
	if !lease.Task.EnqueuedAt.Equal(clk.Now()) || lease.Task.Attempt != 1 {
		t.Fatalf("queued task = %+v, want EnqueuedAt %v and attempt 1", lease.Task, clk.Now())
	}
}
