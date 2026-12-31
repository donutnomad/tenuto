package memory

import (
	"context"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/protocol"
)

// Worker 交回的租约只带寻址字段：Nack 之后重投的是出队时的任务，输入与 header 都在，仍按目标 Worker 路由。
func TestActivityQueueRouterNackRedeliversTheDequeuedTask(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	router := NewActivityQueueRouter(4)
	as := func(identity string) context.Context {
		return protocol.WithWorkerRoutingInfo(ctx, protocol.WorkerRoutingInfo{Identity: identity})
	}
	for _, target := range []string{"", "w1"} {
		task := protocol.Task{Type: protocol.TaskTypeActivity, RunID: "run-" + target, ScheduledEventID: 5, TargetWorkerIdentity: target,
			Input: map[string]any{"amount": int64(10)}, Header: map[string]string{"tenant": "acme"}}
		if err := router.Enqueue(ctx, "orders", task); err != nil {
			t.Fatal(err)
		}
		lease, err := router.Dequeue(as("w1"), "orders")
		if err != nil {
			t.Fatal(err)
		}
		returned := lease
		returned.Task.Input, returned.Task.Header = nil, nil
		if err := router.Nack(ctx, returned); err != nil {
			t.Fatal(err)
		}
		if target != "" {
			short, cancel := context.WithTimeout(as("w2"), 20*time.Millisecond)
			if other, err := router.Dequeue(short, "orders"); err == nil {
				t.Fatalf("another worker received a targeted task: %+v", other.Task)
			}
			cancel()
		}
		again, err := router.Dequeue(as("w1"), "orders")
		if err != nil {
			t.Fatal(err)
		}
		if again.Task.RunID != task.RunID || again.Task.Input["amount"] != int64(10) || again.Task.Header["tenant"] != "acme" {
			t.Fatalf("redelivered task = %+v, want the original input and header", again.Task)
		}
		if err := router.Ack(ctx, again); err != nil {
			t.Fatal(err)
		}
	}
}
