package worker_test

import (
	"context"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/internal/worker"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/sdk/activity"
)

// blockedAckQueue 的 Ack 直到 release 关闭才返回。
type blockedAckQueue struct {
	*stopTestQueue
	release chan struct{}
}

func (q *blockedAckQueue) AckActivityTask(ctx context.Context, lease protocol.TaskLease) error {
	<-q.release
	return q.stopTestQueue.AckActivityTask(ctx, lease)
}

// 租约确认不通时 Activity 照常执行并上报结果：attempt 的超时在 Server 记录 started 时已经开始计时。Worker 停止前等确认结束。
func TestActivityRunsWhileItsAckIsBlocked(t *testing.T) {
	t.Parallel()
	queue := &blockedAckQueue{stopTestQueue: newStopTestQueue(), release: make(chan struct{})}
	runtime := &stopTestRuntime{}
	registry := activity.NewRegistry()
	if err := registry.Register("long", func(context.Context, map[string]any) (map[string]any, error) { return nil, nil }); err != nil {
		t.Fatal(err)
	}
	w := worker.NewActivityWorkerWithQueue(queue, runtime, registry, worker.WorkerOptions{GracefulStopTimeout: 5 * time.Second})
	w.Start(t.Context())
	queue.leases <- activityLease()
	deadline := time.Now().Add(30 * time.Second)
	for {
		if completed, _, _ := runtime.counts(); completed == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Error("the activity result was not reported while the ack was blocked")
			break
		}
		time.Sleep(time.Millisecond)
	}
	close(queue.release)
	w.Stop()
	if acks, nacks := queue.counts(); acks != 1 || nacks != 0 {
		t.Fatalf("acks = %d nacks = %d, want 1 and 0", acks, nacks)
	}
}
