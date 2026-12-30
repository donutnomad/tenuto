package memory

import (
	"context"
	"sync"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/server/biz/domain/dispatch"
)

var _ dispatch.ActivityTaskQueueRouter = (*ActivityQueueRouter)(nil)

// ActivityQueueRouter 是内存后端的 Activity 队列，投递约定与 TaskQ 后端一致：每个 (namespace, task queue) 一条 TaskQueue，
// 没有目标 Worker 的任务交给订阅这个队列的任何 Worker，与它的 build 无关；带目标 Worker 的任务只交给这个 Identity。
// 退回的租约由 TaskQueue 按出队时的任务重投：Worker 交回的任务不带输入、心跳详情与 header。
type ActivityQueueRouter struct {
	mu     sync.Mutex
	size   int
	queues map[string]*TaskQueue
}

func NewActivityQueueRouter(size int) *ActivityQueueRouter {
	return &ActivityQueueRouter{size: size, queues: make(map[string]*TaskQueue)}
}

func (r *ActivityQueueRouter) Enqueue(ctx context.Context, taskQueue string, task protocol.Task) error {
	task.TaskQueue = dispatch.NormalizeActivityTaskQueue(taskQueue)
	task.Namespace = protocol.NormalizeNamespace(task.Namespace)
	return r.queue(task.Namespace, task.TaskQueue).Enqueue(ctx, task)
}

func (r *ActivityQueueRouter) Dequeue(ctx context.Context, taskQueue string) (protocol.TaskLease, error) {
	worker, _ := protocol.WorkerRoutingInfoFrom(ctx)
	return r.queue(protocol.NamespaceFromContext(ctx), taskQueue).take(ctx, nil, func(task protocol.Task) bool {
		return task.TargetWorkerIdentity == "" || task.TargetWorkerIdentity == worker.Identity
	})
}

func (r *ActivityQueueRouter) Ack(ctx context.Context, lease protocol.TaskLease) error {
	return r.queue(lease.Task.Namespace, lease.Task.TaskQueue).Ack(ctx, lease)
}

func (r *ActivityQueueRouter) Nack(ctx context.Context, lease protocol.TaskLease) error {
	return r.queue(lease.Task.Namespace, lease.Task.TaskQueue).Nack(ctx, lease)
}

func (r *ActivityQueueRouter) queue(namespace, taskQueue string) *TaskQueue {
	key := dispatch.ActivityTaskQueueKey(namespace, taskQueue)
	r.mu.Lock()
	defer r.mu.Unlock()
	q := r.queues[key]
	if q == nil {
		q = NewTaskQueue(r.size)
		r.queues[key] = q
	}
	return q
}
