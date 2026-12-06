package dispatch

import (
	"context"
	"time"

	"github.com/donutnomad/tenuto/protocol"
)

// WorkerVersionRepository 持久化 Activity Worker 的路由登记，支撑服务重启后的路由恢复。
// 消费方是执行核心、usecase/definitions 与 view/executionview。
type WorkerVersionRepository interface {
	// UpsertActivityWorkerVersionInNamespace 按 Worker 的 Activity 类型与 task queue 展开登记，
	// 并移除同一 Worker（namespace、identity、build）不再声明的路由。
	UpsertActivityWorkerVersionInNamespace(namespace string, worker protocol.ActivityWorkerVersion, now time.Time, ttl time.Duration) (protocol.ActivityWorkerVersion, error)
	// HeartbeatActivityWorkerVersionInNamespace 给 Worker 的全部路由续期：登记了 HeartbeatTTL 的按登记值，其余按 ttl。
	HeartbeatActivityWorkerVersionInNamespace(namespace, identity, buildID string, now time.Time, ttl time.Duration) error
	// DeregisterActivityWorkerVersionInNamespace 让 Worker 的全部路由在 now 到期：路由立刻退出选路，
	// 登记记录保留。Worker 没有登记过时直接返回 nil。
	DeregisterActivityWorkerVersionInNamespace(namespace, identity, buildID string, now time.Time) error
	// ListActiveActivityWorkerVersions 返回 now 时刻未过期的路由，每个 Activity 类型与 task queue 一条，
	// 按 (Namespace, Activity 类型, BuildID, task queue, Identity) 升序。
	ListActiveActivityWorkerVersions(now time.Time) ([]protocol.ActivityWorkerVersion, error)
	// ListActivityWorkerVersionsOfWorker 返回 namespace 内 identity 的全部路由（含已过期的），排序同上。
	// 指定了目标 Worker 的 Run 按它解析路由：Worker 下线后任务仍投到它最后登记的队列与 build。
	ListActivityWorkerVersionsOfWorker(namespace, identity string) ([]protocol.ActivityWorkerVersion, error)
	// DeleteExpiredActivityWorkerVersions 删除在 before 之前已经到期的路由，keep 返回 true 的 (namespace, identity)
	// 保留全部行；返回删除的行数。
	DeleteExpiredActivityWorkerVersions(before time.Time, keep func(namespace, identity string) bool) (int64, error)
}

// TaskQueue 是 Workflow 任务队列端口。
type TaskQueue interface {
	Enqueue(ctx context.Context, task protocol.Task) error
	Dequeue(ctx context.Context) (protocol.TaskLease, error)
	Ack(ctx context.Context, lease protocol.TaskLease) error
	Nack(ctx context.Context, lease protocol.TaskLease) error
	// EnqueueSticky 把 Workflow 任务定向投递给 workerIdentity；DequeueForWorker 领取定向给它的任务与普通任务。
	EnqueueSticky(ctx context.Context, workerIdentity string, task protocol.Task) error
	DequeueForWorker(ctx context.Context, workerIdentity string) (protocol.TaskLease, error)
	// HandlesStickyRoutingDeadline 报告队列是否自行在 sticky schedule-to-start 期限到期后把任务改投普通通道；
	// 返回 false 时由引擎在期限到期时（到期事项 DueStickyFallback）清除会话，并按普通路由再投一份。
	HandlesStickyRoutingDeadline() bool
}

// ActivityTaskQueueRouter 按 task queue 投递与领取 Activity 任务。
type ActivityTaskQueueRouter interface {
	Enqueue(ctx context.Context, taskQueue string, task protocol.Task) error
	Dequeue(ctx context.Context, taskQueue string) (protocol.TaskLease, error)
	Ack(ctx context.Context, lease protocol.TaskLease) error
	Nack(ctx context.Context, lease protocol.TaskLease) error
}
