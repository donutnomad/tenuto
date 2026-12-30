package engine

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/server/biz/domain/clock"
	"github.com/donutnomad/tenuto/server/biz/domain/dispatch"
)

const (
	// incompatibleRequeueMinDelay 与 incompatibleRequeueMaxDelay 限定能力不足的投递扣住多久再放回队列，期间按 WFT
	// 已等待的时长翻倍增长。下限让有能力的 Worker 很快拿到它，上限限制无人能接时每个任务的重投频率。
	incompatibleRequeueMinDelay = 100 * time.Millisecond
	incompatibleRequeueMaxDelay = 2 * time.Second
	// incompatibleWarnInterval 是同一 Workflow Type 缺同一能力的两条 WARN 的最小间隔。
	incompatibleWarnInterval = 10 * time.Second
)

// incompatibleTasks 扣住能力不足的 Workflow Task 投递，稍后放回队列。立即放回会被同一个 poll 马上再领到，
// 忙等并挡住排在后面的任务；把错误交给 Worker 会让它退避，它能执行的任务跟着一起等。
type incompatibleTasks struct {
	clock  clock.Clock
	queue  dispatch.TaskQueue
	logger *slog.Logger
	// stopping 结束时扣住的投递立即放回，之后的不再扣住。
	stopping context.Context

	// mu 保护 warnedAt，并让 pending.Add 先于 wait 里的 pending.Wait。
	mu       sync.Mutex
	pending  sync.WaitGroup
	warnedAt map[incompatibleKey]time.Time
}

type incompatibleKey struct {
	namespace, workflowType, capability string
}

// hold 在按 waited（WFT 已等待的时长）算出的延迟之后把投递放回队列。延迟随机缩短至多四分之一：队列把任务交给
// 等得最久的 poll（TaskQ），固定延迟与 poll 超时同相时，每次都交回同一个缺能力的 Worker。
func (h *incompatibleTasks) hold(lease protocol.TaskLease, waited time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stopping.Err() != nil {
		h.requeue(lease)
		return
	}
	delay := min(max(waited, incompatibleRequeueMinDelay), incompatibleRequeueMaxDelay)
	delay -= rand.N(delay / 4)
	h.pending.Go(func() {
		due := make(chan struct{})
		timer := h.clock.AfterFunc(delay, func() { close(due) })
		defer timer.Stop()
		select {
		case <-due:
		case <-h.stopping.Done():
		}
		h.requeue(lease)
	})
}

// requeue 放回投递。失败时投递要到队列的可见性超时（TaskQ 默认 60s）才再出现。
func (h *incompatibleTasks) requeue(lease protocol.TaskLease) {
	ctx, cancel := context.WithTimeout(context.Background(), dispatchTimeout)
	defer cancel()
	if err := h.queue.Nack(ctx, lease); err != nil {
		h.logger.Warn("requeue incompatible workflow task failed; the queue redelivers it after its visibility timeout",
			slog.String("run_id", lease.Task.RunID), slog.Int64("scheduled_event_id", lease.Task.ScheduledEventID), slog.Any("err", err))
	}
}

// warn 记下 Run 没有推进的原因，限频。
func (h *incompatibleTasks) warn(task protocol.Task, workerIdentity string, missing *program.UnsupportedWLangCapabilityError) {
	key := incompatibleKey{namespace: task.Namespace, workflowType: task.WorkflowType, capability: missing.Error()}
	now := h.clock.Now()
	h.mu.Lock()
	defer h.mu.Unlock()
	if last, ok := h.warnedAt[key]; ok && now.Sub(last) < incompatibleWarnInterval {
		return
	}
	h.warnedAt[key] = now
	h.logger.Warn("workflow task requeued: worker lacks a required capability; the run waits for a worker that declares it",
		slog.String("namespace", task.Namespace), slog.String("workflow_type", task.WorkflowType), slog.String("missing", missing.Error()),
		slog.String("run_id", task.RunID), slog.String("worker_identity", workerIdentity))
}

// wait 等扣住的投递全部放回；调用前 stopping 已经结束。
func (h *incompatibleTasks) wait() {
	// 空临界区：正在执行的 hold 完成 Add 之后才进入 Wait。
	h.mu.Lock()
	h.mu.Unlock()
	h.pending.Wait()
}
