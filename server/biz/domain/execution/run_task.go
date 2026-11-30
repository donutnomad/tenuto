package execution

import "time"

// ============================================
// 投递意图（outbox）
// ============================================
// RunTask 是 Run 聚合的一部分，与 ActivityState、TimerState 同层：让 Run 需要一次投递的事务在同一个
// RunInTx 里写下投递意图，提交后由快路径或扫描器把它投进任务队列，领取任务的事务删除它。行只存键、
// 陈旧判定字段与补投记账，任务载荷在投递时从 state 重建。
//
// 锁层级：outbox 行是 L3（叶子，见 lock_order.go）。事务内的写入在取得 Run 的 execution state 行锁之后进行，
// 持有 outbox 行之后不再取任何 execution state 行或 Activity / timer / child 行。RunTaskStore 的单语句方法
// 不在事务里，不持有其它锁。
// ============================================

// RunTaskKind 是投递意图的种类。
type RunTaskKind string

const (
	RunTaskWorkflowTask RunTaskKind = "workflow_task"
	RunTaskActivityTask RunTaskKind = "activity_task"
)

// RunTaskKey 是投递意图的主键：一个 Run 的一个调度事件、一种投递。
type RunTaskKey struct {
	RunID            string
	Kind             RunTaskKind
	ScheduledEventID int64
}

// RunTask 是一条已提交、尚未被领取的投递意图。FireAt 是扫描器应处理它的时刻：新写入的立即任务为提交时刻
// 加快路径宽限，延迟任务（Activity 重试退避）为 NextAttemptAt，投递之后为下一次补投时刻。
//
// Attempt、Stamp 只对 Activity 有意义（WFT 为 0），投递时与 state 对照判定陈旧。Deliveries、LastDeliveredAt
// 与 LastError 是补投记账，由存储维护：UpsertRunTask 把它们归零，RecordRunTaskDelivery 与 DeferRunTask 改写。
// CreatedAt、UpdatedAt 取存储的时钟。
type RunTask struct {
	RunTaskKey
	Namespace       string
	Attempt         int
	Stamp           int64
	FireAt          time.Time
	Deliveries      int
	LastDeliveredAt *time.Time
	LastError       string
	TraceContext    map[string]string
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// RunTaskStore 是投递意图在事务之外的读取与单语句改写，供快路径与扫描器使用。
type RunTaskStore interface {
	// ListDueRunTasks 按 (fire_at, run_id, kind, scheduled_event_id) 升序返回 fire_at <= dueBefore 的行，至多 limit 条。
	ListDueRunTasks(dueBefore time.Time, limit int) ([]*RunTask, error)
	// RecordRunTaskDelivery 在 deliveries 仍为 expect 时把它加一、写 fire_at=next、last_delivered_at=now，
	// 返回是否命中（CAS）。行已被领取事务删除时不命中，也不会复活。MySQL 上是一条 UPDATE。
	RecordRunTaskDelivery(key RunTaskKey, expect int, next, now time.Time) (bool, error)
	// DeferRunTask 把 fire_at 推到 at 并记下错误（投递失败、契约不兼容的退避）；行不存在时什么也不做。
	// MySQL 上是一条 UPDATE。
	DeferRunTask(key RunTaskKey, at time.Time, errMsg string) error
}
