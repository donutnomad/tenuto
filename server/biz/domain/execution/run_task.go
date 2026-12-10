package execution

import (
	"time"
	"unicode/utf8"

	"github.com/donutnomad/tenuto/protocol"
)

// ============================================
// 投递意图（outbox）
// ============================================
// RunTask 是 Run 聚合的一部分，与 ActivityState、TimerState 同层：让 Run 需要一次投递的事务在同一个
// RunInTx 里写下投递意图，提交后由快路径或扫描器把它投进任务队列，领取任务的事务删除它。行只存键、
// 陈旧判定字段与补投记账，任务载荷在投递时从 state 重建。
//
// 锁层级：outbox 行是 L3（叶子，见 lock_order.go）。事务内的写入在取得 Run 的 execution state 行锁之后进行，
// 持有 outbox 行之后不再取 execution state 行，也不再取本事务没有持有 L1 的 Run 的 Activity / timer / child 行。
// RunTaskStore 的单语句方法不在事务里，只锁它改写的那一行。
//
// 已知的死锁来源：MySQL 默认的 REPEATABLE READ 下，删除不存在的键会取间隙锁，两个处理不同 Run 的事务在 outbox
// 表上「先删后插」时可能互相等待对方的间隙锁而死锁。InnoDB 选出牺牲者后由 RunInTx 的死锁重放吸收（记 WARN），
// 不加代码；频率在步 2a 的 MySQL soak 里观察。
//
// 精度：FireAt、LastDeliveredAt 按 RunTaskTime 截到毫秒（MySQL 列是 DATETIME(3)，会把亚毫秒部分四舍五入，
// 进位后的 fire_at 晚于调用方给的时刻，按这个时刻扫描会漏掉它），LastError 按 RunTaskError 截到
// MaxRunTaskErrorBytes。两个后端都按这两个规则写入，读回的值一致。
// ============================================

// RunTaskKind 是投递意图的种类。
type RunTaskKind string

const (
	RunTaskWorkflowTask RunTaskKind = "workflow_task"
	RunTaskActivityTask RunTaskKind = "activity_task"
	// 子 Workflow 与 Run 关闭后的动作（D13），键与语义见 child_outbox.go。
	RunTaskChildStart        RunTaskKind = "child_start"
	RunTaskChildCancel       RunTaskKind = "child_cancel"
	RunTaskChildClose        RunTaskKind = "child_close"
	RunTaskParentClosePolicy RunTaskKind = "parent_close_policy"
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
// CreatedAt、UpdatedAt 取存储的时钟。外部 Workflow 操作的行不传播 trace，TraceContext 记绑定的目标 Run
// （ExternalTargetRunID）。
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

// RunTaskRedeliveryBase 是投递之后到第一次补投的等待：一行被投进队列后迟迟没有被领取（队列里丢失，或在等空闲
// Worker），扫描器在等待到期时再投一份。
const RunTaskRedeliveryBase = 30 * time.Second

// MaxRunTaskRedeliveryWait 是补投等待的上限：等待从 RunTaskRedeliveryBase 起按投递次数翻倍，到 1 小时为止。约 7 次
// 翻倍后到达上限，Worker 下线 8 小时一个待领取任务约多出 13 份投递，之后每小时最多多一份；多出的投递在领取时按
// state 丢弃。
const MaxRunTaskRedeliveryWait = time.Hour

// RunTaskRedeliveryWait 是第 deliveries 次投递之后的等待：RunTaskRedeliveryBase·2^(deliveries-1)，不超过
// MaxRunTaskRedeliveryWait。
func RunTaskRedeliveryWait(deliveries int) time.Duration {
	wait := RunTaskRedeliveryBase
	for i := 1; i < deliveries && wait < MaxRunTaskRedeliveryWait; i++ {
		wait *= 2
	}
	return min(wait, MaxRunTaskRedeliveryWait)
}

// MaxRunTaskErrorBytes 是 LastError 保存的最大字节数。
const MaxRunTaskErrorBytes = 2000

// RunTaskTime 是投递意图里时间列的存储值：截到毫秒。
func RunTaskTime(t time.Time) time.Time { return t.Truncate(time.Millisecond) }

// RunTaskError 是 LastError 的存储值：至多 MaxRunTaskErrorBytes 字节，不切断 UTF-8 字符。
func RunTaskError(msg string) string {
	if len(msg) <= MaxRunTaskErrorBytes {
		return msg
	}
	cut := MaxRunTaskErrorBytes
	for cut > 0 && !utf8.RuneStart(msg[cut]) {
		cut--
	}
	return msg[:cut]
}

// ApplyDefaultFireAt 在 FireAt 为零值时把它设为 now + RunTaskFastPathGrace：拿不到时钟的写入点（Run 终态事务里的关闭后动作）
// 用零值表示「立即行」。两个后端的 UpsertRunTask 都在 Normalize 之前调用它，now 取存储的时钟。
func (task *RunTask) ApplyDefaultFireAt(now time.Time) {
	if task.FireAt.IsZero() {
		task.FireAt = now.Add(RunTaskFastPathGrace)
	}
}

// Normalize 把 task 改成 UpsertRunTask 写入的样子：namespace 规范化，FireAt 截到毫秒，补投记账归零。两个后端的
// UpsertRunTask 都先调用它。
func (task *RunTask) Normalize() {
	task.Namespace = protocol.NormalizeNamespace(task.Namespace)
	task.FireAt = RunTaskTime(task.FireAt)
	task.Deliveries, task.LastDeliveredAt, task.LastError = 0, nil, ""
}

// RunTaskStore 是投递意图在事务之外的读取与单语句改写，供快路径与扫描器使用。
type RunTaskStore interface {
	// ListDueRunTasks 按 (fire_at, run_id, kind, scheduled_event_id) 升序返回 fire_at <= dueBefore 的行，至多 limit 条。
	// fire_at 是毫秒值，后端先把 dueBefore 按 RunTaskTime 截到毫秒再比较，结果与按原值比较相同。
	ListDueRunTasks(dueBefore time.Time, limit int) ([]*RunTask, error)
	// GetRunTask 读 key 对应的行，行不存在（已被领取或已删除）时返回 nil。MySQL 上是一条主键 SELECT。
	GetRunTask(key RunTaskKey) (*RunTask, error)
	// RecordRunTaskDelivery 在行的 deliveries 与 fire_at 仍等于快照 seen 的值时把 deliveries 加一、写 fire_at=next、
	// last_delivered_at=now 并清空 last_error（它只记上一次投递之后的推后原因），返回是否命中（CAS）。seen 来自 ListDueRunTasks，或来自写入它的 UpsertRunTask（UpsertRunTask
	// 用 Normalize 改写传入的 task）。行已被领取事务删除时不命中，也不会复活；删除后又以同键重新写入时 fire_at
	// 不同，旧快照同样不命中（同一毫秒内重写同一 fire_at 的情形不区分）。MySQL 上是一条 UPDATE。
	RecordRunTaskDelivery(seen *RunTask, next, now time.Time) (bool, error)
	// DeferRunTask 把 fire_at 推到 at 并记下错误（投递失败、契约不兼容的退避）；行不存在时什么也不做。
	// MySQL 上是一条 UPDATE。
	DeferRunTask(key RunTaskKey, at time.Time, errMsg string) error
	// CompleteRunTask 按主键删除一行已处理完的投递意图，行不存在时什么也不做，返回是否删除。子 Workflow 与关闭后的动作
	// （child_start 等）的快路径与扫描器在动作完成后调用：这些行的键只对应一次事实，动作按 state 判重，不需要快照。
	// MySQL 上是一条 DELETE。
	CompleteRunTask(key RunTaskKey) (bool, error)
	// DeleteStaleRunTask 在行的 deliveries 与 fire_at 仍等于快照 seen 的值时删除它，返回是否删除。扫描器按 state 判定
	// 一行已陈旧后调用：判定之后行被重新写入（fire_at 变了）或被投递记账改写时不删。MySQL 上是一条 DELETE。
	DeleteStaleRunTask(seen *RunTask) (bool, error)
	// EnsureRunTask 在同键没有行时写入 task（Normalize 之后的样子），已有行时什么也不改，返回是否写入。启动恢复与
	// 全量补偿给早于投递意图的版本留下的待领取任务补行（INSERT IGNORE 语义）。MySQL 上是一条撞主键不改任何列的
	// INSERT … ON DUPLICATE KEY UPDATE；不在事务里，只锁写入的那一行。
	EnsureRunTask(task *RunTask) (bool, error)
}
