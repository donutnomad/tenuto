package execution

import "time"

// ============================================
// 到期索引（持久定时队列）
// ============================================
// 到期事项不另建 timer 表：state 表上的到期列就是索引，随 state 在同一个事务里写入。leader 上的扫描器
// （engine.DueScanner）按窗口读出到期事项挂到本进程的 timer gate 上触发；触发方至少一次，效果由各 handler 在 state
// 行锁下判定，只生效一次。
// ============================================

// DueItemKind 是到期事项的种类，每种对应一个到期列（sticky 回落是 open WFT 的调度时间列）与一个能按它做范围扫描的索引。
type DueItemKind string

const (
	// DueRunExecutionTimeout：Run 的执行截止时间 tenuto_runs.deadline_at（Running 的 Run）。
	DueRunExecutionTimeout DueItemKind = "run_execution_timeout"
	// DueRunTimeout：Run 截止时间 tenuto_runs.run_deadline_at（Running 的 Run）。
	DueRunTimeout DueItemKind = "run_timeout"
	// DueTimer：Scheduled 的 durable timer（用户 Timer 与重试 Run 的退避）tenuto_timer_states.deadline。
	DueTimer DueItemKind = "timer"
	// DueActivityTimeout：Scheduled 或 Started 的 Activity 最早生效的超时截止时间 tenuto_activity_states.timeout_at
	// （ActivityTimeoutAt）。
	DueActivityTimeout DueItemKind = "activity_timeout"
	// DueWorkflowTaskTimeout：已 started 的 open WFT 的 start-to-close 截止时间
	// tenuto_execution_states.workflow_task_timeout_at（WorkflowTaskTimeoutDeadline 的投影）。
	DueWorkflowTaskTimeout DueItemKind = "workflow_task_timeout"
	// DueWorkflowTaskRetry：blocked 的 Run 重试 WFT 的时刻 tenuto_execution_states.workflow_task_retry_at
	// （WorkflowExecutionState.WorkflowTaskRetryAt）。
	DueWorkflowTaskRetry DueItemKind = "workflow_task_retry"
	// DueStickyFallback：sticky 会话有 Worker 的 Run 上 open 且尚未 started 的 WFT 的 sticky schedule-to-start 期限
	// （tenuto_execution_states.open_workflow_task_scheduled_at 加 sticky.ScheduleToStartTimeout，不另存列），到期时按
	// FallBackStickySession 改投普通队列。
	DueStickyFallback DueItemKind = "sticky_fallback"
)

// DueItem 是一个到期事项：种类、Run、子项（timer 与 Activity 的调度事件 ID；WFT 超时与 sticky 回落为 open WFT 的调度
// 事件 ID；Run 截止时间与 WFT 退避为 0）与持久化的截止时间（sticky 回落为从调度时间推导的期限）。
type DueItem struct {
	Kind             DueItemKind
	RunID            string
	ScheduledEventID int64
	Deadline         time.Time
}

// DueItemStore 读到期索引。
type DueItemStore interface {
	// ListDueItems 返回截止时间在 dueBefore 或之前（<=）的到期事项，按截止时间升序，每种至多 limit 条。每种一条走索引
	// 范围扫描的查询；MySQL 上合成一条 UNION ALL。sticky 回落只按会话有 Worker 与调度时间选取，会话是否仍
	// 有效由触发时的 FallBackStickySession 判定。
	ListDueItems(dueBefore time.Time, limit int) ([]DueItem, error)
	// ListUnindexedDueRunIDs 返回到期列为 NULL、按 state 却有到期事项的 Running Run（至多 limit 个，升序）：已 started
	// 的 open WFT 没有 workflow_task_timeout_at，或 blocked 的 Run 没有 workflow_task_retry_at。这样的行只来自不写
	// 到期列的上一版本副本（滚动升级期间），扫描器按 state 现算截止时间。下一版本删除（见 TODO.md）。内存后端没有
	// 上一版本写下的行，只返回不经 RecordWorkflowTaskFailure、直接追加 WorkflowTaskFailed 而没有重试时刻的 blocked Run。
	ListUnindexedDueRunIDs(limit int) ([]string, error)
}

// DueTime 把到期时间截到毫秒。到期列是 DATETIME(3)，MySQL 写入时把亚毫秒部分四舍五入；所有到期时间在写入前向下
// 截断，持久化的值与进程内的值相同，扫描按 <= now 读出的事项在 handler 里按同一个值判定为已到期。
func DueTime(t time.Time) time.Time { return t.Truncate(time.Millisecond) }

// dueTimePtr 是 DueTime 的指针版本，nil 原样返回。
func dueTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	truncated := DueTime(*t)
	return &truncated
}
