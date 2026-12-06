// Package sticky 是 Workflow Task 的 sticky 会话：把下一个 WFT 先投给完成上一个 WFT 的增量 Worker 的路由提示。
// execution（会话的存储与 WFT 完成事务）与引擎的投递（路由）都依赖它，它不依赖任何领域包。
package sticky

import "time"

// ScheduleToStartTimeout 是 sticky 投递等待 sticky Worker 领取的时长，与 Temporal 的缺省值相同：从 WFT 的调度时刻
// 起算，到期后 WFT 改投普通队列：期限是到期索引的一种（execution.DueStickyFallback），到期时 sticky 回落事务清除会话。
const ScheduleToStartTimeout = 5 * time.Second

// Session 是 Run 的 sticky 会话：完成上一个 WFT 的增量 Worker，以及绑定时 Run 的执行代数与绑定所依据的
// WorkflowTaskCompleted 事件 ID。它只决定把下一个 WFT 先投给谁，不参与正确性 fence：Workflow Task 的完成由执行代数、
// 激活 ID 与调度事件 ID 校验。会话由 WFT 完成事务写入（Assign、Cleared），有效性按 WorkflowTaskView 惰性判定：
// WFT 超时或失败、reset、Run 结束之后它不再 Bound，不需要谁去清除；sticky 回落事务顺手清理到期索引选到的失效会话。
//
// 会话存在 tenuto_execution_states 同一行（execution.StickySessionStore），WorkerIdentity、WorkerBuildID 与
// Generation 就是原来的 sticky_worker_identity、sticky_worker_build_id、sticky_generation 三列。
type Session struct {
	RunID          string
	WorkerIdentity string
	WorkerBuildID  string
	// Generation 在换 Worker 或清除时加一，签进 task token 与完成回执；Worker 只把它记进缓存元数据。滚动升级期间上一
	// 版本的副本仍按它与 WorkerIdentity 做 sticky fence，所以本版本照旧维护它们。
	Generation int64
	// ExecutionGeneration 是绑定时 Run 的执行代数，BoundEventID 是绑定所依据的 WorkflowTaskCompleted 事件 ID。
	ExecutionGeneration int64
	BoundEventID        int64
}

// NewSession 返回新 Run 的空会话：代数从 1 起，与 sticky_generation 列的默认值相同。
func NewSession(runID string) Session {
	return Session{RunID: runID, Generation: 1}
}

// WorkflowTaskView 是判定 sticky 会话所需的 execution state 事实（execution.WorkflowExecutionState.WorkflowTaskView）。
type WorkflowTaskView struct {
	Running             bool
	ExecutionGeneration int64
	// LastAbandonedEventID 是最近一个 WorkflowTaskTimedOut 或 Worker 失败的 WorkflowTaskFailed 的事件 ID。
	LastAbandonedEventID int64
	// OpenScheduledEventID 与 OpenScheduledAt 是 open WFT 的调度事件 ID 与调度时间；WFT started 之后 OpenScheduledAt 为 nil。
	OpenScheduledEventID    int64
	OpenScheduledAt         *time.Time
	StartedScheduledEventID int64
}

// Bound 报告会话是否仍绑定：有 Worker、Run 运行中、执行代数没变、绑定之后没有 WFT 超时或失败。
func (s Session) Bound(v WorkflowTaskView) bool {
	return s.WorkerIdentity != "" && v.Running && s.ExecutionGeneration == v.ExecutionGeneration && s.BoundEventID > v.LastAbandonedEventID
}

// Deadline 返回 open WFT 的 sticky schedule-to-start 期限：会话 Bound，open WFT 在绑定之后调度且尚未 started 时为
// OpenScheduledAt 加 ScheduleToStartTimeout；否则 ok 为 false，这个 WFT 不走 sticky。
func (s Session) Deadline(v WorkflowTaskView) (deadline time.Time, ok bool) {
	if !s.Bound(v) || v.OpenScheduledEventID <= s.BoundEventID || v.OpenScheduledAt == nil || v.StartedScheduledEventID == v.OpenScheduledEventID {
		return time.Time{}, false
	}
	return v.OpenScheduledAt.Add(ScheduleToStartTimeout), true
}

// Routable 报告 open WFT 在 now 是否投给 sticky Worker：有期限（见 Deadline）且未到。
func (s Session) Routable(v WorkflowTaskView, now time.Time) bool {
	deadline, ok := s.Deadline(v)
	return ok && now.Before(deadline)
}

// FallbackDue 报告 open WFT 是否已过 sticky schedule-to-start 期限、需要改投普通队列。
func (s Session) FallbackDue(v WorkflowTaskView, now time.Time) bool {
	deadline, ok := s.Deadline(v)
	return ok && !now.Before(deadline)
}

// Assign 把会话绑定给完成了 boundEventID 那个 WFT 的增量 Worker（对标 Temporal RespondWorkflowTaskCompleted 的
// SetStickyTaskQueue）。原来绑定着另一个 Worker 或 build 时代数加一。
func (s Session) Assign(executionGeneration, boundEventID int64, workerIdentity, workerBuildID string) Session {
	if s.WorkerIdentity != "" && (s.WorkerIdentity != workerIdentity || s.WorkerBuildID != workerBuildID) {
		s.Generation++
	}
	s.WorkerIdentity, s.WorkerBuildID = workerIdentity, workerBuildID
	s.ExecutionGeneration, s.BoundEventID = executionGeneration, boundEventID
	return s
}

// Cleared 结束会话，代数加一（对标 Temporal ClearStickyTaskQueue）。
func (s Session) Cleared() Session {
	s.Generation++
	s.WorkerIdentity, s.WorkerBuildID = "", ""
	s.ExecutionGeneration, s.BoundEventID = 0, 0
	return s
}
