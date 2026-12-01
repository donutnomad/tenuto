package execution

import (
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/sticky"
)

// lockExecutionState 在事务内取 Run 的 execution state 行锁。修改 activity 或 timer state 行的事务先取这把锁再锁
// state 行（README 不变式 2）；MySQL 上同一事务之后的追加复用这次加锁读，不多一条语句。Run 已不存在（retention GC
// 删除）时报告 false，迟到的回调与找不到 state 行时一样不做任何事。
func lockExecutionState(tx ExecutionTx, runID string) (bool, error) {
	if _, err := tx.GetWorkflowExecutionStateForUpdate(runID); err != nil {
		if errors.Is(err, ErrRunNotFound) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// eventTime 返回事件时间的副本，供 state 的时间指针字段使用。
func eventTime(event history.Event) *time.Time {
	at := event.Timestamp
	return &at
}

func cloneStringMap(src map[string]string) map[string]string {
	if src == nil {
		return nil
	}
	dst := make(map[string]string, len(src))
	for key, value := range src {
		dst[key] = value
	}
	return dst
}

// WorkflowExecutionState
// @Setter
type WorkflowExecutionState struct {
	RunID             string         `json:"run_id"`
	NextEventID       int64          `json:"next_event_id"`
	LastEventID       int64          `json:"last_event_id"`
	HistoryEventCount int64          `json:"history_event_count"`
	HistorySizeBytes  int64          `json:"history_size_bytes"`
	Status            history.Status `json:"status"`
	// ClosedAt 是终态事件的时间；Run 未结束时为 nil。
	ClosedAt                 *time.Time             `json:"closed_at,omitempty"`
	SearchAttributes         map[string]string      `json:"search_attributes,omitempty"`
	CurrentWaiting           WaitingState           `json:"current_waiting,omitempty"`
	FailureReason            string                 `json:"failure_reason,omitempty"`
	IsReset                  bool                   `json:"is_reset,omitempty"`
	Blocked                  BlockedInfo            `json:"blocked"`
	OpenWorkflowTaskEventID  int64                  `json:"open_workflow_task_event_id,omitempty"`
	ExecutionGeneration      int64                  `json:"execution_generation"`
	CurrentActivationID      string                 `json:"current_activation_id,omitempty"`
	CurrentActivationAttempt int                    `json:"current_activation_attempt,omitempty"`
	StateVersion             int64                  `json:"state_version"`
	UpdatedAt                time.Time              `json:"updated_at"`
	OpenWaits                map[int64]WaitingState `json:"-"`
	// WorkflowTask 是 WFT 生命周期的投影，见 WorkflowTaskProjection。
	WorkflowTask WorkflowTaskProjection `json:"workflow_task"`
	// HasWorkflowStarted 表示 History 已有 WorkflowStarted 事件。
	HasWorkflowStarted bool `json:"has_workflow_started,omitempty"`
	// CancelRequested 表示 History 已有 WorkflowCancellationRequested 事件。
	CancelRequested bool `json:"cancel_requested,omitempty"`
	// BufferedEventCount 与 BufferedSizeBytes 是 Run 缓冲区（buffered events，见 buffered_events.go）里的事件数与
	// 按最大事件 ID 估算的字节数，准入时计入 History 硬上限。缓冲区只在 Workflow Task started 期间非空。
	BufferedEventCount int64 `json:"buffered_event_count,omitempty"`
	BufferedSizeBytes  int64 `json:"buffered_size_bytes,omitempty"`
	// WorkflowTaskRetryAt 是 blocked 的 Run 重试 WFT 的时刻（到期索引 DueWorkflowTaskRetry）：WFT 失败把 Run 带进 blocked
	// 的事务按当时的退避参数写入（RecordWorkflowTaskFailure，截到毫秒），WFT 生命周期事件与终态清空。为 nil 而 Run blocked
	// 时（上一版本写下的行、或从 History 重建的 state），BlockedRetryAt 按退避参数现算。
	WorkflowTaskRetryAt *time.Time `json:"workflow_task_retry_at,omitempty"`
	patch               WorkflowExecutionStatePatch
}

// WorkflowTaskProjection 记录调度与恢复 WFT 所需的当前事实。
type WorkflowTaskProjection struct {
	// StartedEventID、StartedScheduledEventID 与 StartedProgramVersion 取自最近一次 WorkflowTaskStarted。
	StartedEventID          int64  `json:"started_event_id,omitempty"`
	StartedScheduledEventID int64  `json:"started_scheduled_event_id,omitempty"`
	StartedProgramVersion   string `json:"started_program_version,omitempty"`
	// StartToCloseDeadline 是已 started 且仍 open 的 WFT 的超时时刻，取自 WorkflowTaskStarted 的时间与 TimeoutMs；
	// WFT 关闭时清空。
	StartToCloseDeadline *time.Time `json:"start_to_close_deadline,omitempty"`
	// LastFailedAt 与 LastFailureTraceContext 取自当前连续失败串里最近一次 WorkflowTaskFailed。
	LastFailedAt            *time.Time        `json:"last_failed_at,omitempty"`
	LastFailureTraceContext map[string]string `json:"last_failure_trace_context,omitempty"`
	// ActivationPending 表示有需要 Workflow 处理、还没有被任何已完成的 WFT 看到的事实。
	ActivationPending bool `json:"activation_pending,omitempty"`
	// LastActivationEventID 是最近一个需要 Workflow 处理的事实的事件 ID。WFT 完成时与 Worker 看到的位置
	// （WorkflowTaskCompleted.SeenThroughEventID）比较，得出进行期间是否到达了 Worker 没有看到的事实。
	LastActivationEventID int64 `json:"last_activation_event_id,omitempty"`
	// CloseAttempted 表示最近关闭的 WFT 带着结束 Run 的命令、因 unhandled_events 作废：Run 正在关闭。
	// 下一个 WFT 关闭时清除。
	CloseAttempted bool `json:"close_attempted,omitempty"`
	// OpenScheduledAt 是 open 且尚未 started 的 WFT 的 WorkflowTaskScheduled 时间；WFT started、关闭或 Run 结束时清空。
	// sticky schedule-to-start 期限从它推导（sticky.Session），MySQL 上另存一列供回落扫描按索引选取。
	OpenScheduledAt *time.Time `json:"open_scheduled_at,omitempty"`
	// LastAbandonedEventID 是最近一个 WorkflowTaskTimedOut 或非重做 WorkflowTaskFailed 的事件 ID：在它之前绑定的
	// sticky 会话不再接手后续的 WFT（对标 Temporal 在 WFT 超时与失败时 ClearStickyTaskQueue）。
	LastAbandonedEventID int64 `json:"last_abandoned_event_id,omitempty"`
}

// WorkflowExecutionStateStore 读写 execution state。Run 不存在时各方法返回 ErrRunNotFound。
type WorkflowExecutionStateStore interface {
	GetWorkflowExecutionState(runID string) (*WorkflowExecutionState, error)
	ListWorkflowExecutionStates(runIDs []string) (map[string]*WorkflowExecutionState, error)
}

// StickySessionStore 读写 Run 的 sticky 会话（sticky.Session）。会话与 execution state 存在同一行，但不经
// reducer：只有 WFT 完成事务（ExecutionTx.UpdateStickySession）与回落扫描（ClearStickySession）改写它。Run 不存在时
// 各方法返回 ErrRunNotFound。
type StickySessionStore interface {
	// GetStickySession 返回 Run 的 sticky 会话与同一次读取得到的 execution state。
	GetStickySession(runID string) (sticky.Session, *WorkflowExecutionState, error)
	// ClearStickySession 在 Run 的会话仍是读到的 seen（代数与 BoundEventID 都没变）时清除它（sticky.Session.Cleared），
	// 返回当前代数与是否清除。同一个 Worker 重新绑定不改代数、只改 BoundEventID，所以两项都要比较，扫描不会清掉刚建立的
	// 绑定。不在事务里：MySQL 上是一条带 sticky_generation 与 sticky_bound_event_id 条件的 UPDATE，只锁这一行。
	ClearStickySession(seen sticky.Session) (int64, bool, error)
	// ListStickyFallbackCandidates 返回会话有 Worker、Run 运行中、open WFT 尚未领取且在 scheduledBefore 或之前调度的 Run，
	// 按调度时间升序，limit > 0 时封顶。调用方按 sticky.Session 的谓词复核。
	ListStickyFallbackCandidates(scheduledBefore time.Time, limit int) ([]StickyFallbackCandidate, error)
}

// StickyFallbackCandidate 是回落扫描选出的一个 Run：会话与同一次读取得到的 execution state。
type StickyFallbackCandidate struct {
	Session sticky.Session
	State   *WorkflowExecutionState
}

func NewWorkflowExecutionState(run *Run) *WorkflowExecutionState {
	state := &WorkflowExecutionState{
		RunID:               run.ID,
		NextEventID:         1,
		Status:              run.Status,
		SearchAttributes:    cloneStringMap(run.SearchAttributes),
		ExecutionGeneration: 1,
		OpenWaits:           make(map[int64]WaitingState),
		UpdatedAt:           run.CreatedAt,
	}
	if state.Status == "" {
		state.setStatus(history.StatusRunning)
	}
	return state
}

func CloneWorkflowExecutionState(state *WorkflowExecutionState) *WorkflowExecutionState {
	if state == nil {
		return nil
	}
	clone := *state
	clone.SearchAttributes = cloneStringMap(state.SearchAttributes)
	clone.OpenWaits = make(map[int64]WaitingState, len(state.OpenWaits))
	for id, waiting := range state.OpenWaits {
		clone.OpenWaits[id] = waiting
	}
	if state.Blocked.Since != nil {
		since := *state.Blocked.Since
		clone.Blocked.Since = &since
	}
	clone.WorkflowTask = cloneWorkflowTaskProjection(state.WorkflowTask)
	if state.WorkflowTaskRetryAt != nil {
		retryAt := *state.WorkflowTaskRetryAt
		clone.WorkflowTaskRetryAt = &retryAt
	}
	return &clone
}

func cloneWorkflowTaskProjection(task WorkflowTaskProjection) WorkflowTaskProjection {
	if task.LastFailedAt != nil {
		failedAt := *task.LastFailedAt
		task.LastFailedAt = &failedAt
	}
	if task.StartToCloseDeadline != nil {
		deadline := *task.StartToCloseDeadline
		task.StartToCloseDeadline = &deadline
	}
	if task.OpenScheduledAt != nil {
		scheduledAt := *task.OpenScheduledAt
		task.OpenScheduledAt = &scheduledAt
	}
	task.LastFailureTraceContext = cloneStringMap(task.LastFailureTraceContext)
	return task
}

// SyncFromRun 把本次 Run 更新改过的状态与搜索属性同步到投影，两个存储后端的 UpdateRun 共用。
// 只同步经 setter 改过的字段：Run 对象可能是事务外读到的旧快照，其余字段以投影为准。
// 终态由 History 的终态事件写入后保持不变：持有旧快照的 Run 更新不会把它改回 Running。
func (s *WorkflowExecutionState) SyncFromRun(run *Run, now time.Time) {
	changed := run.ExportPatch()
	if changed.Status.IsPresent() && !history.IsTerminalStatus(s.Status) {
		s.setStatus(run.Status)
	}
	if changed.SearchAttributes.IsPresent() {
		s.setSearchAttributes(cloneStringMap(run.SearchAttributes))
	}
	s.setStateVersion(s.StateVersion + 1)
	s.setUpdatedAt(now)
}

// IsTerminal 报告 Run 是否已有终态。
func (s *WorkflowExecutionState) IsTerminal() bool { return history.IsTerminalStatus(s.Status) }

// BeginActivation 为 scheduledEventID 的 WFT 把 activationID 记为当前激活并累加尝试次数。该 WFT 已关闭、
// 代数已变，或另一个激活正在进行时返回 false，状态不变。WFT 是否仍 open 与写入激活在同一次状态修改里判定：
// 重复投递的 WFT 在另一份完成之后才走到这里时，不会在下一个 WFT 上留下陈旧的激活。
func (s *WorkflowExecutionState) BeginActivation(scheduledEventID, executionGeneration int64, activationID string, now time.Time) bool {
	if !s.WorkflowTaskOpen(scheduledEventID) || s.ExecutionGeneration != executionGeneration {
		return false
	}
	if s.CurrentActivationID != "" && s.CurrentActivationID != activationID {
		return false
	}
	s.setCurrentActivationID(activationID)
	s.setCurrentActivationAttempt(s.CurrentActivationAttempt + 1)
	s.setStateVersion(s.StateVersion + 1)
	s.setUpdatedAt(now)
	return true
}

// WorkflowTaskView 返回判定 sticky 会话所需的 WFT 事实（sticky.Session 的谓词）。
func (s *WorkflowExecutionState) WorkflowTaskView() sticky.WorkflowTaskView {
	return sticky.WorkflowTaskView{
		Running:                 s.Status == history.StatusRunning,
		ExecutionGeneration:     s.ExecutionGeneration,
		LastAbandonedEventID:    s.WorkflowTask.LastAbandonedEventID,
		OpenScheduledEventID:    s.OpenWorkflowTaskEventID,
		OpenScheduledAt:         s.WorkflowTask.OpenScheduledAt,
		StartedScheduledEventID: s.WorkflowTask.StartedScheduledEventID,
	}
}

// WorkflowTaskOpen 报告 scheduledEventID 对应的 WFT 是否已调度且尚未关闭。
func (s *WorkflowExecutionState) WorkflowTaskOpen(scheduledEventID int64) bool {
	return s.OpenWaits[scheduledEventID].Type == WaitingWorkflowTask
}

// CurrentWorkflowTaskScheduledEventID 返回 open WFT 的调度事件 ID；没有 open WFT 时返回最近一次
// 已 started 的 WFT。
func (s *WorkflowExecutionState) CurrentWorkflowTaskScheduledEventID() int64 {
	if s.OpenWorkflowTaskEventID > 0 {
		return s.OpenWorkflowTaskEventID
	}
	return s.WorkflowTask.StartedScheduledEventID
}

// WorkflowTaskProgramVersion 返回 scheduledEventID 对应 WFT 在 started 时选中的 Program 版本。
func (s *WorkflowExecutionState) WorkflowTaskProgramVersion(scheduledEventID int64) string {
	if s.WorkflowTask.StartedScheduledEventID != scheduledEventID {
		return ""
	}
	return s.WorkflowTask.StartedProgramVersion
}

// WorkflowTaskStartedEventID 返回 scheduledEventID 对应 WFT 的 WorkflowTaskStarted 事件 ID；它不是最近一次
// started 的 WFT 时返回 0。
func (s *WorkflowExecutionState) WorkflowTaskStartedEventID(scheduledEventID int64) int64 {
	if s.WorkflowTask.StartedScheduledEventID != scheduledEventID {
		return 0
	}
	return s.WorkflowTask.StartedEventID
}

// UnseenFacts 报告 open WFT 的 Worker 看到 seenThroughEventID 为止之后，是否还落库了需要 Workflow 处理的事实。
func (s *WorkflowExecutionState) UnseenFacts(seenThroughEventID int64) bool {
	return s.WorkflowTask.LastActivationEventID > seenThroughEventID
}

// WorkflowClosing 报告 Run 是否正在关闭：上一个 WFT 带着结束 Run 的命令作废，重做的 WFT 已 started、尚未关闭。
// 这期间新的 Signal 与 Update 以 ErrWorkflowClosing 拒绝，重做的关闭命令不会再被它们作废
// （对标 Temporal 的 IsWorkflowCloseAttempted() && HasStartedWorkflowTask()）。
func (s *WorkflowExecutionState) WorkflowClosing() bool {
	return s.WorkflowTask.CloseAttempted && s.OpenWorkflowTaskEventID != 0 &&
		s.WorkflowTask.StartedScheduledEventID == s.OpenWorkflowTaskEventID
}

// WorkflowTaskTimeoutDeadline 返回已 started 且仍 open 的 WFT 的调度事件 ID 与 start-to-close 超时时刻。
func (s *WorkflowExecutionState) WorkflowTaskTimeoutDeadline() (int64, time.Time, bool) {
	scheduledEventID := s.OpenWorkflowTaskEventID
	if scheduledEventID == 0 || s.WorkflowTask.StartedScheduledEventID != scheduledEventID || s.WorkflowTask.StartToCloseDeadline == nil {
		return 0, time.Time{}, false
	}
	return scheduledEventID, *s.WorkflowTask.StartToCloseDeadline, true
}

// WorkflowTaskTimedOutAt 报告 scheduledEventID 对应的 WFT 在 now 时刻是否已 started、仍 open 且超过 start-to-close 超时。
func (s *WorkflowExecutionState) WorkflowTaskTimedOutAt(scheduledEventID int64, now time.Time) bool {
	id, deadline, ok := s.WorkflowTaskTimeoutDeadline()
	return ok && id == scheduledEventID && !deadline.After(now)
}

// NeedsWorkflowTask 报告 Run 是否有待处理的新事实且没有 open WFT。
func (s *WorkflowExecutionState) NeedsWorkflowTask() bool {
	return s.OpenWorkflowTaskEventID == 0 && s.WorkflowTask.ActivationPending
}

// HadOrHasWorkflowTask 报告 Run 调度过 Workflow Task：现在有 open 的，或有过 started 的。
func (s *WorkflowExecutionState) HadOrHasWorkflowTask() bool {
	return s.OpenWorkflowTaskEventID != 0 || s.WorkflowTask.StartedScheduledEventID != 0
}

// PendingOnWorkflowTaskBackoff 报告重试 Run 仍在等首个 Workflow Task 的退避：RetryBackoff timer 未结束，
// 且 Run 还没有调度过 Workflow Task。对应 Temporal 的 IsWorkflowPendingOnWorkflowTaskBackoff。
func (s *WorkflowExecutionState) PendingOnWorkflowTaskBackoff(timers []*TimerState) bool {
	if s.HadOrHasWorkflowTask() {
		return false
	}
	for _, timer := range timers {
		if timer.Kind == TimerKindEnums.RetryBackoff && !timer.IsTerminal() {
			return true
		}
	}
	return false
}

// BlockedInfo 返回对外展示的 blocked 描述：只有处于 blocked 时才带失败次数与原因。
func (s *WorkflowExecutionState) BlockedInfo() BlockedInfo {
	if !s.Blocked.Blocked {
		return BlockedInfo{}
	}
	return s.Blocked
}

// WorkflowTaskFailureBackoff 返回当前连续失败次数对应的退避时长。
func (s *WorkflowExecutionState) WorkflowTaskFailureBackoff(base, cap time.Duration) time.Duration {
	return WorkflowTaskFailureBackoff(s.Blocked.ConsecutiveFailures, base, cap)
}

// SetWorkflowTaskRetryAt 记下 blocked 的 Run 重试 WFT 的时刻（到期列 workflow_task_retry_at），截到毫秒；nil 清除。只由
// ExecutionTx.SetWorkflowTaskRetryAt 的实现调用；之后的 WFT 生命周期事件与终态清空它。
func (s *WorkflowExecutionState) SetWorkflowTaskRetryAt(retryAt *time.Time) {
	s.setWorkflowTaskRetryAt(dueTimePtr(retryAt))
}

// BlockedRetryAt 返回 blocked 的 Run 重试 Workflow Task 的时刻：持久化的 WorkflowTaskRetryAt；没有时（上一版本写下的行）
// 为最近一次 WorkflowTaskFailed 加当前档位的退避。Run 不在 blocked 时 blocked 为 false。退避到期之前到达的事实只写入
// History，由这次重试一并处理。扫描器按 workflow_task_retry_at 读出的事项与这里用的是同一个值。
func (s *WorkflowExecutionState) BlockedRetryAt(base, cap time.Duration) (retryAt time.Time, blocked bool) {
	if !s.Blocked.Blocked {
		return time.Time{}, false
	}
	if s.WorkflowTaskRetryAt != nil {
		return *s.WorkflowTaskRetryAt, true
	}
	if s.WorkflowTask.LastFailedAt != nil {
		retryAt = *s.WorkflowTask.LastFailedAt
	}
	return retryAt.Add(s.WorkflowTaskFailureBackoff(base, cap)), true
}

func ApplyEventToExecutionState(state *WorkflowExecutionState, event history.Event, eventSize int64) {
	if state.OpenWaits == nil {
		state.OpenWaits = make(map[int64]WaitingState)
	}
	state.setLastEventID(event.ID)
	state.setNextEventID(event.ID + 1)
	state.setHistoryEventCount(state.HistoryEventCount + 1)
	state.setHistorySizeBytes(state.HistorySizeBytes + eventSize)
	state.setStateVersion(state.StateVersion + 1)
	if event.Timestamp.After(state.UpdatedAt) {
		state.setUpdatedAt(event.Timestamp)
	}

	switch {
	case event.WorkflowStarted != nil:
		state.setHasWorkflowStarted(true)
	case event.WorkflowCancellationRequested != nil:
		state.setCancelRequested(true)
	case event.WorkflowCompleted != nil:
		state.setStatus(history.StatusCompleted)
		state.setClosedAt(eventTime(event))
		state.setFailureReason("")
	case event.WorkflowFailed != nil:
		state.setStatus(history.StatusFailed)
		state.setClosedAt(eventTime(event))
		state.setFailureReason(event.WorkflowFailed.Error)
	case event.WorkflowCancelled != nil:
		state.setStatus(history.StatusCancelled)
		state.setClosedAt(eventTime(event))
		state.setFailureReason("")
	case event.WorkflowTerminated != nil:
		state.setStatus(history.StatusTerminated)
		state.setClosedAt(eventTime(event))
		state.setFailureReason(event.WorkflowTerminated.Reason)
	case event.WorkflowContinuedAsNew != nil:
		state.setStatus(history.StatusContinuedAsNew)
		state.setClosedAt(eventTime(event))
	case event.SearchAttributesUpserted != nil:
		if state.SearchAttributes == nil {
			state.SearchAttributes = make(map[string]string)
		}
		for key, value := range event.SearchAttributesUpserted.Attributes {
			if key != "" {
				state.SearchAttributes[key] = fmt.Sprint(value)
			}
		}
		state.setSearchAttributes(state.SearchAttributes)
	case event.ActivityReset != nil:
		invalidateExecutionSession(state)
	}

	applyWaitingEvent(state, event)
	applyBlockedEvent(state, event)
	applyWorkflowTaskEvent(state, event)
	state.setCurrentWaiting(latestWaiting(state.OpenWaits))
}

func applyWaitingEvent(state *WorkflowExecutionState, event history.Event) {
	switch {
	case event.WorkflowTaskScheduled != nil:
		state.setOpenWorkflowTaskEventID(event.ID)
		state.OpenWaits[event.ID] = WaitingState{Type: WaitingWorkflowTask, ScheduledEventID: event.ID}
	case history.IsWorkflowTaskCloseEventType(event.EventType()):
		id := event.FlatScheduledEventID()
		delete(state.OpenWaits, id)
		state.setCurrentActivationID("")
		state.setCurrentActivationAttempt(0)
	case event.ActivityScheduled != nil:
		state.OpenWaits[event.ID] = WaitingState{Type: WaitingActivity, ActivityID: event.ActivityScheduled.ActivityID, ActivityType: event.ActivityScheduled.ActivityType, TaskQueue: event.ActivityScheduled.TaskQueue, ScheduledEventID: event.ID}
	case event.ActivityCompleted != nil:
		delete(state.OpenWaits, event.ActivityCompleted.ScheduledEventID)
	case event.ActivityFailed != nil:
		delete(state.OpenWaits, event.ActivityFailed.ScheduledEventID)
	case event.ActivityCancelled != nil:
		delete(state.OpenWaits, event.ActivityCancelled.ScheduledEventID)
	case event.TimerScheduled != nil:
		state.OpenWaits[event.ID] = WaitingState{Type: WaitingTimer, TimerID: event.TimerScheduled.TimerID, ScheduledEventID: event.ID}
	case event.TimerFired != nil:
		delete(state.OpenWaits, event.TimerFired.ScheduledEventID)
	case event.TimerCancelled != nil:
		delete(state.OpenWaits, event.TimerCancelled.ScheduledEventID)
	case event.ChildWorkflowStarted != nil:
		state.OpenWaits[event.ID] = WaitingState{Type: WaitingChildWorkflow, ChildID: event.ChildWorkflowStarted.ChildID, ChildRunID: event.ChildWorkflowStarted.ChildRunID, ScheduledEventID: event.ID}
	case event.ChildWorkflowCompleted != nil:
		delete(state.OpenWaits, event.ChildWorkflowCompleted.ScheduledEventID)
	case event.ChildWorkflowFailed != nil:
		delete(state.OpenWaits, event.ChildWorkflowFailed.ScheduledEventID)
	case event.ChildWorkflowCancelled != nil:
		delete(state.OpenWaits, event.ChildWorkflowCancelled.ScheduledEventID)
	case event.ChildWorkflowTerminated != nil:
		delete(state.OpenWaits, event.ChildWorkflowTerminated.ScheduledEventID)
	case history.IsWorkflowTerminalEventType(event.EventType()):
		// 结束时仍 open 的 Workflow Task 随 Run 关闭，不再出现在 open WFT 投影里。
		maps.DeleteFunc(state.OpenWaits, func(_ int64, waiting WaitingState) bool { return waiting.Type == WaitingWorkflowTask })
	}
	state.setOpenWaits(state.OpenWaits)
	state.setOpenWorkflowTaskEventID(latestWorkflowTaskWaiting(state.OpenWaits))
}

func applyBlockedEvent(state *WorkflowExecutionState, event history.Event) {
	blocked := state.Blocked
	// WFT 生命周期事件与终态清空重试时刻：失败事务在追加 WorkflowTaskFailed 之后按退避参数重新写入（RecordWorkflowTaskFailure）。
	if state.WorkflowTaskRetryAt != nil && (isWorkflowTaskLifecycleEvent(event.EventType()) || history.IsWorkflowTerminalEventType(event.EventType())) {
		state.setWorkflowTaskRetryAt(nil)
	}
	if history.IsWorkflowTerminalEventType(event.EventType()) {
		// 已结束的 Run 不再调度 Workflow Task，blocked 只描述运行中的 Run。
		state.setBlocked(BlockedInfo{})
		return
	}
	switch event.EventType() {
	case history.EventWorkflowTaskScheduled, history.EventWorkflowTaskStarted:
		blocked.Blocked = false
		state.setBlocked(blocked)
	case history.EventWorkflowTaskCompleted, history.EventWorkflowTaskTimedOut:
		state.setBlocked(BlockedInfo{})
	case history.EventWorkflowTaskFailed:
		failed := event.WorkflowTaskFailed
		if failed.Cause == WorkflowTaskFailedCauseResetWorkflow {
			state.setIsReset(true)
			invalidateExecutionSession(state)
		}
		if isRedoWorkflowTaskFailure(failed.Cause) {
			return
		}
		blocked.Blocked = state.OpenWorkflowTaskEventID == 0
		blocked.ConsecutiveFailures++
		blocked.Cause = failed.Cause
		blocked.Reason = failed.Reason
		if blocked.Since == nil {
			since := event.Timestamp
			blocked.Since = &since
		}
		state.setBlocked(blocked)
	}
}

func applyWorkflowTaskEvent(state *WorkflowExecutionState, event history.Event) {
	task := state.WorkflowTask
	typ := event.EventType()
	// sticky 会话判定所需的两个事实（sticky.Session）：待领取 WFT 的调度时间与最近一次被放弃的 WFT。
	routingChanged := applyWorkflowTaskRoutingFacts(&task, event)
	// 带结束 Run 命令的决策因 unhandled_events 作废时进入正在关闭状态（对标 Temporal 的 workflowCloseAttempted），
	// 其余 WFT 关闭清除它。
	if history.IsWorkflowTaskCloseEventType(typ) {
		task.CloseAttempted = typ == history.EventWorkflowTaskFailed && event.WorkflowTaskFailed.Cause == WorkflowTaskFailedCauseUnhandledEvents
	}
	// 被新事实取代或被恢复关闭的 WFT：待处理的事实仍在，ActivationPending 为 true，也不记失败时间。
	if typ == history.EventWorkflowTaskFailed && isRedoWorkflowTaskFailure(event.WorkflowTaskFailed.Cause) {
		task.ActivationPending = true
		task.StartToCloseDeadline = nil
		state.setWorkflowTask(task)
		return
	}
	switch {
	case isWorkflowActivationEvent(typ):
		task.ActivationPending = true
		task.LastActivationEventID = event.ID
	case typ == history.EventWorkflowTaskCompleted:
		// 完成的 WFT 看到 SeenThroughEventID 为止的事实；进行期间到达的事实仍待处理，由下一个 WFT 看到。
		seen := event.WorkflowTaskCompleted.SeenThroughEventID
		task.ActivationPending = seen > 0 && task.LastActivationEventID > seen
	case typ == history.EventWorkflowTaskTimedOut:
		// 超时的 WFT 没有提交任何决策，Run 仍需要一个 WFT：超时提交之后、下一个 WFT 调度之前的崩溃或写库失败
		// 由 NeedsWorkflowTask 的恢复补上调度。
		task.ActivationPending = true
	case isWorkflowTaskLifecycleEvent(typ):
		task.ActivationPending = false
	default:
		if routingChanged {
			state.setWorkflowTask(task)
		}
		return
	}
	switch typ {
	case history.EventWorkflowTaskStarted:
		task.StartedEventID = event.ID
		task.StartedScheduledEventID = event.WorkflowTaskStarted.ScheduledEventID
		task.StartedProgramVersion = event.WorkflowTaskStarted.ProgramVersion
		task.StartToCloseDeadline = nil
		if timeoutMs := event.WorkflowTaskStarted.TimeoutMs; timeoutMs > 0 {
			deadline := DueTime(event.Timestamp.Add(time.Duration(timeoutMs) * time.Millisecond))
			task.StartToCloseDeadline = &deadline
		}
	case history.EventWorkflowTaskCompleted, history.EventWorkflowTaskTimedOut:
		task.LastFailedAt = nil
		task.LastFailureTraceContext = nil
		task.StartToCloseDeadline = nil
	case history.EventWorkflowTaskFailed:
		failedAt := event.Timestamp
		task.LastFailedAt = &failedAt
		task.LastFailureTraceContext = cloneStringMap(event.WorkflowTaskFailed.TraceContext)
		task.StartToCloseDeadline = nil
	}
	state.setWorkflowTask(task)
}

// applyWorkflowTaskRoutingFacts 折叠 OpenScheduledAt 与 LastAbandonedEventID，报告是否改了 task。
func applyWorkflowTaskRoutingFacts(task *WorkflowTaskProjection, event history.Event) bool {
	typ := event.EventType()
	switch {
	case typ == history.EventWorkflowTaskScheduled:
		scheduledAt := event.Timestamp
		task.OpenScheduledAt = &scheduledAt
	case typ == history.EventWorkflowTaskStarted || history.IsWorkflowTaskCloseEventType(typ) || history.IsWorkflowTerminalEventType(typ):
		if task.OpenScheduledAt == nil && !abandonsWorkflowTask(event) {
			return false
		}
		task.OpenScheduledAt = nil
	default:
		return false
	}
	if abandonsWorkflowTask(event) {
		task.LastAbandonedEventID = event.ID
	}
	return true
}

// abandonsWorkflowTask 报告 event 是否放弃了一个 WFT：超时，或 Worker 的失败（新事实、恢复与 reset 引起的重做不算）。
func abandonsWorkflowTask(event history.Event) bool {
	return event.WorkflowTaskTimedOut != nil || event.WorkflowTaskFailed != nil && !isRedoWorkflowTaskFailure(event.WorkflowTaskFailed.Cause)
}

func invalidateExecutionSession(state *WorkflowExecutionState) {
	state.setExecutionGeneration(state.ExecutionGeneration + 1)
	state.setCurrentActivationID("")
	state.setCurrentActivationAttempt(0)
}

func latestWaiting(open map[int64]WaitingState) WaitingState {
	var latest WaitingState
	for id, waiting := range open {
		if id > latest.ScheduledEventID {
			latest = waiting
		}
	}
	return latest
}

func latestWorkflowTaskWaiting(open map[int64]WaitingState) int64 {
	var latest int64
	for id, waiting := range open {
		if waiting.Type == WaitingWorkflowTask && id > latest {
			latest = id
		}
	}
	return latest
}

func BuildWorkflowExecutionState(run *Run, events []history.Event) (*WorkflowExecutionState, error) {
	state := NewWorkflowExecutionState(run)
	for _, event := range events {
		size, err := history.CanonicalEventSize(event)
		if err != nil {
			return nil, err
		}
		ApplyEventToExecutionState(state, event, size)
	}
	return state, nil
}
