package executionrepo

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/donutnomad/gsql"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/domain/sticky"
	infradb "github.com/donutnomad/tenuto/server/infra/db"
	"gorm.io/gorm"
)

// executionStateProjectionJSON 是 blocked_json 列的内容：BlockedInfo 的字段平铺在顶层，
// 其余是 execution state 里没有独立列的投影字段。
type executionStateProjectionJSON struct {
	execution.BlockedInfo
	WorkflowTask       execution.WorkflowTaskProjection `json:"workflow_task"`
	HasWorkflowStarted bool                             `json:"has_workflow_started,omitempty"`
	CancelRequested    bool                             `json:"cancel_requested,omitempty"`
	// BufferedEventCount 与 BufferedSizeBytes 是 Run 缓冲区（tenuto_buffered_events）的事件数与估算字节数；
	// 缓冲区为空时省略，不准入缓冲的上一版本读到的 JSON 不变。
	BufferedEventCount int64 `json:"buffered_event_count,omitempty"`
	BufferedSizeBytes  int64 `json:"buffered_size_bytes,omitempty"`
}

func executionStateToRow(state *execution.WorkflowExecutionState) (*WorkflowExecutionStatePO, error) {
	searchAttributes, err := json.Marshal(state.SearchAttributes)
	if err != nil {
		return nil, err
	}
	currentWaiting, err := json.Marshal(state.CurrentWaiting)
	if err != nil {
		return nil, err
	}
	openWaits, err := json.Marshal(state.OpenWaits)
	if err != nil {
		return nil, err
	}
	blocked, err := json.Marshal(executionStateProjectionJSON{
		BlockedInfo: state.Blocked, WorkflowTask: state.WorkflowTask,
		HasWorkflowStarted: state.HasWorkflowStarted, CancelRequested: state.CancelRequested,
		BufferedEventCount: state.BufferedEventCount, BufferedSizeBytes: state.BufferedSizeBytes,
	})
	if err != nil {
		return nil, err
	}
	row := new(WorkflowExecutionStatePO).ToPO(state)
	row.SearchAttributesJSON = searchAttributes
	row.CurrentWaitingJSON = currentWaiting
	row.OpenWaitsJSON = openWaits
	row.BlockedJSON = blocked
	row.NeedsWorkflowTask = state.NeedsWorkflowTask()
	row.WorkflowTaskTimeoutAt = workflowTaskTimeoutAt(state)
	return row, nil
}

// workflowTaskTimeoutAt 是到期列 workflow_task_timeout_at 的值：已 started 的 open WFT 的 start-to-close 截止时间，
// 截到毫秒；没有时为 nil。
func workflowTaskTimeoutAt(state *execution.WorkflowExecutionState) *time.Time {
	if _, deadline, ok := state.WorkflowTaskTimeoutDeadline(); ok {
		return truncateMillis(&deadline)
	}
	return nil
}

// dueColumnsStale 报告行里的到期列与 state 是否不一致。不一致只来自不写到期列的上一版本副本（滚动升级期间，或回滚
// 之后再升级）：它关闭了本版本 started 的 WFT、清除了 blocked，却留下旧的到期时间；或者它 started 的 WFT 没有到期列。
// 不改写时，扫描器每轮都会读出这样的行。加锁读到这一行的事务（包括扫描触发的 handler）在提交前把两列改写正确。
// blocked 的行缺 workflow_task_retry_at 不算不一致：持久化层没有退避参数，那样的行由扫描器按 state 现算
// （ListUnindexedDueRunIDs）。
func dueColumnsStale(row *WorkflowExecutionStatePO, state *execution.WorkflowExecutionState) bool {
	timeoutAt := workflowTaskTimeoutAt(state)
	if (row.WorkflowTaskTimeoutAt == nil) != (timeoutAt == nil) ||
		(timeoutAt != nil && !row.WorkflowTaskTimeoutAt.Equal(*timeoutAt)) {
		return true
	}
	return row.WorkflowTaskRetryAt != nil && state.WorkflowTaskRetryAt == nil
}

func executionStateRowToState(row *WorkflowExecutionStatePO) (*execution.WorkflowExecutionState, error) {
	state := &execution.WorkflowExecutionState{
		RunID: row.RunID, NextEventID: row.NextEventID, LastEventID: row.LastEventID,
		HistoryEventCount: row.HistoryEventCount, HistorySizeBytes: row.HistorySizeBytes,
		Status: history.Status(row.Status), ClosedAt: row.ClosedAt, FailureReason: row.FailureReason, IsReset: row.IsReset,
		OpenWorkflowTaskEventID: row.OpenWorkflowTaskEventID, ExecutionGeneration: row.ExecutionGeneration,
		CurrentActivationID: row.CurrentActivationID, CurrentActivationAttempt: row.CurrentActivationAttempt,
		StateVersion: row.StateVersion, UpdatedAt: row.UpdatedAt,
	}
	if len(row.SearchAttributesJSON) > 0 {
		if err := json.Unmarshal(row.SearchAttributesJSON, &state.SearchAttributes); err != nil {
			return nil, err
		}
	}
	if len(row.CurrentWaitingJSON) > 0 {
		if err := json.Unmarshal(row.CurrentWaitingJSON, &state.CurrentWaiting); err != nil {
			return nil, err
		}
	}
	if len(row.OpenWaitsJSON) > 0 {
		if err := json.Unmarshal(row.OpenWaitsJSON, &state.OpenWaits); err != nil {
			return nil, err
		}
	}
	if state.OpenWaits == nil {
		state.OpenWaits = make(map[int64]execution.WaitingState)
	}
	if len(row.BlockedJSON) > 0 {
		var projection executionStateProjectionJSON
		if err := json.Unmarshal(row.BlockedJSON, &projection); err != nil {
			return nil, err
		}
		state.Blocked = projection.BlockedInfo
		state.WorkflowTask = projection.WorkflowTask
		state.HasWorkflowStarted = projection.HasWorkflowStarted
		state.CancelRequested = projection.CancelRequested
		state.BufferedEventCount = projection.BufferedEventCount
		state.BufferedSizeBytes = projection.BufferedSizeBytes
	}
	// 重试时刻只对 blocked 的 Run 有意义；Run 已不在 blocked 而列里还有值，是上一版本副本留下的（见 dueColumnsStale）。
	if state.Blocked.Blocked {
		state.WorkflowTaskRetryAt = row.WorkflowTaskRetryAt
	}
	return state, nil
}

// GetWorkflowExecutionState 返回 Run 的 execution state。状态行与 Run 行在同一事务内写入、一起删除，
// 状态行不存在时返回 ErrRunNotFound。
// 本方法走非事务连接，RunInTx 闭包内读取状态使用事务句柄。
func (s *Repository) GetWorkflowExecutionState(runID string) (*execution.WorkflowExecutionState, error) {
	rows, err := infradb.Find(s.db, gsql.From[WorkflowExecutionStatePO](WorkflowExecutionStateSchema).
		Where(WorkflowExecutionStateSchema.RunID.Eq(runID)))
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("workflow execution state %s: %w", runID, execution.ErrRunNotFound)
	}
	return executionStateRowToState(rows[0])
}

// ListWorkflowExecutionStates 返回 runIDs 中仍存在的 Run 的 execution state。
func (s *Repository) ListWorkflowExecutionStates(runIDs []string) (map[string]*execution.WorkflowExecutionState, error) {
	if len(runIDs) == 0 {
		return map[string]*execution.WorkflowExecutionState{}, nil
	}
	rows, err := infradb.Find(s.db, gsql.From[WorkflowExecutionStatePO](WorkflowExecutionStateSchema).
		Where(WorkflowExecutionStateSchema.RunID.In(runIDs...)))
	if err != nil {
		return nil, err
	}
	result := make(map[string]*execution.WorkflowExecutionState, len(rows))
	for _, row := range rows {
		state, err := executionStateRowToState(row)
		if err != nil {
			return nil, err
		}
		result[state.RunID] = state
	}
	return result, nil
}

// stickySessionOf 读出与 execution state 同一行的 sticky 会话。
func stickySessionOf(row *WorkflowExecutionStatePO) sticky.Session {
	return sticky.Session{
		RunID: row.RunID, WorkerIdentity: row.StickyWorkerIdentity, WorkerBuildID: row.StickyWorkerBuildID,
		Generation: row.StickyGeneration, ExecutionGeneration: row.StickyExecutionGeneration, BoundEventID: row.StickyBoundEventID,
	}
}

// stickySessionColumns 是写会话的列。sticky_expires_at 一并置 NULL：本版本不再写这个期限，滚动升级期间上一版本副本按它
// 扫描回落，留下的旧值不能让它误判。
func stickySessionColumns(session sticky.Session) map[string]any {
	return map[string]any{
		"sticky_worker_identity":      session.WorkerIdentity,
		"sticky_worker_build_id":      session.WorkerBuildID,
		"sticky_generation":           session.Generation,
		"sticky_execution_generation": session.ExecutionGeneration,
		"sticky_bound_event_id":       session.BoundEventID,
		"sticky_expires_at":           nil,
	}
}

// GetStickySession 读一次 execution state 行，返回其中的会话与 execution state。
func (s *Repository) GetStickySession(runID string) (sticky.Session, *execution.WorkflowExecutionState, error) {
	rows, err := infradb.Find(s.db, gsql.From[WorkflowExecutionStatePO](WorkflowExecutionStateSchema).
		Where(WorkflowExecutionStateSchema.RunID.Eq(runID)))
	if err != nil {
		return sticky.Session{}, nil, err
	}
	if len(rows) == 0 {
		return sticky.Session{}, nil, fmt.Errorf("workflow execution state %s: %w", runID, execution.ErrRunNotFound)
	}
	state, err := executionStateRowToState(rows[0])
	if err != nil {
		return sticky.Session{}, nil, err
	}
	return stickySessionOf(rows[0]), state, nil
}

// ClearStickySession 是一条带 sticky_generation = ? AND sticky_bound_event_id = ? 条件的 UPDATE。没有更新到行时再读一次，
// 区分 Run 不存在与会话已变。
func (s *Repository) ClearStickySession(seen sticky.Session) (int64, bool, error) {
	runID := seen.RunID
	cleared := seen.Cleared()
	result := gsql.From[WorkflowExecutionStatePO](WorkflowExecutionStateSchema).
		Where(WorkflowExecutionStateSchema.RunID.Eq(runID),
			WorkflowExecutionStateSchema.StickyGeneration.Eq(seen.Generation),
			WorkflowExecutionStateSchema.StickyBoundEventID.Eq(seen.BoundEventID)).
		Update(s.db, stickySessionColumns(cleared))
	if result.Error != nil {
		return 0, false, result.Error
	}
	if result.RowsAffected > 0 {
		return cleared.Generation, true, nil
	}
	session, _, err := s.GetStickySession(runID)
	if err != nil {
		return 0, false, err
	}
	return session.Generation, false, nil
}

// ListStickyFallbackCandidates 走索引 idx_wf_exec_states_sticky_open_wft (open_workflow_task_scheduled_at, sticky_worker_identity)：
// open_workflow_task_scheduled_at 只在有待领取的 WFT 时非空，范围扫描只经过等待领取超过期限的 WFT，sticky_worker_identity
// 在索引里过滤。已结束的 Run 这一列为 NULL，惰性失效的会话不会因为 Run 结束而堆进扫描范围。
func (s *Repository) ListStickyFallbackCandidates(scheduledBefore time.Time, limit int) ([]execution.StickyFallbackCandidate, error) {
	query := gsql.From[WorkflowExecutionStatePO](WorkflowExecutionStateSchema).
		Where(
			WorkflowExecutionStateSchema.OpenWorkflowTaskScheduledAt.Lte(&scheduledBefore),
			WorkflowExecutionStateSchema.StickyWorkerIdentity.Not(""),
			WorkflowExecutionStateSchema.Status.Eq(string(history.StatusRunning)),
		).
		// 只按索引的第一列排序：顺序直接来自索引，LIMIT 读够即停。
		Order(WorkflowExecutionStateSchema.OpenWorkflowTaskScheduledAt)
	if limit > 0 {
		query = query.Limit(limit)
	}
	rows, err := infradb.Find(s.db, query)
	if err != nil {
		return nil, err
	}
	candidates := make([]execution.StickyFallbackCandidate, 0, len(rows))
	for _, row := range rows {
		state, err := executionStateRowToState(row)
		if err != nil {
			return nil, err
		}
		candidates = append(candidates, execution.StickyFallbackCandidate{Session: stickySessionOf(row), State: state})
	}
	return candidates, nil
}

// SetWorkflowTaskRetryAt 在本事务持有行锁的 state 上记下重试时刻，随 flushStates 写回（workflow_task_retry_at）。
func (t *gormExecutionTx) SetWorkflowTaskRetryAt(runID string, retryAt *time.Time) error {
	state, err := t.lockedState(runID)
	if err != nil {
		return err
	}
	state.SetWorkflowTaskRetryAt(retryAt)
	return nil
}

// GetStickySessionForUpdate 返回本事务持有行锁的那一行里的会话（含本事务的写入）。
func (t *gormExecutionTx) GetStickySessionForUpdate(runID string) (sticky.Session, error) {
	if _, err := t.lockedState(runID); err != nil {
		return sticky.Session{}, err
	}
	return t.sessions[runID].session, nil
}

// UpdateStickySession 记下会话，随 flushStates 与 execution state 的改动一起写成一条 UPDATE。
func (t *gormExecutionTx) UpdateStickySession(session sticky.Session) error {
	if _, err := t.lockedState(session.RunID); err != nil {
		return err
	}
	t.sessions[session.RunID] = &txStickySession{session: session, dirty: true}
	return nil
}

// createExecutionState 写入新 Run 的 execution state 行，sticky 会话取 session。
func createExecutionState(db *gorm.DB, state *execution.WorkflowExecutionState, session sticky.Session) error {
	row, err := executionStateToRow(state)
	if err != nil {
		return err
	}
	row.StickyGeneration = session.Generation
	if err := db.Create(row).Error; err != nil {
		return err
	}
	state.ClearPatch()
	return nil
}

// updateExecutionState 把 state 经 setter 改过的字段写回，没有改动时不写库；搜索属性改过时同时改写 tenuto_run_search_attributes。
// blocked_json 由六个投影字段合成，其中任何一个改过就重写这一列；needs_workflow_task 与 workflow_task_timeout_at 随 WFT
// 状态与 open WFT 重算，open_workflow_task_scheduled_at 随 WFT 投影重写；staleDue 时（见 dueColumnsStale）两个到期列
// 都按 state 改写。
func updateExecutionState(db *gorm.DB, state *execution.WorkflowExecutionState, storedAttributes map[string]string, session *txStickySession, staleDue bool) error {
	row, err := executionStateToRow(state)
	if err != nil {
		return err
	}
	changed := state.ExportPatch()
	patch := new(WorkflowExecutionStatePO).ToPatch(state)
	if changed.SearchAttributes.IsPresent() {
		patch["search_attributes_json"] = row.SearchAttributesJSON
	}
	if changed.CurrentWaiting.IsPresent() {
		patch["current_waiting_json"] = row.CurrentWaitingJSON
	}
	if changed.OpenWaits.IsPresent() {
		patch["open_waits_json"] = row.OpenWaitsJSON
	}
	if changed.Blocked.IsPresent() || changed.WorkflowTask.IsPresent() || changed.HasWorkflowStarted.IsPresent() || changed.CancelRequested.IsPresent() ||
		changed.BufferedEventCount.IsPresent() || changed.BufferedSizeBytes.IsPresent() {
		patch["blocked_json"] = row.BlockedJSON
	}
	if changed.WorkflowTask.IsPresent() || changed.OpenWorkflowTaskEventID.IsPresent() {
		patch["needs_workflow_task"] = row.NeedsWorkflowTask
	}
	if changed.WorkflowTask.IsPresent() || changed.OpenWorkflowTaskEventID.IsPresent() || staleDue {
		patch["workflow_task_timeout_at"] = row.WorkflowTaskTimeoutAt
	}
	if staleDue {
		patch["workflow_task_retry_at"] = row.WorkflowTaskRetryAt
	}
	if changed.WorkflowTask.IsPresent() {
		patch["open_workflow_task_scheduled_at"] = row.OpenWorkflowTaskScheduledAt
	}
	if session != nil && session.dirty {
		maps.Copy(patch, stickySessionColumns(session.session))
	}
	if len(patch) == 0 {
		return nil
	}
	if err := gsql.From[WorkflowExecutionStatePO](WorkflowExecutionStateSchema).
		Where(WorkflowExecutionStateSchema.RunID.Eq(state.RunID)).
		Update(db, patch).Error; err != nil {
		return err
	}
	// 搜索属性的索引行与投影同事务改写。
	if changed.SearchAttributes.IsPresent() {
		if err := updateRunSearchAttributes(db, state.RunID, storedAttributes, state.SearchAttributes); err != nil {
			return err
		}
	}
	state.ClearPatch()
	if session != nil {
		session.dirty = false
	}
	return nil
}

// lockedState 返回本事务持有行锁的 execution state。每个 Run 在一个事务里只加锁读一次：之后的追加与更新都改这一份，
// 事务提交前由 flushStates 一次写回改过的列。状态行不存在说明 Run 已被 retention GC 删除或从未创建，返回
// ErrRunNotFound，迟到的回调因此不会写出孤儿行。
//
// 写回推迟到提交前不改变其它事务看到的结果：行锁从第一次读取一直持有到提交，提交之前的写入本来就只有本事务可见。
// 本事务里读这一行一律经过这里，不直接查询表。
func (t *gormExecutionTx) lockedState(runID string) (*execution.WorkflowExecutionState, error) {
	if state, ok := t.states[runID]; ok {
		return state, nil
	}
	rows, err := infradb.Find(t.db, gsql.From[WorkflowExecutionStatePO](WorkflowExecutionStateSchema).
		Where(WorkflowExecutionStateSchema.RunID.Eq(runID)).
		ForUpdate())
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("workflow execution state %s: %w", runID, execution.ErrRunNotFound)
	}
	if err := t.locks.StateRow(runID); err != nil {
		return nil, err
	}
	state, err := executionStateRowToState(rows[0])
	if err != nil {
		return nil, err
	}
	t.keepState(state, stickySessionOf(rows[0]))
	if dueColumnsStale(rows[0], state) {
		t.staleDueColumns[runID] = true
	}
	return state, nil
}

// txStickySession 是本事务持有行锁的那一行里的 sticky 会话；dirty 表示本事务改过它。
type txStickySession struct {
	session sticky.Session
	dirty   bool
}

// keepState 记下本事务持有行锁的 state 与同一行里的 sticky 会话，CreateRun 新建的 state 同样记在这里。
func (t *gormExecutionTx) keepState(state *execution.WorkflowExecutionState, session sticky.Session) {
	if t.states == nil {
		t.states = make(map[string]*execution.WorkflowExecutionState)
		t.storedAttributes = make(map[string]map[string]string)
		t.sessions = make(map[string]*txStickySession)
		t.staleDueColumns = make(map[string]bool)
	}
	t.states[state.RunID] = state
	t.sessions[state.RunID] = &txStickySession{session: session}
	// 投影会原地改 SearchAttributes，留一份副本作为 tenuto_run_search_attributes 现有行的依据。
	t.storedAttributes[state.RunID] = maps.Clone(state.SearchAttributes)
}

// flushStates 把本事务改过的 execution state 各写回一次（每个 Run 一条 UPDATE，没有改动的不写），在提交前调用。
// 行锁都已持有，写回顺序不影响加锁顺序。
func (t *gormExecutionTx) flushStates() error {
	for _, runID := range slices.Sorted(maps.Keys(t.states)) {
		if err := updateExecutionState(t.db, t.states[runID], t.storedAttributes[runID], t.sessions[runID], t.staleDueColumns[runID]); err != nil {
			return err
		}
		delete(t.staleDueColumns, runID)
	}
	return nil
}

// appendEvent 在本事务持有行锁的 execution state 上追加一个事件：经事实准入（execution.AdmitFact）写进缓冲区，或插入
// 事件行并把事件投影到 state（随 flushStates 写回）。写入 History 时终态事件之前先 flush 缓冲区，WFT 关闭事件之后随即
// flush（deferFlush 时由 appendWorkflowTaskCompleted 在命令事件之后 flush）。
func (t *gormExecutionTx) appendEvent(runID, treeID, branchID string, event history.Event, dedupeKey *string) (int64, bool, error) {
	state, err := t.lockedState(runID)
	if err != nil {
		return 0, false, err
	}
	// 终态之后只认已记录过的去重事件（重复的终态写入等），其余追加拒绝。
	if state.IsTerminal() {
		if dedupeKey != nil {
			if id, found, err := findDedupedEventID(t.db, branchID, *dedupeKey); err != nil || found {
				return id, false, err
			}
		}
		return 0, false, execution.RunClosedError(runID, event)
	}
	// 两个后端的写入顺序相同：没有时间的事件取仓储时钟的当前时刻，归一化失败载荷，带上 ID，编码成 JSON。
	// 存下的就是这份 JSON，event_size_bytes 与历史限额记账用的是它的长度，读回的事件与它一一对应。
	event, err = execution.NormalizeEventFailures(execution.StampEvent(event, t.store.clock.Now()))
	if err != nil {
		return 0, false, err
	}
	admission, err := execution.AdmitFact(state, event)
	if err != nil {
		return 0, false, err
	}
	if admission == execution.FactToBuffer {
		return t.bufferEvent(state, branchID, event, dedupeKey)
	}
	typ := event.EventType()
	// 写 History 的去重同样覆盖缓冲区：同一事实已在缓冲区里时不再写一份。
	if dedupeKey != nil {
		if found, err := t.bufferedDedupe(state, *dedupeKey); err != nil || found {
			return execution.BufferedEventID, false, err
		}
	}
	if history.IsWorkflowTerminalEventType(typ) {
		if err := t.flushBuffered(state, treeID, branchID); err != nil {
			return 0, false, err
		}
	}
	id, inserted, err := t.insertEvent(state, treeID, branchID, event, dedupeKey, true)
	if err != nil || !inserted {
		return id, inserted, err
	}
	if history.IsWorkflowTaskCloseEventType(typ) && !t.deferFlush {
		if err := t.flushBuffered(state, treeID, branchID); err != nil {
			return 0, false, err
		}
	}
	return id, true, nil
}

// checkHistoryBudget 按「已提交 + 缓冲区 + 本条」检查 History 上限：缓冲事件在准入时计入，flush 时不再检查。
func (t *gormExecutionTx) checkHistoryBudget(state *execution.WorkflowExecutionState, size int64, serverClose bool) error {
	metrics := history.HistoryMetrics{
		EventCount: state.HistoryEventCount + state.BufferedEventCount,
		SizeBytes:  state.HistorySizeBytes + state.BufferedSizeBytes,
	}
	return history.CheckHistoryBudget(state.RunID, metrics, []int64{size}, t.store.historyLimits, serverClose)
}

// insertEvent 以 state.NextEventID 插入一条已准入 History 的事件，把它投影到 state；checkBudget 为 false 时不检查
// History 上限（flush 的缓冲事件已在准入时计入）。撞去重键时返回已有事件的 ID 与 inserted=false。
func (t *gormExecutionTx) insertEvent(state *execution.WorkflowExecutionState, treeID, branchID string, event history.Event, dedupeKey *string, checkBudget bool) (int64, bool, error) {
	s, db, runID := t.store, t.db, state.RunID
	event.ID = state.NextEventID
	eventJSON, err := history.CanonicalEventJSON(event)
	if err != nil {
		return 0, false, err
	}
	size := int64(len(eventJSON))
	if checkBudget {
		if err := t.checkHistoryBudget(state, size, history.UsesReservedHistoryCloseBudget(event)); err != nil {
			return 0, false, err
		}
	}
	row := eventToRow(runID, treeID, branchID, event, eventJSON, dedupeKey)
	// 撞唯一键时不写入，下面按 RowsAffected 判断 dedupe 是否命中。
	result := db.Clauses(onDuplicateKeyNoop("id")).Create(row)
	if result.Error != nil {
		return 0, false, result.Error
	}
	if result.RowsAffected == 0 {
		// node_id 取自持有行锁的 execution state，(branch_id, node_id) 不会重复；没有写入说明 dedupe 命中。
		if dedupeKey == nil {
			return 0, false, fmt.Errorf("append event %s/%d: node already exists", branchID, event.ID)
		}
		id, err := dedupedEventID(db, branchID, *dedupeKey)
		return id, false, err
	}
	execution.ApplyEventToExecutionState(state, event, size)
	// retention GC 投递点。三个约束缺一不可：
	//
	//  1. **必须在这里，不能在 execution.ApplyEventToExecutionState 内**：那是个纯内存函数
	//     （没有 tx 句柄可用），且位于 BuildWorkflowExecutionState 的**重放路径**上被反复
	//     调用。在那里投递会给已经删掉的 run 凭空复活删除任务。
	//  2. **必须门控在真正新插入之后**：上面 result.RowsAffected == 0 的分支已提前 return，
	//     走到这里即 inserted == true。重放/幂等重放走不到这里，天然不重排。
	//  3. **必须在事务内**：appendEvent 只在 gormExecutionTx 的事务里执行，
	//     故投递失败会让终态事件一起回滚。反之若在事务外投递，就存在「关闭成功但任务
	//     没排上」的窗口，那棵 tree 永久泄漏。
	if s.retention.enabled() && isTerminalEvent(event) {
		namespace, err := runNamespace(db, runID)
		if err != nil {
			return 0, false, err
		}
		if err := enqueueDeletionTask(db, treeID, namespace, s.retention.fireAt(event.Timestamp), s.clock.Now()); err != nil {
			return 0, false, fmt.Errorf("enqueue deletion task for tree %s: %w", treeID, err)
		}
	}
	return event.ID, true, nil
}

// runNamespace 读取 run 的 namespace，供 deletion task 记录归属。查不到时回落到默认
// namespace：namespace 只是运维可读字段，不参与删除逻辑的正确性。
func runNamespace(db *gorm.DB, runID string) (string, error) {
	row, err := gsql.SelectG[RunPO](RunSchema.Namespace).
		From(RunSchema).
		Where(RunSchema.ID.Eq(runID)).Take(db)
	if err := runRowError(runID, row, err); err != nil {
		return "", err
	}
	return row.Namespace, nil
}

// GetEventIDByDedupeKey 先加锁查 branch 上的 History，再查 Run 的缓冲区（返回 BufferedEventID）。缓冲区是否为空看持有
// 行锁的 state，为空时不读缓冲表；Run 不存在时报告没有找到。
func (t *gormExecutionTx) GetEventIDByDedupeKey(runID, branchID, dedupeKey string) (int64, bool, error) {
	if id, found, err := findDedupedEventID(t.db, branchID, dedupeKey); err != nil || found {
		return id, found, err
	}
	state, err := t.lockedState(runID)
	if errors.Is(err, execution.ErrRunNotFound) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	found, err := t.bufferedDedupe(state, dedupeKey)
	if err != nil || !found {
		return 0, false, err
	}
	return execution.BufferedEventID, true, nil
}

// ListEventsAfter 按 node_id 逐个加锁读取 Run 自己 branch 上 (afterEventID, LastEventID] 的事件：LastEventID 取自持有行锁的
// state，唯一索引 (branch_id, node_id) 上的等值加锁读只锁这些行、不锁间隙，读到的是最新提交的行（含本事务写入的）。
func (t *gormExecutionTx) ListEventsAfter(runID, branchID string, afterEventID int64) ([]history.Event, error) {
	state, err := t.lockedState(runID)
	if err != nil || state.LastEventID <= afterEventID {
		return nil, err
	}
	nodeIDs := make([]int64, 0, state.LastEventID-afterEventID)
	for id := afterEventID + 1; id <= state.LastEventID; id++ {
		nodeIDs = append(nodeIDs, id)
	}
	rows, err := infradb.Find(t.db, gsql.From[EventPO](EventSchema).
		Where(EventSchema.BranchID.Eq(branchID), EventSchema.NodeID.In(nodeIDs...)).
		Order(EventSchema.NodeID).
		ForUpdate())
	if err != nil {
		return nil, err
	}
	events := make([]history.Event, 0, len(rows))
	for _, row := range rows {
		event, err := rowToEvent(row)
		if err != nil {
			return nil, err
		}
		events = append(events, *event)
	}
	return events, nil
}

// dedupedEventID 返回 branch 上已有的同 dedupe key 事件的 node_id。加锁读取最新已提交的行，
// 不受事务较早建立的一致性读快照影响。
func dedupedEventID(db *gorm.DB, branchID, dedupeKey string) (int64, error) {
	id, found, err := findDedupedEventID(db, branchID, dedupeKey)
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, fmt.Errorf("append event %s: dedupe key %q conflicted but no event holds it", branchID, dedupeKey)
	}
	return id, nil
}

// findDedupedEventID 加锁读取 branch 上持有 dedupeKey 的事件的 node_id，found=false 表示没有这样的事件。
func findDedupedEventID(db *gorm.DB, branchID, dedupeKey string) (int64, bool, error) {
	existing, err := gsql.From[EventPO](EventSchema).
		Where(
			EventSchema.BranchID.Eq(branchID),
			EventSchema.DedupeKey.Eq(&dedupeKey),
		).ForUpdate().Take(db)
	if err != nil || existing == nil {
		return 0, false, err
	}
	return existing.NodeID, true, nil
}
