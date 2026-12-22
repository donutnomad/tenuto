package memory

import (
	"cmp"
	"crypto/rand"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/clock"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/domain/sticky"
	"github.com/donutnomad/tenuto/server/infra/systemclock"
)

var _ execution.ExecutionManager = (*ExecutionManager)(nil)
var _ execution.HistoryBranchStore = (*ExecutionManager)(nil)

// ExecutionManager 用单一把锁 txMu 串行化所有写，使 RunInTx 内的 history + state
// 写在单个临界区内完成；fn 返回 error 时丢弃临时缓冲（两阶段提交），保证原子回滚。
//
// 锁层级：txMu 是最内层资源；底层 EventStore / RunStore / ActivityStateStore /
// TimerStateStore / ChildWorkflowStateStore 各自的锁在 txMu 持有期间被获取
// （顺序固定：先 events 再 states），不与 Server 的 keyedMu/mu 交叉。
type ExecutionManager struct {
	*EventStore
	*RunStore
	*ActivityStateStore
	*TimerStateStore
	*ChildWorkflowStateStore
	*WorkflowExecutionStateStore

	txMu sync.Mutex
	// runTasks 是已提交的投递意图（outbox），由 txMu 保护：事务在 commit 时写入，RunTaskStore 的方法取 txMu 读写。
	runTasks map[execution.RunTaskKey]*execution.RunTask
	// buffered 是已提交的 Run 缓冲区（buffered events），由 txMu 保护：事务在 commit 时写入。
	buffered map[string][]bufferedEvent
	// externalUpdateRuns 是已提交的外部 Update 操作记录（request_id → 接受它的 Run），由 txMu 保护：事务在 commit 时写入。
	externalUpdateRuns map[string]string
	// schedules 是与这个存储配套的 Schedule 仓储：启动事务把 Schedule 启动记录写进它（RecordScheduleStart）。
	schedules       *ScheduleRepository
	historyTokenKey []byte
	historyLimits   history.HistoryLimits
	// clock 是存储的时间来源：事件时间、execution state 的时间字段与分页令牌有效期都取自它。
	clock clock.Clock
}

// NewExecutionManager 以缺省的 History 上限构造内存存储。
func NewExecutionManager() *ExecutionManager {
	return newExecutionManager(history.DefaultHistoryLimits())
}

func NewExecutionManagerWithHistoryLimits(limits history.HistoryLimits) (*ExecutionManager, error) {
	if err := limits.Validate(); err != nil {
		return nil, fmt.Errorf("memory workflow history limits: %w", err)
	}
	return newExecutionManager(limits), nil
}

func newExecutionManager(limits history.HistoryLimits) *ExecutionManager {
	executionStates := NewWorkflowExecutionStateStore()
	// crypto/rand.Read 不返回错误：随机源不可用时它直接终止进程。
	tokenKey := make([]byte, 32)
	_, _ = rand.Read(tokenKey)
	return &ExecutionManager{
		schedules:                   NewScheduleRepository(),
		EventStore:                  NewEventStore(),
		RunStore:                    NewRunStore(),
		ActivityStateStore:          NewActivityStateStore(),
		TimerStateStore:             NewTimerStateStore(),
		ChildWorkflowStateStore:     NewChildWorkflowStateStore(),
		WorkflowExecutionStateStore: executionStates,
		runTasks:                    make(map[execution.RunTaskKey]*execution.RunTask),
		buffered:                    make(map[string][]bufferedEvent),
		externalUpdateRuns:          make(map[string]string),
		historyTokenKey:             tokenKey,
		historyLimits:               limits,
		clock:                       systemclock.Clock{},
	}
}

// WithClock 让存储从 clk 取时间并返回存储本身，须在首次使用前调用；默认是系统时钟。
// 与 Server 共用一个存储时传入 Server 的时钟。
func (m *ExecutionManager) WithClock(clk clock.Clock) *ExecutionManager {
	m.clock = clk
	m.WorkflowExecutionStateStore.clock = clk
	return m
}

// List 用 execution state 投影的搜索属性与 blocked 过滤，与 gorm 后端读同一份投影。
func (m *ExecutionManager) List(filter execution.StoreListFilter) (execution.StoreListResult, error) {
	return m.RunStore.list(filter, func(run *execution.Run) (map[string]string, bool, bool) {
		state, err := m.WorkflowExecutionStateStore.GetWorkflowExecutionState(run.ID)
		if err != nil {
			return nil, false, false
		}
		return state.SearchAttributes, state.Blocked.Blocked, true
	})
}

// ListRecoveryRunIDs 按与 gorm 后端相同的条件选出恢复候选 Run（见 execution.Store）。
func (m *ExecutionManager) ListRecoveryRunIDs() ([]string, error) {
	candidates := map[string]bool{}
	m.ActivityStateStore.mu.RLock()
	for runID, activities := range m.ActivityStateStore.states {
		for _, activity := range activities {
			if activity.IsScheduled() {
				candidates[runID] = true
			}
		}
	}
	m.ActivityStateStore.mu.RUnlock()
	m.WorkflowExecutionStateStore.mu.RLock()
	for runID, state := range m.WorkflowExecutionStateStore.states {
		if state.OpenWorkflowTaskEventID > 0 || state.NeedsWorkflowTask() {
			candidates[runID] = true
		}
	}
	m.WorkflowExecutionStateStore.mu.RUnlock()

	m.RunStore.mu.RLock()
	defer m.RunStore.mu.RUnlock()
	var runIDs []string
	for runID := range candidates {
		if run := m.RunStore.runs[runID]; run != nil && run.Status == history.StatusRunning {
			runIDs = append(runIDs, runID)
		}
	}
	slices.Sort(runIDs)
	return runIDs, nil
}

// ListDueItems 按与 gorm 后端相同的条件列出到期事项（见 execution.DueItemStore）：到期列的值由 state 现算（WFT 超时取
// WorkflowTaskTimeoutDeadline，Activity 取 ActivityTimeoutAt），与 MySQL 后端写入到期列的投影相同。
func (m *ExecutionManager) ListDueItems(dueBefore time.Time, limit int) ([]execution.DueItem, error) {
	var items []execution.DueItem
	add := func(byKind []execution.DueItem) {
		slices.SortStableFunc(byKind, func(a, b execution.DueItem) int { return a.Deadline.Compare(b.Deadline) })
		if limit > 0 && len(byKind) > limit {
			byKind = byKind[:limit]
		}
		items = append(items, byKind...)
	}
	due := func(deadline time.Time) bool { return !deadline.After(dueBefore) }

	var execTimeouts, runTimeouts []execution.DueItem
	m.RunStore.mu.RLock()
	for runID, run := range m.RunStore.runs {
		if run.Status != history.StatusRunning {
			continue
		}
		if run.DeadlineAt != nil && due(*run.DeadlineAt) {
			execTimeouts = append(execTimeouts, execution.DueItem{Kind: execution.DueRunExecutionTimeout, RunID: runID, Deadline: *run.DeadlineAt})
		}
		if run.RunDeadlineAt != nil && due(*run.RunDeadlineAt) {
			runTimeouts = append(runTimeouts, execution.DueItem{Kind: execution.DueRunTimeout, RunID: runID, Deadline: *run.RunDeadlineAt})
		}
	}
	m.RunStore.mu.RUnlock()
	add(execTimeouts)
	add(runTimeouts)

	var timers []execution.DueItem
	m.TimerStateStore.mu.RLock()
	for runID, states := range m.TimerStateStore.states {
		for _, timer := range states {
			if timer.IsScheduled() && due(timer.Deadline) {
				timers = append(timers, execution.DueItem{Kind: execution.DueTimer, RunID: runID, ScheduledEventID: timer.ScheduledEventID, Deadline: timer.Deadline})
			}
		}
	}
	m.TimerStateStore.mu.RUnlock()
	add(timers)

	var scheduled, started []execution.DueItem
	m.ActivityStateStore.mu.RLock()
	for runID, states := range m.ActivityStateStore.states {
		for _, activity := range states {
			timeoutAt := execution.ActivityTimeoutAt(activity)
			if timeoutAt == nil || !due(*timeoutAt) {
				continue
			}
			item := execution.DueItem{Kind: execution.DueActivityTimeout, RunID: runID, ScheduledEventID: activity.ScheduledEventID, Deadline: *timeoutAt}
			switch {
			case activity.IsScheduled():
				scheduled = append(scheduled, item)
			case activity.IsStarted():
				started = append(started, item)
			}
		}
	}
	m.ActivityStateStore.mu.RUnlock()
	add(scheduled)
	add(started)

	var wftTimeouts, wftRetries, stickyFallbacks []execution.DueItem
	m.WorkflowExecutionStateStore.mu.RLock()
	for runID, state := range m.WorkflowExecutionStateStore.states {
		if scheduledEventID, deadline, ok := state.WorkflowTaskTimeoutDeadline(); ok && due(deadline) {
			wftTimeouts = append(wftTimeouts, execution.DueItem{Kind: execution.DueWorkflowTaskTimeout, RunID: runID, ScheduledEventID: scheduledEventID, Deadline: deadline})
		}
		if state.Blocked.Blocked && state.WorkflowTaskRetryAt != nil && due(*state.WorkflowTaskRetryAt) {
			wftRetries = append(wftRetries, execution.DueItem{Kind: execution.DueWorkflowTaskRetry, RunID: runID, Deadline: *state.WorkflowTaskRetryAt})
		}
		// sticky 回落与 MySQL 的那一段相同：会话有 Worker、open WFT 尚未领取，期限从调度时间推导，不看会话是否仍 Bound。
		if scheduledAt := state.WorkflowTask.OpenScheduledAt; scheduledAt != nil && m.WorkflowExecutionStateStore.sessionLocked(runID).WorkerIdentity != "" {
			if deadline := scheduledAt.Add(sticky.ScheduleToStartTimeout); due(deadline) {
				stickyFallbacks = append(stickyFallbacks, execution.DueItem{Kind: execution.DueStickyFallback, RunID: runID, ScheduledEventID: state.OpenWorkflowTaskEventID, Deadline: deadline})
			}
		}
	}
	m.WorkflowExecutionStateStore.mu.RUnlock()
	add(wftTimeouts)
	add(wftRetries)
	add(stickyFallbacks)

	slices.SortStableFunc(items, func(a, b execution.DueItem) int { return a.Deadline.Compare(b.Deadline) })
	return items, nil
}

func (m *ExecutionManager) Append(runID, treeID, branchID string, event history.Event) (int64, error) {
	var eventID int64
	err := m.runInTx(false, func(tx execution.ExecutionTx) error {
		id, err := tx.Append(runID, treeID, branchID, event)
		eventID = id
		return err
	})
	return eventID, err
}

func (m *ExecutionManager) AppendIdempotent(runID, treeID, branchID string, event history.Event) (int64, bool, error) {
	var eventID int64
	var inserted bool
	err := m.runInTx(false, func(tx execution.ExecutionTx) error {
		id, ok, err := tx.AppendIdempotent(runID, treeID, branchID, event)
		eventID, inserted = id, ok
		return err
	})
	return eventID, inserted, err
}

func (m *ExecutionManager) AppendWorkflowTaskCompletedWithEvents(runID, treeID, branchID string, closeEvent history.Event, commandEvents []history.Event) (execution.WorkflowTaskCompletionResult, error) {
	var result execution.WorkflowTaskCompletionResult
	err := m.runInTx(false, func(tx execution.ExecutionTx) error {
		var err error
		result, err = tx.AppendWorkflowTaskCompleted(runID, treeID, branchID, closeEvent, commandEvents)
		return err
	})
	return result, err
}

// AppendWorkflowTaskScheduled 在一个事务里调用 memExecutionTx.AppendWorkflowTaskScheduled。
func (m *ExecutionManager) AppendWorkflowTaskScheduled(runID, treeID, branchID string, event history.Event) (int64, bool, error) {
	var eventID int64
	var inserted bool
	err := m.runInTx(false, func(tx execution.ExecutionTx) error {
		var err error
		eventID, inserted, err = tx.AppendWorkflowTaskScheduled(runID, treeID, branchID, event)
		return err
	})
	return eventID, inserted, err
}

func (m *ExecutionManager) AppendWorkflowTaskClosed(runID, treeID, branchID string, event history.Event) (int64, bool, error) {
	var eventID int64
	var inserted bool
	err := m.runInTx(false, func(tx execution.ExecutionTx) error {
		id, ok, err := tx.AppendWorkflowTaskClosed(runID, treeID, branchID, event)
		eventID, inserted = id, ok
		return err
	})
	return eventID, inserted, err
}

// requireRun 与 gorm 后端的 executionStateForUpdate 对齐：run 不存在时 append 返回
// ErrRunNotFound，不为它写出事件与 execution state。
func requireRun(runs *RunStore, runID string) error {
	if _, ok := runs.snapshot(runID); !ok {
		return runNotFound(runID)
	}
	return nil
}

func runNotFound(runID string) error {
	return fmt.Errorf("workflow execution state %s: %w", runID, execution.ErrRunNotFound)
}

func (m *ExecutionManager) GetEventsRange(runID string, afterExclusive, throughInclusive int64) ([]history.Event, error) {
	return m.EventStore.getEventsRange(runID, afterExclusive, throughInclusive), nil
}

// GetEventsByDedupeKeys 先查 History，再查 Run 的缓冲区（缓冲中的事件 ID 为 0，排在 History 事件之后）。
func (m *ExecutionManager) GetEventsByDedupeKeys(runID string, keys []string) ([]history.Event, error) {
	m.txMu.Lock()
	defer m.txMu.Unlock()
	return append(m.EventStore.eventsByDedupeKeys(runID, keys), m.bufferedEventsByDedupeKeys(runID, keys)...), nil
}

// GetEventIDByDedupeKey 先查 Run 自己 branch 上的 History，再查 Run 的缓冲区；缓冲中的事件 ID 为 0。
func (m *ExecutionManager) GetEventIDByDedupeKey(runID, branchID, dedupeKey string) (int64, bool, error) {
	m.txMu.Lock()
	defer m.txMu.Unlock()
	if id, found := m.EventStore.findDedupe(runID, dedupeKey); found {
		return id, true, nil
	}
	return 0, len(m.bufferedEventsByDedupeKeys(runID, []string{dedupeKey})) > 0, nil
}

func (m *ExecutionManager) GetEventPage(request execution.HistoryPageRequest) (execution.HistoryPage, error) {
	request, err := execution.NormalizeHistoryPageRequest(request)
	if err != nil {
		return execution.HistoryPage{}, err
	}
	fingerprint := execution.HistoryBranchFingerprint(nil, request.RunID)
	snapshotMax, cursorID := int64(0), int64(0)
	var count, size int64
	if request.PageToken != "" {
		cursor, err := execution.DecodeHistoryPageToken(m.historyTokenKey, request.PageToken, m.clock.Now())
		if err != nil {
			return execution.HistoryPage{}, err
		}
		if cursor.RunID != request.RunID || cursor.Direction != request.Direction || cursor.BranchFingerprint != fingerprint || len(cursor.SnapshotUpperBounds) != 1 {
			return execution.HistoryPage{}, execution.ErrInvalidHistoryPageToken
		}
		snapshotMax, cursorID = cursor.SnapshotUpperBounds[0], cursor.NodeID
		count, size = cursor.HistoryEventCount, cursor.HistorySizeBytes
	}
	pageEvents, snapshotMax := m.EventStore.getEventWindow(request.RunID, snapshotMax, cursorID, request.Direction, request.PageSize+1)
	// 快照的事件数与字节数在首页按快照上界计算，后续页沿用分页令牌里的值，与 gorm 后端一致。
	if request.PageToken == "" {
		if count, size, err = m.snapshotMetrics(request.RunID, snapshotMax); err != nil {
			return execution.HistoryPage{}, err
		}
	}
	var nextToken string
	if len(pageEvents) > request.PageSize {
		pageEvents = pageEvents[:request.PageSize]
		now := m.clock.Now()
		nextToken, err = execution.EncodeHistoryPageToken(m.historyTokenKey, execution.HistoryPageCursor{
			Version: 1, RunID: request.RunID, BranchFingerprint: fingerprint, Direction: request.Direction,
			RangeOrdinal: 0, NodeID: pageEvents[len(pageEvents)-1].ID, SnapshotUpperBounds: []int64{snapshotMax},
			HistoryEventCount: count, HistorySizeBytes: size, IssuedAtUnix: now.Unix(), ExpiresAtUnix: now.Add(15 * time.Minute).Unix(),
		})
		if err != nil {
			return execution.HistoryPage{}, err
		}
	}
	return execution.HistoryPage{Events: pageEvents, NextPageToken: nextToken, SnapshotMaxEventID: snapshotMax, HistoryEventCount: count, HistorySizeBytes: size}, nil
}

// snapshotMetrics 返回 Run 在快照上界 snapshotMax 之内的事件数与字节数；快照覆盖全部事件时直接取 execution state。
func (m *ExecutionManager) snapshotMetrics(runID string, snapshotMax int64) (count, size int64, err error) {
	if state, err := m.GetWorkflowExecutionState(runID); err == nil && state.LastEventID == snapshotMax {
		return state.HistoryEventCount, state.HistorySizeBytes, nil
	}
	visible := m.EventStore.getEventsRange(runID, 0, snapshotMax)
	for _, event := range visible {
		eventSize, err := history.CanonicalEventSize(event)
		if err != nil {
			return 0, 0, err
		}
		size += eventSize
	}
	return int64(len(visible)), size, nil
}

// ForkBranch 与 gorm 后端产出同样的 branch token；源 Run 不存在时返回 execution.ErrRunNotFound。
func (m *ExecutionManager) ForkBranch(req execution.ForkBranchRequest) (*execution.ForkBranchResponse, error) {
	m.txMu.Lock()
	defer m.txMu.Unlock()
	source, err := m.RunStore.Get(req.SourceRunID)
	if err != nil {
		return nil, fmt.Errorf("fork branch: get source run: %w", err)
	}
	sourceBranch, err := execution.DeserializeBranchToken(source.BranchToken)
	if err != nil {
		return nil, fmt.Errorf("fork branch: source branch token: %w", err)
	}
	token, err := execution.SerializeBranchToken(execution.ForkHistoryBranch(sourceBranch, req.ForkNodeID, req.NewBranchID))
	if err != nil {
		return nil, err
	}
	m.forkEventsTo(req.SourceRunID, req.NewRunID, req.ForkNodeID)
	return &execution.ForkBranchResponse{BranchToken: token}, nil
}

// DeleteBranch 删除 ForkBranch 派生出的 branch 的事件；没有 fork 记录的 branch（Run 自己的整段历史）不删，幂等。
func (m *ExecutionManager) DeleteBranch(treeID, branchID string) error {
	m.txMu.Lock()
	defer m.txMu.Unlock()
	m.EventStore.deleteForkedEvents(branchID)
	return nil
}

// Schedules 返回与这个存储配套的 Schedule 仓储。
func (m *ExecutionManager) Schedules() *ScheduleRepository { return m.schedules }

// SetSchedules 换成调用方给出的 Schedule 仓储。在装配时、执行第一个事务之前调用。
func (m *ExecutionManager) SetSchedules(schedules *ScheduleRepository) { m.schedules = schedules }

// RunInTx 在测试二进制里提交前核对 WFT 调度（execution.CheckWorkflowTaskScheduled）；存储自带的单写入便捷方法
// （Append、AppendIdempotent 等）不核对，它们只供测试与工具直接构造 History。
func (m *ExecutionManager) RunInTx(fn func(tx execution.ExecutionTx) error) error {
	return m.runInTx(execution.WorkflowTaskScheduleCheckEnabled(), fn)
}

func (m *ExecutionManager) runInTx(checkSchedule bool, fn func(tx execution.ExecutionTx) error) error {
	m.txMu.Lock()
	defer m.txMu.Unlock()

	tx := &memExecutionTx{
		events:          m.EventStore,
		states:          m.ActivityStateStore,
		timers:          m.TimerStateStore,
		children:        m.ChildWorkflowStateStore,
		runs:            m.RunStore,
		executionStates: m.WorkflowExecutionStateStore,
		runTasks:        m.runTasks,
		buffered:        m.buffered,
		externalUpdates: m.externalUpdateRuns,
		schedules:       m.schedules,
		historyLimits:   m.historyLimits,
		clock:           m.clock,
		locks:           execution.NewLockTracker(),
	}
	if err := fn(tx); err != nil {
		return err // 未 commit，缓冲丢弃 → 回滚
	}
	for _, runID := range tx.touchedRunIDs() {
		if err := tx.flushStrandedBuffer(runID); err != nil {
			return err
		}
	}
	if checkSchedule {
		if err := tx.checkWorkflowTasksScheduled(); err != nil {
			return err
		}
	}
	if tx.pendingScheduleStart != nil {
		return m.schedules.recordStart(*tx.pendingScheduleStart, tx.commit)
	}
	return tx.commit()
}

// memExecutionTx 把写缓冲在临时切片，fn 成功才 commit 到底层 store（两阶段提交）。
// AppendIdempotent 需要在事务内即时返回 eventID/inserted，因此采用"预分配 id + 缓冲行"
// 策略：去重判定同时看已提交事件与本事务待提交缓冲。
type memExecutionTx struct {
	events          *EventStore
	states          *ActivityStateStore
	timers          *TimerStateStore
	children        *ChildWorkflowStateStore
	runs            *RunStore
	executionStates *WorkflowExecutionStateStore
	runTasks        map[execution.RunTaskKey]*execution.RunTask
	buffered        map[string][]bufferedEvent
	externalUpdates map[string]string
	schedules       *ScheduleRepository
	// pendingScheduleStart 是本事务的 Schedule 启动记录，提交时校验条件并写入。
	pendingScheduleStart *execution.ScheduleStart
	historyLimits        history.HistoryLimits
	clock                clock.Clock
	// locks 校验本事务的取锁顺序，见 execution.LockTracker。内存后端串行执行事务、不会死锁，测试靠它发现锁序违例。
	locks *execution.LockTracker
	// deferFlush 为 true 时 WFT 关闭事件不随即 flush 缓冲区：AppendWorkflowTaskCompleted 在命令事件之后 flush。
	deferFlush bool
	// pendingBufferOps 按调用顺序记录本事务对缓冲区的准入与 flush，提交时应用（commitBufferOps）。
	pendingBufferOps []pendingBufferOp

	pendingEvents         []pendingEvent
	pendingStates         []*execution.ActivityState
	pendingTimers         []*execution.TimerState
	pendingTimerCloses    []string
	pendingActivityCloses []string
	pendingChildStates    []*execution.ChildWorkflowState
	pendingRuns           []*execution.Run
	pendingRunUpdates     []*execution.Run
	pendingAttrSyncs      []string
	pendingResetRunIDs    []pendingResetRunID
	pendingCurrentCASes   []pendingCurrentRunCAS
	pendingActivations    []pendingActivation
	// pendingStateEdits 是不经事件的 state 写入（SetWorkflowTaskRetryAt、SetExternalTargetRunID），afterEvents 是写入时
	// 本事务已追加的事件数：重放与提交都在第 afterEvents 个事件之后应用它，与 MySQL 后端在同一份 state 上依次改动的
	// 结果相同。
	pendingStateEdits []pendingStateEdit
	pendingSessions   map[string]sticky.Session
	// pendingRunTaskOps 按调用顺序记录本事务对投递意图的写入：同一事务里先删后写（或先写后删）以最后一次为准。
	pendingRunTaskOps []pendingRunTaskOp
	// pendingExternalUpdates 是本事务写入的外部 Update 操作记录（request_id → Run），提交时写入。
	pendingExternalUpdates map[string]string
}

// pendingRunTaskOp 是事务内对投递意图的一次写入：task 非空是 upsert，否则按 key 删一条或按 runID 删整个 Run。
type pendingRunTaskOp struct {
	task  *execution.RunTask
	key   execution.RunTaskKey
	runID string
}

// pendingActivation 是事务内开始的一次 Workflow Task 激活，先于同一事务追加的事件应用。
type pendingActivation struct {
	runID               string
	scheduledEventID    int64
	executionGeneration int64
	activationID        string
}

type pendingResetRunID struct {
	runID      string
	resetRunID string
}

type pendingCurrentRunCAS struct {
	namespace        string
	workflowID       string
	expectedOldRunID string
	newRunID         string
}

type pendingEvent struct {
	runID            string
	treeID, branchID string
	event            history.Event
	size             int64
}

// prepareEvent 是事务内全部追加的入口：没有时间的事件取存储时钟的当前时刻，再归一化失败载荷。
// 归一化与 gorm 落库共用 execution.NormalizeEventFailures 这一份实现：两个后端因此接受同一份失败载荷范围，
// 超限在写入前明确失败，不静默截断或降级。
func (t *memExecutionTx) prepareEvent(event history.Event) (history.Event, error) {
	normalized, err := execution.NormalizeEventFailures(execution.StampEvent(event, t.clock.Now()))
	if err != nil {
		return history.Event{}, fmt.Errorf("memory event store: %w", err)
	}
	return normalized, nil
}

// GetEventIDByDedupeKey 先看本 Run branch 上已提交的事件，再看本事务待提交的事件，最后看 Run 的缓冲区
// （返回 BufferedEventID）。
func (t *memExecutionTx) GetEventIDByDedupeKey(runID, _, dedupeKey string) (int64, bool, error) {
	if id, found := t.events.findDedupe(runID, dedupeKey); found {
		return id, true, nil
	}
	for _, pe := range t.pendingEvents {
		if pe.runID != runID {
			continue
		}
		if k, ok := history.DedupeKey(pe.event); ok && k == dedupeKey {
			return pe.event.ID, true, nil
		}
	}
	if t.findBufferedDedupe(runID, dedupeKey) {
		return execution.BufferedEventID, true, nil
	}
	return 0, false, nil
}

// ListEventsAfter 返回 Run 已提交与本事务待提交的事件里 ID 大于 afterEventID 的部分，按 ID 升序。
func (t *memExecutionTx) ListEventsAfter(runID, _ string, afterEventID int64) ([]history.Event, error) {
	if err := t.lockState(runID); err != nil {
		return nil, err
	}
	events := t.events.getEventsRange(runID, afterEventID, 0)
	for _, pe := range t.pendingEvents {
		if pe.runID == runID && pe.event.ID > afterEventID {
			events = append(events, pe.event)
		}
	}
	return events, nil
}

// appendEvent 是 Append、AppendIdempotent 与 AppendWorkflowTaskClosed 共用的准入与写入（去重命中的事件在调用前已返回）：
// execution.AdmitFact 判定缓冲时写进缓冲区；写入 History 时终态事件之前先 flush 缓冲区，WFT 关闭事件之后随即 flush
// （deferFlush 时由 AppendWorkflowTaskCompleted 在命令事件之后 flush）。
func (t *memExecutionTx) appendEvent(runID, treeID, branchID string, event history.Event) (int64, error) {
	state, err := t.GetWorkflowExecutionStateForUpdate(runID)
	if err != nil {
		return 0, err
	}
	admission, err := execution.AdmitFact(state, event)
	if err != nil {
		return 0, err
	}
	if admission == execution.FactToBuffer {
		return t.bufferEvent(runID, event)
	}
	typ := event.EventType()
	if history.IsWorkflowTerminalEventType(typ) {
		if err := t.flushBuffered(runID, treeID, branchID); err != nil {
			return 0, err
		}
	}
	id := t.nextEventID(runID)
	event.ID = id
	event, size, err := storedEvent(event)
	if err != nil {
		return 0, err
	}
	if err := t.checkHistoryBudget(runID, []int64{size}, history.UsesReservedHistoryCloseBudget(event)); err != nil {
		return 0, err
	}
	t.pendingEvents = append(t.pendingEvents, pendingEvent{runID: runID, treeID: treeID, branchID: branchID, event: event, size: size})
	if history.IsWorkflowTaskCloseEventType(typ) && !t.deferFlush {
		if err := t.flushBuffered(runID, treeID, branchID); err != nil {
			return 0, err
		}
	}
	return id, nil
}

func (t *memExecutionTx) AppendIdempotent(runID, treeID, branchID string, event history.Event) (int64, bool, error) {
	if err := t.lockState(runID); err != nil {
		return 0, false, err
	}
	if err := t.requireRun(runID); err != nil {
		return 0, false, err
	}
	normalized, err := t.prepareEvent(event)
	if err != nil {
		return 0, false, err
	}
	event = normalized
	if key, ok := history.DedupeKey(event); ok {
		if id, found, _ := t.GetEventIDByDedupeKey(runID, branchID, key); found {
			return id, false, nil
		}
	}
	id, err := t.appendEvent(runID, treeID, branchID, event)
	if err != nil {
		return 0, false, err
	}
	return id, true, nil
}

func (t *memExecutionTx) Append(runID, treeID, branchID string, event history.Event) (int64, error) {
	if err := t.lockState(runID); err != nil {
		return 0, err
	}
	if err := t.requireRun(runID); err != nil {
		return 0, err
	}
	normalized, err := t.prepareEvent(event)
	if err != nil {
		return 0, err
	}
	return t.appendEvent(runID, treeID, branchID, normalized)
}

func (t *memExecutionTx) AppendWorkflowTaskClosed(runID, treeID, branchID string, event history.Event) (int64, bool, error) {
	if err := t.lockState(runID); err != nil {
		return 0, false, err
	}
	if !history.IsWorkflowTaskCloseEventType(event.EventType()) {
		return 0, false, fmt.Errorf("workflow task close event type required: %s", event.EventType())
	}
	if err := t.requireRun(runID); err != nil {
		return 0, false, err
	}
	normalized, nerr := t.prepareEvent(event)
	if nerr != nil {
		return 0, false, nerr
	}
	event = normalized
	for _, existing := range t.branchAndPending(runID) {
		if history.IsWorkflowTaskCloseEventType(existing.EventType()) && existing.FlatScheduledEventID() == event.FlatScheduledEventID() {
			return existing.ID, false, nil
		}
	}
	id, err := t.appendEvent(runID, treeID, branchID, event)
	if err != nil {
		return 0, false, err
	}
	return id, true, nil
}

// AppendWorkflowTaskScheduled 在 Run 没有 open 的 Workflow Task 时追加 scheduled 事件；已有时返回它的 ID
// 与 inserted=false。open 的 Workflow Task 取本事务可见的 execution state，与 gorm 后端在状态行锁内的判定一致。
func (t *memExecutionTx) AppendWorkflowTaskScheduled(runID, treeID, branchID string, event history.Event) (int64, bool, error) {
	if event.WorkflowTaskScheduled == nil {
		event.WorkflowTaskScheduled = &history.WorkflowTaskScheduledEvent{}
	}
	state, err := t.GetWorkflowExecutionStateForUpdate(runID)
	if err != nil {
		return 0, false, err
	}
	if state.OpenWorkflowTaskEventID > 0 {
		return state.OpenWorkflowTaskEventID, false, nil
	}
	// WorkflowTaskScheduled 必须排在 flush 之后：没有 open WFT 时缓冲区应已为空，否则按兜底处理。
	if err := t.flushStrandedBuffer(runID); err != nil {
		return 0, false, err
	}
	eventID, err := t.Append(runID, treeID, branchID, event)
	if err != nil {
		return 0, false, err
	}
	return eventID, true, nil
}

// AppendWorkflowTaskCompleted 在事务缓冲内写 WFT close 与命令事件（幂等）。去重判定同时看本 Run
// branch 上已提交的事件与本事务待提交缓冲，写入与 ActivityState upsert 在同一事务提交。
func (t *memExecutionTx) AppendWorkflowTaskCompleted(runID, treeID, branchID string, closeEvent history.Event, commandEvents []history.Event) (execution.WorkflowTaskCompletionResult, error) {
	if err := t.lockState(runID); err != nil {
		return execution.WorkflowTaskCompletionResult{}, err
	}
	if closeEvent.EventType() != history.EventWorkflowTaskCompleted {
		return execution.WorkflowTaskCompletionResult{}, fmt.Errorf("workflow task completed event type required: %s", closeEvent.EventType())
	}
	// 同一次提交的事件共用一个时刻。缓冲区在命令事件之后 flush（终态命令事件之前由 appendEvent 先 flush）。
	now := t.clock.Now()
	t.deferFlush = true
	defer func() { t.deferFlush = false }()
	closeID, inserted, err := t.AppendWorkflowTaskClosed(runID, treeID, branchID, execution.StampEvent(closeEvent, now))
	if err != nil {
		return execution.WorkflowTaskCompletionResult{}, err
	}
	if !inserted {
		return execution.WorkflowTaskCompletionResult{ClosedInserted: false}, nil
	}
	result := execution.WorkflowTaskCompletionResult{ClosedInserted: true, ClosedEventID: closeID, CommandEvents: make([]execution.WorkflowTaskCommandEventResult, 0, len(commandEvents))}
	for _, ev := range commandEvents {
		id, inserted, err := t.AppendIdempotent(runID, treeID, branchID, execution.StampEvent(ev, now))
		if err != nil {
			return execution.WorkflowTaskCompletionResult{}, err
		}
		result.CommandEvents = append(result.CommandEvents, execution.WorkflowTaskCommandEventResult{EventID: id, Inserted: inserted})
	}
	return result, t.flushBuffered(runID, treeID, branchID)
}

// GetWorkflowExecutionStateForUpdate 返回本事务可见的 execution state：已提交的 state 叠加本事务内
// 创建的 Run、Run 更新与已追加的事件，与 commit 的应用顺序一致。RunInTx 持有 txMu，事务之间串行。
func (t *memExecutionTx) GetWorkflowExecutionStateForUpdate(runID string) (*execution.WorkflowExecutionState, error) {
	if err := t.lockState(runID); err != nil {
		return nil, err
	}
	state, err := t.executionStates.GetWorkflowExecutionState(runID)
	if err != nil {
		for _, run := range t.pendingRuns {
			if run.ID == runID {
				events, _ := t.events.GetEvents(runID)
				state, err = execution.BuildWorkflowExecutionState(run, events)
			}
		}
		if err != nil {
			return nil, err
		}
	}
	for _, run := range t.pendingRunUpdates {
		if run.ID == runID {
			state.SyncFromRun(run, t.clock.Now())
		}
	}
	for _, activation := range t.pendingActivations {
		if activation.runID == runID {
			state.BeginActivation(activation.scheduledEventID, activation.executionGeneration, activation.activationID, t.clock.Now())
		}
	}
	t.applyStateEdits(state, runID, 0)
	for i, pending := range t.pendingEvents {
		if pending.runID == runID {
			execution.ApplyEventToExecutionState(state, pending.event, pending.size)
		}
		t.applyStateEdits(state, runID, i+1)
	}
	t.applyBufferOps(state, runID)
	return state, nil
}

func (t *memExecutionTx) HistoryLimits() history.HistoryLimits { return t.historyLimits }

type pendingStateEdit struct {
	runID       string
	apply       func(*execution.WorkflowExecutionState)
	afterEvents int
}

// editState 缓冲一次不经事件的 state 写入，在本事务可见的 state 与提交时按写入时的事件位置应用。
func (t *memExecutionTx) editState(runID string, apply func(*execution.WorkflowExecutionState)) error {
	if err := t.lockState(runID); err != nil {
		return err
	}
	t.pendingStateEdits = append(t.pendingStateEdits, pendingStateEdit{runID: runID, apply: apply, afterEvents: len(t.pendingEvents)})
	return nil
}

// SetWorkflowTaskRetryAt 缓冲重试时刻的写入。
func (t *memExecutionTx) SetWorkflowTaskRetryAt(runID string, retryAt *time.Time) error {
	return t.editState(runID, func(state *execution.WorkflowExecutionState) { state.SetWorkflowTaskRetryAt(retryAt) })
}

// SetExternalTargetRunID 缓冲外部 Workflow 操作目标 Run 的写入。
func (t *memExecutionTx) SetExternalTargetRunID(runID string, scheduledEventID int64, targetRunID string) error {
	return t.editState(runID, func(state *execution.WorkflowExecutionState) {
		state.SetExternalTargetRunID(scheduledEventID, targetRunID)
	})
}

// applyStateEdits 把在第 index 个事件之后写入的 state 改动应用到 state。
func (t *memExecutionTx) applyStateEdits(state *execution.WorkflowExecutionState, runID string, index int) {
	for _, pending := range t.pendingStateEdits {
		if pending.runID == runID && pending.afterEvents == index {
			pending.apply(state)
		}
	}
}

// BeginWorkflowActivation 在本事务可见的 state 上判定激活；成功的激活缓冲到提交时写入。
// 同一事务里激活先于事件追加。
func (t *memExecutionTx) BeginWorkflowActivation(runID string, scheduledEventID, executionGeneration int64, activationID string) (bool, error) {
	state, err := t.GetWorkflowExecutionStateForUpdate(runID)
	if err != nil {
		return false, err
	}
	if !state.BeginActivation(scheduledEventID, executionGeneration, activationID, t.clock.Now()) {
		return false, nil
	}
	t.pendingActivations = append(t.pendingActivations, pendingActivation{
		runID: runID, scheduledEventID: scheduledEventID, executionGeneration: executionGeneration, activationID: activationID,
	})
	return true, nil
}

// GetStickySessionForUpdate 先取 Run 的 execution state 行锁（会话与它同一行），返回本事务写入的会话或已提交的会话。
func (t *memExecutionTx) GetStickySessionForUpdate(runID string) (sticky.Session, error) {
	if _, err := t.GetWorkflowExecutionStateForUpdate(runID); err != nil {
		return sticky.Session{}, err
	}
	if session, ok := t.pendingSessions[runID]; ok {
		return session, nil
	}
	return t.executionStates.stickySession(runID), nil
}

// UpdateStickySession 缓冲会话，提交时写入。
func (t *memExecutionTx) UpdateStickySession(session sticky.Session) error {
	if _, err := t.GetWorkflowExecutionStateForUpdate(session.RunID); err != nil {
		return err
	}
	if t.pendingSessions == nil {
		t.pendingSessions = make(map[string]sticky.Session)
	}
	t.pendingSessions[session.RunID] = session
	return nil
}

// requireRun 接受已提交的 run 与本事务内 CreateRun 的 run。
func (t *memExecutionTx) requireRun(runID string) error {
	for _, run := range t.pendingRuns {
		if run.ID == runID {
			return nil
		}
	}
	return requireRun(t.runs, runID)
}

// checkHistoryBudget 按「已提交 + 本事务待提交 + 缓冲区 + 本次」检查 History 上限：缓冲事件在准入时计入，flush 时不再检查。
func (t *memExecutionTx) checkHistoryBudget(runID string, eventSizes []int64, serverClose bool) error {
	metrics := committedHistoryMetrics(t.executionStates, runID)
	for _, pending := range t.pendingEvents {
		if pending.runID == runID {
			metrics.EventCount++
			metrics.SizeBytes += pending.size
		}
	}
	count, size := bufferedTotals(t.bufferedEvents(runID))
	metrics.EventCount += count
	metrics.SizeBytes += size
	return history.CheckHistoryBudget(runID, metrics, eventSizes, t.historyLimits, serverClose)
}

// committedHistoryMetrics 读取 runID 已提交的 history 计数/字节数。缺少 execution state
// （run 尚无事件）时返回零值，与 CheckHistoryBudget 的首次 append 语义一致。
func committedHistoryMetrics(states *WorkflowExecutionStateStore, runID string) history.HistoryMetrics {
	metrics := history.HistoryMetrics{}
	if state, err := states.GetWorkflowExecutionState(runID); err == nil {
		metrics.EventCount = state.HistoryEventCount
		metrics.SizeBytes = state.HistorySizeBytes
	}
	return metrics
}

func (t *memExecutionTx) nextEventID(runID string) int64 {
	var next int64
	if state, err := t.executionStates.GetWorkflowExecutionState(runID); err == nil {
		next = state.NextEventID
	}
	if next <= 0 {
		t.events.mu.RLock()
		next = t.events.nextID[runID] + 1
		t.events.mu.RUnlock()
	}
	for _, pending := range t.pendingEvents {
		if pending.runID == runID && pending.event.ID >= next {
			next = pending.event.ID + 1
		}
	}
	return next
}

// branchAndPending 返回 runID 在自己 branch 上已提交的事件与本事务待提交事件（供 close 幂等判定）。
func (t *memExecutionTx) branchAndPending(runID string) []history.Event {
	out := t.events.branchEvents(runID)
	for _, pe := range t.pendingEvents {
		if pe.runID == runID {
			out = append(out, pe.event)
		}
	}
	return out
}

func (t *memExecutionTx) UpsertActivityState(state *execution.ActivityState) error {
	if err := t.locks.ChildRow(state.RunID); err != nil {
		return err
	}
	t.pendingStates = append(t.pendingStates, cloneActivityState(state))
	state.ClearPatch()
	return nil
}

// UpdateActivityState 与 UpsertActivityState 相同：提交时对已存在的 state 只应用改过的字段。
func (t *memExecutionTx) UpdateActivityState(state *execution.ActivityState) error {
	return t.UpsertActivityState(state)
}

// GetActivityStateForUpdate 在 txMu 临界区内读 state（RunInTx 已持 txMu，故天然串行——
// 这就是 memory 的"行级锁"等价物）。先看本事务待提交缓冲，再回退到已提交存储。
func (t *memExecutionTx) GetActivityStateForUpdate(runID string, scheduledEventID int64) (*execution.ActivityState, bool, error) {
	if err := t.locks.ChildRow(runID); err != nil {
		return nil, false, err
	}
	for i := len(t.pendingStates) - 1; i >= 0; i-- {
		st := t.pendingStates[i]
		if st.RunID == runID && st.ScheduledEventID == scheduledEventID {
			return cloneActivityState(st), true, nil
		}
	}
	return t.states.GetActivityState(runID, scheduledEventID)
}

func (t *memExecutionTx) UpsertTimerState(state *execution.TimerState) error {
	if err := t.locks.ChildRow(state.RunID); err != nil {
		return err
	}
	t.pendingTimers = append(t.pendingTimers, cloneTimerState(state))
	state.ClearPatch()
	return nil
}

// UpdateTimerState 与 UpsertTimerState 相同：提交时对已存在的 state 只应用改过的字段。
func (t *memExecutionTx) UpdateTimerState(state *execution.TimerState) error {
	return t.UpsertTimerState(state)
}

// CloseScheduledTimers 在提交时关闭 runID 仍为 Scheduled 的 timer，排在本事务的 timer 写入之后。
func (t *memExecutionTx) CloseScheduledTimers(runID string) error {
	if err := t.locks.ChildRow(runID); err != nil {
		return err
	}
	t.pendingTimerCloses = append(t.pendingTimerCloses, runID)
	return nil
}

// CloseOpenActivities 在提交时关闭 runID 仍为 Scheduled 或 Started 的 Activity，排在本事务的 Activity 写入之后。
func (t *memExecutionTx) CloseOpenActivities(runID string) error {
	if err := t.locks.ChildRow(runID); err != nil {
		return err
	}
	t.pendingActivityCloses = append(t.pendingActivityCloses, runID)
	return nil
}

// GetTimerStateForUpdate 在 txMu 临界区内读 timer state（RunInTx 已持 txMu，故天然串行——
// 这就是 memory 的"行级锁"等价物）。先看本事务待提交缓冲，再回退到已提交存储。
func (t *memExecutionTx) GetTimerStateForUpdate(runID string, scheduledEventID int64) (*execution.TimerState, bool, error) {
	if err := t.locks.ChildRow(runID); err != nil {
		return nil, false, err
	}
	for i := len(t.pendingTimers) - 1; i >= 0; i-- {
		st := t.pendingTimers[i]
		if st.RunID == runID && st.ScheduledEventID == scheduledEventID {
			return cloneTimerState(st), true, nil
		}
	}
	return t.timers.GetTimerState(runID, scheduledEventID)
}

// ListTimerStates 返回 runID 已提交的 timer 叠加本事务的写入与关闭，按调度事件 ID 升序。
func (t *memExecutionTx) ListTimerStates(runID string) ([]*execution.TimerState, error) {
	if err := t.locks.ChildRow(runID); err != nil {
		return nil, err
	}
	committed, err := t.timers.ListTimerStates(runID)
	if err != nil {
		return nil, err
	}
	byID := make(map[int64]*execution.TimerState, len(committed))
	for _, st := range committed {
		byID[st.ScheduledEventID] = st
	}
	for _, st := range t.pendingTimers {
		if st.RunID == runID {
			byID[st.ScheduledEventID] = cloneTimerState(st)
		}
	}
	if slices.Contains(t.pendingTimerCloses, runID) {
		for _, st := range byID {
			if st.IsScheduled() {
				st.Status = execution.TimerStatusEnums.RunClosed
			}
		}
	}
	out := slices.Collect(maps.Values(byID))
	slices.SortFunc(out, func(a, b *execution.TimerState) int { return cmp.Compare(a.ScheduledEventID, b.ScheduledEventID) })
	return out, nil
}

// touchedRunIDs 返回本事务写过 History、缓冲区、Run 或激活的 Run，升序。
func (t *memExecutionTx) touchedRunIDs() []string {
	runIDs := map[string]bool{}
	for _, pe := range t.pendingEvents {
		runIDs[pe.runID] = true
	}
	for _, op := range t.pendingBufferOps {
		runIDs[op.runID] = true
	}
	for _, run := range t.pendingRuns {
		runIDs[run.ID] = true
	}
	for _, run := range t.pendingRunUpdates {
		runIDs[run.ID] = true
	}
	for _, activation := range t.pendingActivations {
		runIDs[activation.runID] = true
	}
	return slices.Sorted(maps.Keys(runIDs))
}

// checkWorkflowTasksScheduled 对本事务写过 History、Run 或激活的每个 Run 做 execution.CheckWorkflowTaskScheduled。
func (t *memExecutionTx) checkWorkflowTasksScheduled() error {
	wrote := map[string]bool{}
	for _, op := range t.pendingRunTaskOps {
		switch {
		case op.task != nil && op.task.Kind == execution.RunTaskWorkflowTask:
			wrote[op.task.RunID] = true
		case op.runID != "":
			wrote[op.runID] = false
		case op.key.Kind == execution.RunTaskWorkflowTask:
			wrote[op.key.RunID] = false
		}
	}
	for _, runID := range t.touchedRunIDs() {
		state, err := t.GetWorkflowExecutionStateForUpdate(runID)
		if err != nil {
			return err
		}
		if err := execution.CheckWorkflowTaskScheduled(state, wrote[runID],
			func() (*execution.Run, error) { return t.GetRunForUpdate(runID) },
			func() ([]*execution.TimerState, error) { return t.ListTimerStates(runID) },
		); err != nil {
			return err
		}
	}
	return nil
}

func (t *memExecutionTx) UpsertChildWorkflowState(state *execution.ChildWorkflowState) error {
	if err := t.locks.ChildRow(state.RunID); err != nil {
		return err
	}
	t.pendingChildStates = append(t.pendingChildStates, cloneChildWorkflowState(state))
	state.ClearPatch()
	return nil
}

// CreateRun 在事务缓冲内建新 run（commit 时写入 RunStore）；ID 已存在时返回 execution.ErrRunAlreadyExists。
func (t *memExecutionTx) CreateRun(run *execution.Run) error {
	t.locks.Created(run.ID)
	if len(run.BranchToken) == 0 {
		return fmt.Errorf("run %s: %w", run.ID, execution.ErrRunBranchTokenMissing)
	}
	if t.requireRun(run.ID) == nil {
		return fmt.Errorf("run %s: %w", run.ID, execution.ErrRunAlreadyExists)
	}
	t.pendingRuns = append(t.pendingRuns, cloneRun(run))
	run.ClearPatch()
	return nil
}

// GetRunForUpdate 返回本事务可见的 Run：已提交的 Run（或本事务 CreateRun 的 Run）叠加本事务缓冲的写入，
// 叠加顺序与 commit 一致。RunInTx 持有 txMu，事务之间串行，这就是内存后端的 state 行锁：读到的是已提交的
// 最新值，本事务提交前没有别的事务能改它。
func (t *memExecutionTx) GetRunForUpdate(runID string) (*execution.Run, error) {
	if err := t.lockState(runID); err != nil {
		return nil, err
	}
	var run *execution.Run
	for _, pending := range t.pendingRuns {
		if pending.ID == runID {
			run = cloneRun(pending)
		}
	}
	if run == nil {
		committed, err := t.runs.Get(runID)
		if err != nil {
			return nil, runNotFound(runID)
		}
		run = committed
	}
	for _, update := range t.pendingRunUpdates {
		if update.ID == runID {
			applyPatch(run, update, update.ExportPatch())
		}
	}
	for _, reset := range t.pendingResetRunIDs {
		if reset.runID == runID {
			run.ResetRunID = reset.resetRunID
		}
	}
	snap, _ := t.runSnapshotOf(runID)
	run.IsCurrent = snap.isCurrent
	for _, synced := range t.pendingAttrSyncs {
		if synced == runID {
			state, err := t.GetWorkflowExecutionStateForUpdate(runID)
			if err != nil {
				return nil, err
			}
			run.SearchAttributes = cloneStringMap(state.SearchAttributes)
			break
		}
	}
	run.ClearPatch()
	return run, nil
}

// UpdateRun 在事务缓冲内更新现有 run（commit 时调 RunStore.update）。
func (t *memExecutionTx) UpdateRun(run *execution.Run) error {
	if err := t.lockState(run.ID); err != nil {
		return err
	}
	if err := t.requireRun(run.ID); err != nil {
		return err
	}
	t.pendingRunUpdates = append(t.pendingRunUpdates, cloneRun(run))
	run.ClearPatch()
	return nil
}

// SyncRunSearchAttributes 在事务缓冲内登记写回，commit 时事件投影完成后再执行。
func (t *memExecutionTx) SyncRunSearchAttributes(runID string) error {
	if err := t.lockState(runID); err != nil {
		return err
	}
	t.pendingAttrSyncs = append(t.pendingAttrSyncs, runID)
	return nil
}

// SetResetRunID 在事务缓冲内记录 reset_run_id（commit 时调 RunStore.SetResetRunID）。
func (t *memExecutionTx) SetResetRunID(runID, resetRunID string) error {
	if err := t.lockState(runID); err != nil {
		return err
	}
	if err := t.requireRun(runID); err != nil {
		return err
	}
	t.pendingResetRunIDs = append(t.pendingResetRunIDs, pendingResetRunID{runID, resetRunID})
	return nil
}

// lockState 向检查器上报取 runID 的 execution state 行锁（与 MySQL 后端的 lockedState 对应）。Run 不存在时没有可锁
// 的行，不上报，由调用方照常返回 ErrRunNotFound。
func (t *memExecutionTx) lockState(runID string) error {
	if !t.runExists(runID) {
		return nil
	}
	return t.locks.StateRow(runID)
}

// LockRuns 按 plan 的顺序取各 Run 的 execution state 行锁，语义见 execution.ExecutionTx。
func (t *memExecutionTx) LockRuns(plan execution.RunLockPlan) error {
	if err := t.locks.Plan(plan); err != nil {
		return err
	}
	for _, runID := range plan.RunIDs() {
		if _, err := t.GetRunForUpdate(runID); err != nil {
			return err
		}
	}
	return nil
}

// SetCurrentRunCAS 真 CAS：compare 在调用时即时计算（看已提交 + 本事务待提交的 run），
// 命中才把切换记入缓冲（commit 时落底层 store）。compare 失败立即返回 (false,nil)，不入缓冲。
func (t *memExecutionTx) SetCurrentRunCAS(namespace, workflowID, expectedOldRunID, newRunID string) (bool, error) {
	if expectedOldRunID != "" {
		if err := t.lockState(expectedOldRunID); err != nil {
			return false, err
		}
	}
	// newRunID 按契约是本事务创建的 Run，不参与锁排序（见 execution.ExecutionTx.SetCurrentRunCAS）。
	t.locks.Created(newRunID)
	ns := protocol.NormalizeNamespace(namespace)
	currentID, hasCurrent := t.currentRunID(ns, workflowID)
	if expectedOldRunID == "" {
		if hasCurrent {
			return false, nil
		}
	} else {
		if !hasCurrent || currentID != expectedOldRunID {
			return false, nil
		}
	}
	if !t.runExists(newRunID) {
		return false, nil
	}
	t.pendingCurrentCASes = append(t.pendingCurrentCASes, pendingCurrentRunCAS{ns, workflowID, expectedOldRunID, newRunID})
	return true, nil
}

// currentRunID 返回 (namespace,workflowID) 当前 is_current run 的 ID，叠加本事务待提交写
// （pendingRuns / pendingRunUpdates / 之前的 pendingCurrentCASes）覆盖已提交快照。
func (t *memExecutionTx) currentRunID(ns, workflowID string) (string, bool) {
	state := t.runStateSnapshot()
	for id, st := range state {
		if st.isCurrent && st.namespace == ns && st.workflowID == workflowID {
			return id, true
		}
	}
	return "", false
}

func (t *memExecutionTx) runExists(runID string) bool {
	_, ok := t.runSnapshotOf(runID)
	return ok
}

type runSnapshot struct {
	namespace  string
	workflowID string
	isCurrent  bool
}

func newRunSnapshot(run *execution.Run) runSnapshot {
	return runSnapshot{protocol.NormalizeNamespace(run.Namespace), run.WorkflowID, run.IsCurrent}
}

// runSnapshotOf 是 runStateSnapshot 里 runID 这一项，只读这一个 Run：按同样的顺序叠加本事务缓冲。
func (t *memExecutionTx) runSnapshotOf(runID string) (runSnapshot, bool) {
	snap, ok := t.runs.snapshot(runID)
	for _, run := range t.pendingRuns {
		if run.ID == runID {
			snap, ok = newRunSnapshot(run), true
		}
	}
	for _, run := range t.pendingRunUpdates {
		if run.ID != runID {
			continue
		}
		next := newRunSnapshot(run)
		if ok {
			next.isCurrent = snap.isCurrent
		}
		snap, ok = next, true
	}
	if !ok {
		return runSnapshot{}, false
	}
	for _, cas := range t.pendingCurrentCASes {
		if cas.expectedOldRunID != "" && cas.expectedOldRunID == runID {
			snap.isCurrent = false
		}
		if cas.newRunID == runID {
			snap.isCurrent = true
		}
	}
	return snap, true
}

// runStateSnapshot 合并已提交 run 与本事务缓冲（Create/Update/CAS 顺序应用），用于 CAS compare。
func (t *memExecutionTx) runStateSnapshot() map[string]runSnapshot {
	snap := t.runs.snapshots()
	for _, run := range t.pendingRuns {
		snap[run.ID] = newRunSnapshot(run)
	}
	for _, run := range t.pendingRunUpdates {
		// UpdateRun 不改 current：保留快照中已有的 isCurrent（与 RunStore.update 语义一致）。
		next := newRunSnapshot(run)
		if prev, ok := snap[run.ID]; ok {
			next.isCurrent = prev.isCurrent
		}
		snap[run.ID] = next
	}
	for _, cas := range t.pendingCurrentCASes {
		if cas.expectedOldRunID != "" {
			if s, ok := snap[cas.expectedOldRunID]; ok {
				s.isCurrent = false
				snap[cas.expectedOldRunID] = s
			}
		}
		if s, ok := snap[cas.newRunID]; ok {
			s.isCurrent = true
			snap[cas.newRunID] = s
		}
	}
	return snap
}

// GetChildWorkflowStateForUpdate 在 txMu 临界区内读 child state（RunInTx 已持 txMu，天然串行——
// memory 的"行级锁"等价物）。先看本事务待提交缓冲，再回退到已提交存储。
func (t *memExecutionTx) GetChildWorkflowStateForUpdate(runID string, scheduledEventID int64) (*execution.ChildWorkflowState, bool, error) {
	if err := t.locks.ChildRow(runID); err != nil {
		return nil, false, err
	}
	for i := len(t.pendingChildStates) - 1; i >= 0; i-- {
		st := t.pendingChildStates[i]
		if st.RunID == runID && st.ScheduledEventID == scheduledEventID {
			return cloneChildWorkflowState(st), true, nil
		}
	}
	return t.children.GetChildWorkflowState(runID, scheduledEventID)
}

// commitStateEdits 把在第 index 个事件之后写入的 state 改动写进已提交的 state。
func (t *memExecutionTx) commitStateEdits(index int) error {
	for _, pending := range t.pendingStateEdits {
		if pending.afterEvents != index {
			continue
		}
		state, err := t.executionStates.GetWorkflowExecutionState(pending.runID)
		if err != nil {
			return err
		}
		pending.apply(state)
		t.executionStates.put(state)
	}
	return nil
}

// commit 把缓冲的写入按顺序应用到底层 store。各写入方法在调用时已校验 Run 是否存在，
// 这里遇到的错误仍然向上返回，RunInTx 不把失败的提交报告成成功。
func (t *memExecutionTx) commit() error {
	for _, run := range t.pendingRuns {
		if err := t.runs.create(run); err != nil {
			return err
		}
		if _, err := t.executionStates.GetWorkflowExecutionState(run.ID); err != nil {
			events, _ := t.events.GetEvents(run.ID)
			state, err := execution.BuildWorkflowExecutionState(run, events)
			if err != nil {
				return err
			}
			t.executionStates.put(state)
		}
	}
	for _, p := range t.pendingResetRunIDs {
		if err := t.runs.SetResetRunID(p.runID, p.resetRunID); err != nil {
			return err
		}
	}
	for _, c := range t.pendingCurrentCASes {
		if _, err := t.runs.setCurrentRunCAS(c.namespace, c.workflowID, c.expectedOldRunID, c.newRunID); err != nil {
			return err
		}
	}
	for _, activation := range t.pendingActivations {
		begun, err := t.executionStates.beginWorkflowActivation(activation.runID, activation.scheduledEventID, activation.executionGeneration, activation.activationID)
		if err != nil {
			return err
		}
		if !begun {
			return fmt.Errorf("workflow activation %s of run %s changed during the transaction", activation.activationID, activation.runID)
		}
	}
	if err := t.commitStateEdits(0); err != nil {
		return err
	}
	for i, pe := range t.pendingEvents {
		state, err := t.executionStates.GetWorkflowExecutionState(pe.runID)
		if err != nil {
			return err
		}
		t.events.appendPrebuilt(pe.runID, pe.event)
		execution.ApplyEventToExecutionState(state, pe.event, pe.size)
		t.executionStates.put(state)
		if err := t.commitStateEdits(i + 1); err != nil {
			return err
		}
	}
	if err := t.commitBufferOps(); err != nil {
		return err
	}
	// 会话与 execution state 同一行：在这一行的事件之后写入。会话只经事务改写，事务持有 txMu，期间没有别的写入改它。
	for _, session := range t.pendingSessions {
		t.executionStates.putSession(session)
	}
	// Run 的更新排在事件之后：读方看到 Run 进入终态时，它的终态事件已经可读。
	for _, run := range t.pendingRunUpdates {
		if err := t.runs.update(run); err != nil {
			return err
		}
		if err := t.executionStates.updateFromRun(run); err != nil {
			return err
		}
	}
	for _, runID := range t.pendingAttrSyncs {
		state, err := t.executionStates.GetWorkflowExecutionState(runID)
		if err != nil {
			return err
		}
		t.runs.syncSearchAttributes(runID, state.SearchAttributes)
	}
	for _, st := range t.pendingStates {
		if err := t.states.UpsertActivityState(st); err != nil {
			return err
		}
	}
	for _, st := range t.pendingTimers {
		if err := t.timers.UpsertTimerState(st); err != nil {
			return err
		}
	}
	for _, runID := range t.pendingTimerCloses {
		t.timers.closeScheduled(runID, t.clock.Now())
	}
	for _, runID := range t.pendingActivityCloses {
		t.states.closeOpen(runID, t.clock.Now())
	}
	for _, st := range t.pendingChildStates {
		if err := t.children.UpsertChildWorkflowState(st); err != nil {
			return err
		}
	}
	now := t.clock.Now()
	for _, op := range t.pendingRunTaskOps {
		switch {
		case op.task != nil:
			task := op.task
			task.CreatedAt, task.UpdatedAt = now, now
			if existing, ok := t.runTasks[task.RunTaskKey]; ok {
				task.CreatedAt = existing.CreatedAt
			}
			t.runTasks[task.RunTaskKey] = task
		case op.runID != "":
			for key := range t.runTasks {
				if key.RunID == op.runID {
					delete(t.runTasks, key)
				}
			}
		default:
			delete(t.runTasks, op.key)
		}
	}
	maps.Copy(t.externalUpdates, t.pendingExternalUpdates)
	return nil
}

// InsertExternalUpdateRun 与 MySQL 后端相同：已有记录（已提交或本事务写入）时返回它，否则在提交时写入。
func (t *memExecutionTx) InsertExternalUpdateRun(requestID, runID string) (string, bool, error) {
	t.locks.Leaf()
	if recorded, ok := t.pendingExternalUpdates[requestID]; ok {
		return recorded, false, nil
	}
	if recorded, ok := t.externalUpdates[requestID]; ok {
		return recorded, false, nil
	}
	if t.pendingExternalUpdates == nil {
		t.pendingExternalUpdates = make(map[string]string)
	}
	t.pendingExternalUpdates[requestID] = runID
	return runID, true, nil
}

// RecordScheduleStart 在提交时校验并写入，条件不满足时整个事务不提交。
func (t *memExecutionTx) RecordScheduleStart(start execution.ScheduleStart) error {
	t.locks.Leaf()
	t.pendingScheduleStart = &start
	return nil
}

// GetExternalUpdateRunID 读已提交的外部 Update 操作记录。
func (m *ExecutionManager) GetExternalUpdateRunID(requestID string) (string, bool, error) {
	m.txMu.Lock()
	defer m.txMu.Unlock()
	runID, ok := m.externalUpdateRuns[requestID]
	return runID, ok, nil
}

// UpsertRunTask 在提交时写入投递意图（task.Normalize 之后的样子），同键已有行时保留它的 CreatedAt。
func (t *memExecutionTx) UpsertRunTask(task *execution.RunTask) error {
	t.locks.Leaf()
	task.ApplyDefaultFireAt(t.clock.Now())
	task.Normalize()
	pending := cloneRunTask(task)
	t.pendingRunTaskOps = append(t.pendingRunTaskOps, pendingRunTaskOp{task: pending})
	return nil
}

func (t *memExecutionTx) DeleteRunTask(key execution.RunTaskKey) error {
	t.locks.Leaf()
	t.pendingRunTaskOps = append(t.pendingRunTaskOps, pendingRunTaskOp{key: key})
	return nil
}

func (t *memExecutionTx) DeleteRunTasks(runID string) error {
	t.locks.Leaf()
	t.pendingRunTaskOps = append(t.pendingRunTaskOps, pendingRunTaskOp{runID: runID})
	return nil
}

// ListDueRunTasks 与 MySQL 后端同序：fire_at 升序，再按主键 (run_id, kind, scheduled_event_id)。
func (m *ExecutionManager) ListDueRunTasks(dueBefore time.Time, limit int) ([]*execution.RunTask, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("run task scan limit must be positive")
	}
	dueBefore = execution.RunTaskTime(dueBefore)
	m.txMu.Lock()
	defer m.txMu.Unlock()
	var due []*execution.RunTask
	for _, task := range m.runTasks {
		if !task.FireAt.After(dueBefore) {
			due = append(due, cloneRunTask(task))
		}
	}
	slices.SortFunc(due, func(a, b *execution.RunTask) int {
		if c := a.FireAt.Compare(b.FireAt); c != 0 {
			return c
		}
		if c := strings.Compare(a.RunID, b.RunID); c != 0 {
			return c
		}
		if c := strings.Compare(string(a.Kind), string(b.Kind)); c != 0 {
			return c
		}
		return cmp.Compare(a.ScheduledEventID, b.ScheduledEventID)
	})
	if len(due) > limit {
		due = due[:limit]
	}
	return due, nil
}

func (m *ExecutionManager) GetRunTask(key execution.RunTaskKey) (*execution.RunTask, error) {
	m.txMu.Lock()
	defer m.txMu.Unlock()
	if task, ok := m.runTasks[key]; ok {
		return cloneRunTask(task), nil
	}
	return nil, nil
}

func (m *ExecutionManager) RecordRunTaskDelivery(seen *execution.RunTask, next, now time.Time) (bool, error) {
	m.txMu.Lock()
	defer m.txMu.Unlock()
	task, ok := m.runTasks[seen.RunTaskKey]
	if !ok || task.Deliveries != seen.Deliveries || !task.FireAt.Equal(seen.FireAt) {
		return false, nil
	}
	delivered := execution.RunTaskTime(now)
	task.Deliveries++
	task.FireAt, task.LastDeliveredAt, task.LastError, task.UpdatedAt = execution.RunTaskTime(next), &delivered, "", m.clock.Now()
	return true, nil
}

func (m *ExecutionManager) DeferRunTask(key execution.RunTaskKey, at time.Time, errMsg string) error {
	m.txMu.Lock()
	defer m.txMu.Unlock()
	if task, ok := m.runTasks[key]; ok {
		task.FireAt, task.LastError, task.UpdatedAt = execution.RunTaskTime(at), execution.RunTaskError(errMsg), m.clock.Now()
	}
	return nil
}

func (m *ExecutionManager) DeleteStaleRunTask(seen *execution.RunTask) (bool, error) {
	m.txMu.Lock()
	defer m.txMu.Unlock()
	task, ok := m.runTasks[seen.RunTaskKey]
	if !ok || task.Deliveries != seen.Deliveries || !task.FireAt.Equal(seen.FireAt) {
		return false, nil
	}
	delete(m.runTasks, seen.RunTaskKey)
	return true, nil
}

func (m *ExecutionManager) CompleteRunTask(key execution.RunTaskKey) (bool, error) {
	m.txMu.Lock()
	defer m.txMu.Unlock()
	if _, ok := m.runTasks[key]; !ok {
		return false, nil
	}
	delete(m.runTasks, key)
	return true, nil
}

func (m *ExecutionManager) EnsureRunTask(task *execution.RunTask) (bool, error) {
	task.Normalize()
	m.txMu.Lock()
	defer m.txMu.Unlock()
	if _, ok := m.runTasks[task.RunTaskKey]; ok {
		return false, nil
	}
	stored := cloneRunTask(task)
	stored.CreatedAt, stored.UpdatedAt = m.clock.Now(), m.clock.Now()
	m.runTasks[task.RunTaskKey] = stored
	return true, nil
}

func cloneRunTask(task *execution.RunTask) *execution.RunTask {
	cloned := *task
	cloned.TraceContext = cloneStringMap(task.TraceContext)
	if task.LastDeliveredAt != nil {
		delivered := *task.LastDeliveredAt
		cloned.LastDeliveredAt = &delivered
	}
	return &cloned
}
