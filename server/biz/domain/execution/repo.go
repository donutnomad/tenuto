package execution

import (
	"errors"
	"fmt"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/sticky"
)

// RunClosedError 返回追加 event 到已结束的 runID 时的错误，它满足 errors.Is(err, ErrRunClosed)。
func RunClosedError(runID string, event history.Event) error {
	return fmt.Errorf("append %s to run %s: %w", event.EventType(), runID, ErrRunClosed)
}

type WorkflowTaskCommandEventResult struct {
	EventID  int64
	Inserted bool
}

type WorkflowTaskCompletionResult struct {
	// Superseded 表示本批含终态命令、而 Worker 没有看到 Workflow Task 进行期间到达、需要 Workflow 处理的事实（缓冲区里有
	// 激活事实，或旧布局下 History 里有它没看到的激活事实）：本次完成没有提交，已写入 WorkflowTaskFailed(unhandled_events) 并 flush 缓冲区，
	// 同一事务按 ActivationPending 调度下一个 WFT。
	Superseded     bool
	ClosedInserted bool
	ClosedEventID  int64
	CommandEvents  []WorkflowTaskCommandEventResult
	// CancelledActivities 是本次提交里因取消请求立即结束（尚未开始）的 Activity 的调度事件 ID：
	// 提交后停掉它们的 timer 并调度 Workflow Task。
	CancelledActivities []int64
}

// EventStore persists History with first-wins idempotency for scheduled and
// closed workflow tasks and content-based idempotency for command events.
type EventStore interface {
	GetEvents(runID string) ([]history.Event, error)
	Append(runID, treeID, branchID string, event history.Event) (int64, error)
	AppendIdempotent(runID, treeID, branchID string, event history.Event) (eventID int64, inserted bool, err error)
	AppendWorkflowTaskScheduled(runID, treeID, branchID string, event history.Event) (eventID int64, inserted bool, err error)
	AppendWorkflowTaskClosed(runID, treeID, branchID string, event history.Event) (eventID int64, inserted bool, err error)
	AppendWorkflowTaskCompletedWithEvents(runID, treeID, branchID string, closeEvent history.Event, commandEvents []history.Event) (WorkflowTaskCompletionResult, error)
	// GetEventIDByDedupeKey 返回 Run 的 branch 上去重键（history.DedupeKey）为 dedupeKey 的事件 ID。
	GetEventIDByDedupeKey(runID, branchID, dedupeKey string) (eventID int64, found bool, err error)
}

// StoreListFilter 的全部条件都由存储层在分页之前应用。
type StoreListFilter struct {
	Namespace string
	// RunIDs 非空时只返回这些 Run。
	RunIDs     []string
	WorkflowID string
	Statuses   []history.Status
	// SearchAttributes 按 execution state 投影的搜索属性过滤，匹配规则是 MatchSearchAttributes。
	SearchAttributes map[string]string
	// BlockedOnly 只返回 execution state 投影为 blocked 的 Run。
	BlockedOnly     bool
	IncludeTerminal bool
	// CreatedBefore 非空时只返回 created_at 早于它的 Run。
	CreatedBefore *time.Time
	// After 非空时只返回排序上位于它之后的 Run（升序时更大，降序时更小），用于按游标翻页：
	// 翻页期间离开或进入过滤条件的 Run 不会让后续页漂移。
	After     *RunCursor
	OrderDesc bool
	Limit     int
	// SkipTotal 为 true 时不计算 StoreListResult.Total（保持 0）：按游标翻页的扫描与只需要「是否有下一页」的
	// 列表页用它省掉每页一次的计数。
	SkipTotal bool
}

// RunCursor 是 Run 在列表排序键 (created_at, id) 上的位置。
type RunCursor struct {
	CreatedAt time.Time `json:"created_at"`
	RunID     string    `json:"run_id"`
}

// CursorOf 返回 run 在列表排序键上的位置。
func CursorOf(run *Run) RunCursor {
	return RunCursor{CreatedAt: run.CreatedAt, RunID: run.ID}
}

// StoreListResult.Total 是满足全部过滤条件的 Run 总数，与分页（After、Limit）无关（SkipTotal 时为 0）；HasMore 表示
// 这一页之后还有满足条件的 Run。
type StoreListResult struct {
	Runs    []*Run
	Total   int
	HasMore bool
}

// RunCount 是一组 (namespace, status) 下的 Run 数量。
type RunCount struct {
	Namespace string
	Status    history.Status
	Count     int
}

// TargetWorker 是 Run 指定的 Activity Worker（Run.TargetWorkerIdentity）及其 namespace。
type TargetWorker struct {
	Namespace string
	Identity  string
}

// Store 是 Run 的读取与少量单列写入。Run 的状态变更经 ExecutionTx.UpdateRun 与同一业务事实的 History、
// state 写入在同一事务提交。
type Store interface {
	Get(runID string) (*Run, error)
	// SetResetRunID 把 Run 的 ResetRunID 写成最新一次 reset 出的 Run，后写覆盖先写；
	// Run 不存在时返回满足 errors.Is(err, ErrRunNotFound) 的错误。
	SetResetRunID(runID, resetRunID string) error
	GetCurrentRunID(namespace, workflowID string) (string, error)
	List(filter StoreListFilter) (StoreListResult, error)
	// CountRuns 返回按 namespace 与 Run 行状态分组的 Run 数量；namespace 非空时只统计这个 namespace。
	CountRuns(namespace string) ([]RunCount, error)
	// ListRunningTargetWorkers 返回 Running Run 指定的 Activity Worker（去重）：这些 Run 的 Activity 只投给这个
	// Identity，它的登记即使已到期也要保留，Run 才能按它最后登记的队列排队。
	ListRunningTargetWorkers() ([]TargetWorker, error)
	// ListRecoveryRunIDs 返回启动恢复与全量补偿要检查的 Running Run 的 ID（去重、升序），即有待处理任务的 Run：
	//   - 有 Scheduled 的 Activity（待领取或等重试退避）；
	//   - execution state 有 open Workflow Task，或有新事实待调度 Workflow Task（NeedsWorkflowTask）。
	// 每个条件都走索引，结果规模与待处理的事项数成正比，与 Running Run 总数无关。到期事项不在这里：由扫描器按到期索引
	// （DueItemStore）触发。
	ListRecoveryRunIDs() ([]string, error)
	// GetExternalUpdateRunID 返回外部 Update 操作（requestID，见 ExternalRequestID）记下的接受它的 Run（见
	// RecordExternalUpdateRun）；没有记录时 found 为 false。按主键的点读。
	GetExternalUpdateRunID(requestID string) (runID string, found bool, err error)
}

var (
	ErrRunNotFound = errors.New("run not found")
	// ErrRunAlreadyExists 表示要创建的 Run ID 已经有记录。
	ErrRunAlreadyExists = errors.New("run already exists")
	// ErrRunBranchTokenMissing 表示要创建的 Run 没有 History branch token。
	ErrRunBranchTokenMissing   = errors.New("run has no branch token")
	ErrNoCurrentRun            = errors.New("no current run")
	ErrRunOrWorkflowIDRequired = errors.New("run id or workflow id required")
	ErrCurrentRunConflict      = errors.New("current run conflict")
	// ErrRunClosed 表示 Run 的 History 已有终态事件。存储在持有 execution state 锁的事务内拒绝在终态之后追加事件，
	// 带去重键且已记录过的事件除外（返回已记录的事件、inserted=false）。它满足 errors.Is(err, protocol.ErrInvalidRequest)：
	// 打到已结束 Run 的 Signal、Update 与取消请求按请求错误应答。
	ErrRunClosed = protocol.InvalidRequestf("run is closed")
	// ErrTreeNotTerminal 表示整棵 History 树还有未终态的 Run，DeleteTree 不删除它。保留期扫描据此把
	// 任务推后重试，不计入失败次数。
	ErrTreeNotTerminal = errors.New("history tree still has non-terminal runs")
)

// ExecutionManager owns the atomic History and mutable-state commit boundary.
// Every backend implements the whole interface; callers use it without probing
// for capabilities.
type ExecutionManager interface {
	EventStore
	HistoryPageStore
	HistoryBranchStore
	Store
	ActivityStateStore
	TimerStateStore
	ChildWorkflowStateStore
	WorkflowExecutionStateStore
	StickySessionStore
	RunTaskStore
	DueItemStore
	// RunInTx 在一个事务里执行 fn。数据库因死锁回滚事务时，后端可以用新事务把 fn 整体再执行一次（MySQL 最多
	// 3 次）：fn 只经 tx 读写，结果赋给外层变量，并在开头把这些变量重置为零值（重放可能走另一条分支，不能残留
	// 上一次尝试的值）；提交后的副作用（调度、timer、通知）放在 RunInTx 返回之后。
	RunInTx(fn func(tx ExecutionTx) error) error
}

// ExecutionTx 的事件追加都经事实准入（AdmitFact，见 buffered_events.go）：Run 有 started 的 WFT 且事件可缓冲时，
// Append 与 AppendIdempotent 把事件写进 Run 的缓冲区，返回 BufferedEventID；去重跨 History 与缓冲区。WFT 关闭事件
// 插入成功的那次追加 flush 缓冲区（AppendWorkflowTaskClosed 紧随关闭事件，AppendWorkflowTaskCompleted 在命令事件之后），
// 终态事件之前先 flush；终态事件遇到 started 的 WFT 时返回 ErrStartedWorkflowTaskOpen。提交前与追加
// WorkflowTaskScheduled 前按 CheckBufferedEventsFlushed 兜底。
type ExecutionTx interface {
	AppendIdempotent(runID, treeID, branchID string, event history.Event) (eventID int64, inserted bool, err error)
	// GetEventIDByDedupeKey 返回 Run 的 branch 上去重键（history.DedupeKey）为 dedupeKey 的事件 ID，包含本事务
	// 写入的事件；事件在 Run 的缓冲区里时返回 BufferedEventID。MySQL 上加锁读取，与 AppendIdempotent 的去重判定一致。
	GetEventIDByDedupeKey(runID, branchID, dedupeKey string) (eventID int64, found bool, err error)
	Append(runID, treeID, branchID string, event history.Event) (eventID int64, err error)
	// AppendWorkflowTaskScheduled 在持有 execution state 行锁的事务里追加 WorkflowTaskScheduled；Run 已有 open WFT 时
	// 不追加，返回它的 ID 与 inserted=false。调度判定见 EnsureWorkflowTaskScheduled。
	AppendWorkflowTaskScheduled(runID, treeID, branchID string, event history.Event) (eventID int64, inserted bool, err error)
	AppendWorkflowTaskClosed(runID, treeID, branchID string, event history.Event) (eventID int64, inserted bool, err error)
	AppendWorkflowTaskCompleted(runID, treeID, branchID string, closeEvent history.Event, commandEvents []history.Event) (WorkflowTaskCompletionResult, error)
	// ListEventsAfter 返回 Run 自己的 branch 上 ID 大于 afterEventID 的事件（含本事务写入的），按 ID 升序。调用方已持有
	// 这个 Run 的 execution state 行锁；MySQL 上按 node_id 加锁读取最新提交的行，不受较早建立的一致性读快照影响。
	ListEventsAfter(runID, branchID string, afterEventID int64) ([]history.Event, error)
	// ListBufferedEventTypes 返回 Run 缓冲区里事件的类型（含本事务的准入），按到达顺序。调用方已持有这个 Run 的 execution
	// state 行锁；MySQL 上按主键加锁读缓冲行，缓冲区为空时不读表。
	ListBufferedEventTypes(runID string) ([]history.EventType, error)
	UpsertActivityState(state *ActivityState) error
	// UpdateActivityState 只写已存在的 Activity state 经 setter 改过的列，MySQL 上是一条 UPDATE。
	// state 来自本事务的 GetActivityStateForUpdate，行已存在且已加锁。
	UpdateActivityState(state *ActivityState) error
	GetActivityStateForUpdate(runID string, scheduledEventID int64) (*ActivityState, bool, error)
	UpsertTimerState(state *TimerState) error
	// UpdateTimerState 只写已存在的 timer state 经 setter 改过的列，MySQL 上是一条 UPDATE。
	// state 来自本事务的 GetTimerStateForUpdate，行已存在且已加锁。
	UpdateTimerState(state *TimerState) error
	GetTimerStateForUpdate(runID string, scheduledEventID int64) (*TimerState, bool, error)
	// ListTimerStates 带行锁读 Run 的全部 timer state（含本事务写入的），按调度事件 ID 升序；调用方已持有这个 Run 的
	// execution state 行锁。
	ListTimerStates(runID string) ([]*TimerState, error)
	// CloseScheduledTimers 把 Run 仍为 Scheduled 的 timer（含本事务写入的）置为 RunClosed，UpdatedAt 取存储的时钟；
	// MySQL 上是一条 UPDATE。Run 结束的事务调用它。
	CloseScheduledTimers(runID string) error
	// CloseOpenActivities 把 Run 未结束的 Activity（Scheduled、Started，含本事务写入的）置为 RunClosed，
	// UpdatedAt 取存储的时钟；MySQL 上是一条 UPDATE。Run 结束的事务调用它。
	CloseOpenActivities(runID string) error
	UpsertChildWorkflowState(state *ChildWorkflowState) error
	GetChildWorkflowStateForUpdate(runID string, scheduledEventID int64) (*ChildWorkflowState, bool, error)
	// UpsertRunTask 写入投递意图（见 run_task.go）；同键已有行时改写 namespace、attempt、stamp、fire_at、trace，
	// 补投记账（deliveries、last_delivered_at、last_error）归零，created_at 保留。死锁重放时同键再写一次，结果相同。
	// 写入前把传入的 task 改成写入的样子（task.Normalize：namespace 规范化、FireAt 截到毫秒、补投记账归零），调用方之后可以直接把它
	// 交给 RecordRunTaskDelivery。
	UpsertRunTask(task *RunTask) error
	// DeleteRunTask 删除一条投递意图；不存在时什么也不做。领取 WFT / Activity 的事务调用。
	DeleteRunTask(key RunTaskKey) error
	// DeleteRunTasks 删除 Run 的全部投递意图（含本事务写入的）。Run 结束的事务调用。
	DeleteRunTasks(runID string) error
	// CreateRun 在 Run ID 已存在时返回满足 errors.Is(err, ErrRunAlreadyExists) 的错误，
	// Run 没有 branch token 时返回满足 errors.Is(err, ErrRunBranchTokenMissing) 的错误。
	CreateRun(run *Run) error
	// GetRunForUpdate 在事务内读取 Run，结果包含本事务已做的写入。它先让事务持有这个 Run 的 execution state
	// 行锁（GetWorkflowExecutionStateForUpdate 用的同一把锁），再以加锁读读 Run 行。写 Run 的事务都先取
	// state 行锁，所以读到的是已提交的最新值，本事务提交之前其它事务改不了它。写路径依据 Run 字段做的判定
	// 都基于它读到的 Run。Run 不存在时返回满足 errors.Is(err, ErrRunNotFound) 的错误。
	//
	// 锁顺序：一个事务在 MySQL 上先取 state 行锁，再读写 Run 行。事务里涉及两个已存在的 Run 时按固定顺序取
	// state 行锁：子 Workflow 关闭向父 Run 传播时先子后父；reset 按 Run ID 升序锁被 reset 的 Run 与被取代的
	// current；continue-as-new、重试与 reset 切换 current 时，本事务新建的 Run 只有本事务可见，不参与排序。
	GetRunForUpdate(runID string) (*Run, error)
	// LockRuns 按 plan 的顺序取多个已存在 Run 的 execution state 行锁（Run 不存在时返回满足
	// errors.Is(err, ErrRunNotFound) 的错误）。一个事务对多个已存在的 Run 取行锁时，必须在取其中任何一个之前
	// 调用它，且只调用一次；之后照常用 GetRunForUpdate 读这些 Run。锁层级见 lock_order.go。
	LockRuns(plan RunLockPlan) error
	// UpdateRun 先取 Run 的 execution state 行锁，再写 Run 经 setter 改过的列。
	UpdateRun(run *Run) error
	// SyncRunSearchAttributes 把本事务 execution state 投影出的搜索属性写回 Run，只更新这一列。
	SyncRunSearchAttributes(runID string) error
	// GetWorkflowExecutionStateForUpdate 在事务内带行锁读 execution state，结果包含本事务已做的写入。
	GetWorkflowExecutionStateForUpdate(runID string) (*WorkflowExecutionState, error)
	// BeginWorkflowActivation 在事务内加锁的 execution state 上执行 BeginActivation，语义见它；
	// 返回 true 时激活随事务提交。
	BeginWorkflowActivation(runID string, scheduledEventID, executionGeneration int64, activationID string) (bool, error)
	// SetWorkflowTaskRetryAt 在事务内加锁的 execution state 上记下 blocked 的 Run 重试 WFT 的时刻（截到毫秒，见
	// WorkflowExecutionState.SetWorkflowTaskRetryAt），nil 清除；随事务提交，MySQL 上并进提交前写回 execution state 行的
	// 那一条 UPDATE。
	SetWorkflowTaskRetryAt(runID string, retryAt *time.Time) error
	// SetExternalTargetRunID 在事务内加锁的 execution state 上把外部 Workflow 操作（OpenWaits 里 scheduledEventID 那一项）
	// 绑定到目标 Run（见 WorkflowExecutionState.SetExternalTargetRunID）；随事务提交，MySQL 上并进提交前写回 execution
	// state 行的那一条 UPDATE（open_waits_json）。
	SetExternalTargetRunID(runID string, scheduledEventID int64, targetRunID string) error
	// InsertExternalUpdateRun 记下外部 Update 操作 requestID 由 runID 决定（tenuto_external_update_runs，L3 叶子）。已有
	// 记录时不写，返回记录里的 Run（加锁读，看得到其他事务已提交的记录）与 inserted=false；否则返回 runID 与
	// inserted=true。死锁重放时再写一次，结果相同。
	InsertExternalUpdateRun(requestID, runID string) (recordedRunID string, inserted bool, err error)
	// RecordScheduleStart 把一次 Schedule 启动写到 Schedule 记录上（schedule.Repository.RecordStart 的事务内版本，
	// L3 叶子）。记录不满足 start 的条件时本事务以 ErrScheduleStartConflict 回滚。
	RecordScheduleStart(start ScheduleStart) error
	// GetStickySessionForUpdate 返回 Run 的 sticky 会话（含本事务的写入）。会话与 execution state 在同一行：它先取这个
	// Run 的 execution state 行锁（L1），不另加锁。
	GetStickySessionForUpdate(runID string) (sticky.Session, error)
	// UpdateStickySession 把会话随本事务提交；调用方先用 GetStickySessionForUpdate 读到它。MySQL 上并进提交前写回
	// execution state 行的那一条 UPDATE，不多一条语句。
	UpdateStickySession(session sticky.Session) error
	// HistoryLimits 是存储对每个 Run 的 History 执行的上限；WorkflowTaskStarted 按它给出 continue-as-new 建议。
	HistoryLimits() history.HistoryLimits
	// SetResetRunID 的语义同 Store.SetResetRunID；先取 runID 的 execution state 行锁。
	SetResetRunID(runID, resetRunID string) error
	// SetCurrentRunCAS 把 (namespace, workflowID) 的 current 从 expectedOldRunID 切到 newRunID，compare 不成立时返回
	// false。先取 expectedOldRunID（非空时）与 newRunID 的 execution state 行锁。newRunID 是本事务创建的 Run（启动、
	// reset 都如此），不参与锁排序。
	SetCurrentRunCAS(namespace, workflowID, expectedOldRunID, newRunID string) (bool, error)
}
