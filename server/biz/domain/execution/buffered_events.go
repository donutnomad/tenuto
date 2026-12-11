package execution

import (
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"sync/atomic"
	"testing"

	"github.com/donutnomad/tenuto/protocol/history"
)

// ============================================
// 缓冲事件（buffered events）
// ============================================
// Workflow Task started 期间到达的事实（history.IsBufferable）不直接写入 History，而是进 Run 的缓冲区，等这个 WFT 关闭
// 时按到达顺序一次写入（flush），History 因此满足「WorkflowTaskStarted 与它的关闭事件之间没有事件」（对标 Temporal
// 的 buffered events）。准入与 flush 的规则在本文件，两个后端在追加事件的存储原语里调用它们：
//
//   - 准入（AdmitFact）：Run 有 started 的 WFT 且事件可缓冲时进缓冲区，事件 ID 在 flush 时分配，追加返回 BufferedEventID；
//     去重跨 History 与缓冲区。准入时按「已提交 + 已缓冲 + 本条」检查 History 硬上限（EstimateBufferedEventSize），flush
//     不再检查。
//   - flush：WFT 关闭事件（完成在命令事件之后，失败与超时紧随关闭事件）插入成功的同一次追加里写入缓冲事件
//     （WireBufferedEvents 分配 ID、接 Activity 的 StartedEventID），再清空缓冲区；终态事件之前先 flush。服务端关闭 Run
//     时先以 WorkflowTaskFailed(force_close) 关闭 started 的 WFT（closeStartedWorkflowTask），终态事件追加时 WFT 仍 started
//     由后端拒绝（ErrStartedWorkflowTaskOpen）。
//   - 兜底（CheckBufferedEventsFlushed）：事务提交前与追加 WorkflowTaskScheduled 前，没有 started WFT 的 Run 缓冲区必须为空。
//
// 缓冲行属锁层级 L2（LockTracker.BufferedEventRows）：只在持有 Run 的 execution state 行锁之后访问。
//
// 准入没有开关（N+2 起）：started 的 WFT 期间到达的可缓冲事实一律进缓冲区。本版本只能与 N+1 混跑、只能回滚到 N+1；
// 更早的版本不认识缓冲区或仍把事实写进 History，见 docs/operations/upgrades.md。
// ============================================

// BufferedEventID 是缓冲事件的占位 ID：事件进了缓冲区、还没有 History 事件 ID 时，Append、AppendIdempotent 与事务内的
// GetEventIDByDedupeKey 返回它。Activity 的结果事件以它作 StartedEventID 时，flush 把它接到同一批里的 ActivityStarted。
// 对外的应答（Signal 的 event_id、Update 的 accepted_event_id）把它写成 0（ExternalEventID）。
const BufferedEventID int64 = -123

// HasStartedWorkflowTask 报告 Run 有已 started、尚未关闭的 Workflow Task（对标 Temporal HasStartedWorkflowTask）。
func (s *WorkflowExecutionState) HasStartedWorkflowTask() bool {
	return s.OpenWorkflowTaskEventID != 0 && s.WorkflowTask.StartedScheduledEventID == s.OpenWorkflowTaskEventID
}

// BuffersFacts 报告此刻到达的可缓冲事实是否进缓冲区：Run 有 started 的 WFT。
func (s *WorkflowExecutionState) BuffersFacts() bool {
	return s.HasStartedWorkflowTask()
}

// SetBufferedEvents 记下缓冲区的事件数与估算字节数；后端在 flush 时归零。
func (s *WorkflowExecutionState) SetBufferedEvents(count, sizeBytes int64) {
	s.setBufferedEventCount(count)
	s.setBufferedSizeBytes(sizeBytes)
}

// ApplyBufferedEvent 把一条进了缓冲区的事件记到 execution state 上：事件数与估算字节数各加上它；取消请求立即置位
// CancelRequested（对标 Temporal 准入取消请求时即记下 CancelRequested），重复的取消请求（SDK 重试、子 Run 取消补发）
// 据此不再追加；外部 Workflow 操作的结果立即关闭这次操作（closeExternalWait）。其余投影在 flush 时随事件生效。
func ApplyBufferedEvent(state *WorkflowExecutionState, event history.Event, sizeBytes int64) {
	state.SetBufferedEvents(state.BufferedEventCount+1, state.BufferedSizeBytes+sizeBytes)
	switch {
	case event.WorkflowCancellationRequested != nil:
		state.setCancelRequested(true)
	case history.IsExternalWorkflowResultEventType(event.EventType()):
		closeExternalWait(state, event.FlatScheduledEventID())
	}
}

// closeExternalWait 在结果事件进缓冲区的事务里把外部 Workflow 操作移出 OpenWaits（对标 Temporal 记下结果时即删除
// pending signal / update 信息）：结果在这一刻已经决定，之后的执行者按 ExternalOperationPending 读到它已结束，不再绑定、
// 投递或写回另一个结果。flush 时结果事件照常经 ApplyEventToExecutionState 删除这一项（已不在，无变化）。
func closeExternalWait(state *WorkflowExecutionState, scheduledEventID int64) {
	if _, ok := state.OpenWaits[scheduledEventID]; !ok {
		return
	}
	openWaits := maps.Clone(state.OpenWaits)
	delete(openWaits, scheduledEventID)
	state.setOpenWaits(openWaits)
	state.setCurrentWaiting(latestWaiting(openWaits))
}

// RecordFlushedActivityStarts 在 flush 的同一事务里，把 flush 出的 ActivityStarted 的真实事件 ID 回写到仍以
// BufferedEventID 作 StartedEventID 的 Activity state（对标 Temporal updatePendingEventIDs）：MaxAttempts 为 1 的 Activity
// 在 WFT started 期间开始时，ActivityStarted 进缓冲区，state 先记占位 ID。只回写 stamp 与 attempt 都对得上的那一次 attempt。
// 调用方持有这个 Run 的 execution state 行锁。
func RecordFlushedActivityStarts(tx ExecutionTx, runID string, flushed []history.Event) error {
	for _, event := range flushed {
		started := event.ActivityStarted
		if started == nil {
			continue
		}
		state, ok, err := tx.GetActivityStateForUpdate(runID, started.ScheduledEventID)
		if err != nil {
			return err
		}
		if !ok || state.StartedEventID != BufferedEventID || state.Stamp != started.Stamp ||
			history.NormalizeActivityAttempt(state.Attempt) != history.NormalizeActivityAttempt(started.Attempt) {
			continue
		}
		state.setStartedEventID(event.ID)
		if err := tx.UpdateActivityState(state); err != nil {
			return err
		}
	}
	return nil
}

// FactAdmission 是一条事实的去向。
type FactAdmission int

const (
	// FactToHistory 表示事实直接写入 History。
	FactToHistory FactAdmission = iota
	// FactToBuffer 表示事实进 Run 的缓冲区，WFT 关闭时写入 History。
	FactToBuffer
)

// ErrStartedWorkflowTaskOpen 表示要追加终态事件时 Run 的 WFT 仍 started：服务端关闭 Run 的路径必须先以
// WorkflowTaskFailed(force_close) 关闭它（closeStartedWorkflowTask），缓冲事件随之 flush。
var ErrStartedWorkflowTaskOpen = errors.New("run close requires its started workflow task to be closed first")

// AdmitFact 决定 event 的去向（去重命中的事件在调用前已返回）：Run 已终态时拒绝（ErrRunClosed）；终态事件遇到 started
// 的 WFT 时拒绝（ErrStartedWorkflowTaskOpen）；Run 缓冲事实（BuffersFacts）且事件可缓冲时进缓冲区；其余写入 History。
// 这是事实准入的唯一判定点，两个后端在每次追加时调用。
func AdmitFact(state *WorkflowExecutionState, event history.Event) (FactAdmission, error) {
	typ := event.EventType()
	if state.IsTerminal() {
		return 0, RunClosedError(state.RunID, event)
	}
	if history.IsWorkflowTerminalEventType(typ) && state.HasStartedWorkflowTask() {
		return 0, fmt.Errorf("append %s to run %s: %w", typ, state.RunID, ErrStartedWorkflowTaskOpen)
	}
	if state.BuffersFacts() && history.IsBufferable(typ) {
		return FactToBuffer, nil
	}
	return FactToHistory, nil
}

// EstimateBufferedEventSize 返回缓冲事件写入 History 时的尺寸上界：事件 ID 按占满位数估算（flush 时分配的真实 ID 不会
// 更长），准入时用它检查 History 硬上限。
func EstimateBufferedEventSize(event history.Event) (int64, error) {
	event.ID = math.MaxInt64
	return history.CanonicalEventSize(event)
}

// WireBufferedEvents 给按到达顺序排列的缓冲事件分配从 firstID 起的连续事件 ID，并把以 BufferedEventID 作 StartedEventID
// 的 Activity 结果事件接到同一批里在它之前、同一调度事件的最后一个 ActivityStarted（对标 Temporal wireEventIDs）。
// WFT started 期间开始的 attempt 都按 transient 处理，结果到达时回填的 ActivityStarted 与结果同在缓冲区，所以接线只在
// 一批之内。返回新的切片，不改 events。
func WireBufferedEvents(events []history.Event, firstID int64) []history.Event {
	wired := make([]history.Event, len(events))
	started := make(map[int64]int64)
	for i, event := range events {
		event.ID = firstID + int64(i)
		if attrs := event.ActivityStarted; attrs != nil {
			started[attrs.ScheduledEventID] = event.ID
		}
		event = wireActivityStarted(event, started)
		wired[i] = event
	}
	return wired
}

// wireActivityStarted 把 Activity 结果事件里的 BufferedEventID 换成 started 记下的 ActivityStarted 事件 ID。结果事件的
// 载荷是指针，换之前先复制，不改调用方的事件。
func wireActivityStarted(event history.Event, started map[int64]int64) history.Event {
	resolve := func(scheduledEventID int64) int64 { return started[scheduledEventID] }
	switch {
	case event.ActivityCompleted != nil && event.ActivityCompleted.StartedEventID == BufferedEventID:
		attrs := *event.ActivityCompleted
		attrs.StartedEventID = resolve(attrs.ScheduledEventID)
		event.ActivityCompleted = &attrs
	case event.ActivityFailed != nil && event.ActivityFailed.StartedEventID == BufferedEventID:
		attrs := *event.ActivityFailed
		attrs.StartedEventID = resolve(attrs.ScheduledEventID)
		event.ActivityFailed = &attrs
	case event.ActivityTimedOut != nil && event.ActivityTimedOut.StartedEventID == BufferedEventID:
		attrs := *event.ActivityTimedOut
		attrs.StartedEventID = resolve(attrs.ScheduledEventID)
		event.ActivityTimedOut = &attrs
	case event.ActivityCancelled != nil && event.ActivityCancelled.StartedEventID == BufferedEventID:
		attrs := *event.ActivityCancelled
		attrs.StartedEventID = resolve(attrs.ScheduledEventID)
		event.ActivityCancelled = &attrs
	}
	return event
}

// FlushableBufferedEvent 报告一条缓冲事件 flush 时是否写入 History。state 是 flush 时持锁的 execution state，已包含本次
// WFT 关闭写下的命令事件。Timer 在 WFT started 期间触发、TimerFired 进了缓冲区，而这个 WFT 的 CancelTimer 命令已经关闭了
// 它（TimerCancelled 把它从 OpenWaits 移除）时丢弃这条 TimerFired（对标 Temporal 取消 Timer 时从缓冲里删掉它的
// TimerFired）：Workflow 已经取消了这个 Timer，触发不再需要它处理，也不为它调度一个空的 WFT。其余事件都写入。
func FlushableBufferedEvent(state *WorkflowExecutionState, event history.Event) bool {
	if fired := event.TimerFired; fired != nil {
		_, open := state.OpenWaits[fired.ScheduledEventID]
		return open
	}
	return true
}

// ExternalEventID 把追加返回的事件 ID 换成对外应答里的值：缓冲中的事件还没有 History 事件 ID，应答 0。
func ExternalEventID(id int64) int64 {
	if id == BufferedEventID {
		return 0
	}
	return id
}

// bufferFlushCheckFailFast 决定兜底命中时让事务失败（测试二进制）还是 flush 并记 WARN（生产）。
var bufferFlushCheckFailFast atomic.Bool

func init() { bufferFlushCheckFailFast.Store(testing.Testing()) }

// FlushStrandedBufferedEventsForTest 让兜底命中时按生产行为 flush 并记 WARN，返回恢复函数。只给验证兜底本身的测试用；
// 它改的是进程级开关，调用它的测试不能并行。
func FlushStrandedBufferedEventsForTest() (restore func()) {
	previous := bufferFlushCheckFailFast.Swap(false)
	return func() { bufferFlushCheckFailFast.Store(previous) }
}

// ErrBufferedEventsStranded 表示 Run 没有 started 的 WFT，缓冲区却非空：某条让 WFT 离开 started 的路径漏了 flush。
var ErrBufferedEventsStranded = errors.New("buffered events left without a started workflow task")

// CheckBufferedEventsFlushed 是后端在事务提交前与追加 WorkflowTaskScheduled 之前对一个 Run 的兜底核对：没有 started 的
// WFT 时缓冲区必须为空。正常路径不会命中（flush 在 WFT 关闭的存储原语里）；命中时测试二进制返回
// ErrBufferedEventsStranded，生产记 WARN 并返回 flush=true，调用方随即 flush（对标 Temporal closeTransaction 的兜底）。
func CheckBufferedEventsFlushed(state *WorkflowExecutionState) (flush bool, err error) {
	if state.BufferedEventCount == 0 || state.HasStartedWorkflowTask() {
		return false, nil
	}
	err = fmt.Errorf("run %s has %d buffered events: %w", state.RunID, state.BufferedEventCount, ErrBufferedEventsStranded)
	if bufferFlushCheckFailFast.Load() {
		return false, err
	}
	slog.Default().Warn("buffered events stranded; flushing them", "run_id", state.RunID, "err", err)
	return true, nil
}

// WorkflowTaskFailedCauseForceClose 是服务端关闭 Run（Terminate、Run 或执行超时、History 超限、Reset 终止被取代的 Run、
// 父关闭策略终止子 Run）时关闭 started WFT 的原因（对标 Temporal WORKFLOW_TASK_FAILED_CAUSE_FORCE_CLOSE_COMMAND）。
// 它伴随终态事件，不重做也不退避；只由 Server 写入，Worker 上报时被拒绝。
const WorkflowTaskFailedCauseForceClose = "force_close"

// closeStartedWorkflowTask 在服务端关闭 Run 的事务里、追加终态事件之前调用：Run 有 started 的 WFT 时以
// WorkflowTaskFailed(force_close) 关闭它，存储随这次关闭 flush 缓冲事件（对标 Temporal TerminateWorkflow 先
// failWorkflowTask 再 FlushBufferedEvents）。History 因此在终态之前保持「WorkflowTaskStarted 与关闭事件相邻」。
// Run 已终态或没有 started 的 WFT 时不做任何事。
func closeStartedWorkflowTask(tx ExecutionTx, runID, treeID, branchID, reason string) error {
	state, err := tx.GetWorkflowExecutionStateForUpdate(runID)
	if err != nil {
		return err
	}
	if state.IsTerminal() || !state.HasStartedWorkflowTask() {
		return nil
	}
	_, _, err = tx.AppendWorkflowTaskClosed(runID, treeID, branchID, history.NewWorkflowTaskFailedEvent(history.WorkflowTaskFailedEvent{
		ScheduledEventID: state.OpenWorkflowTaskEventID,
		StartedEventID:   state.WorkflowTask.StartedEventID,
		Cause:            WorkflowTaskFailedCauseForceClose,
		Reason:           reason,
	}))
	return err
}
