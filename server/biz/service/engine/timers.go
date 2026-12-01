package engine

import (
	"context"
	"sync"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/server/biz/domain/clock"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

type timerKind uint8

// 进程内 timer 只是到期事项的触发方：到期事项以持久化的到期列为准（execution.DueItemStore），leader 的扫描器
// （DueScanner）把窗口内到期的事项挂到这里（timer gate），提交副本只为窗口内到期的事项挂加速 timer（armNear）。
// 同一个事项被两处挂上、或被扫描器每轮重挂时同键替换；同时触发时由 handler 在 state 行锁下判定只生效一次。
const (
	timerWorkflowExecution timerKind = iota + 1
	timerWorkflowRun
	// timerWorkflowTaskRetry 是 WFT 失败退避到期（workflow_task_retry_at）。
	timerWorkflowTaskRetry
	timerWorkflowTaskTimeout
	timerDurable
	timerActivityScheduleToClose
	timerActivityScheduleToStart
	timerActivityStartToClose
	timerActivityHeartbeat
	// timerActivityTask 在 Activity 投递意图的延迟行（重试退避）到期时投递，只用 ArmFunc 挂（带投递意图的快照），
	// 见 deliverActivityTask。
	timerActivityTask
	// timerActivityTimeout 是扫描器按 Activity 的到期列（最早生效的超时，timeout_at）挂的 timer：到期时读 state，处理
	// 截止时间已到的那一类超时（handleActivityTimeoutDue）。提交副本按类型挂上面四种。
	timerActivityTimeout
	// timerStickyFallback 是 open WFT 的 sticky schedule-to-start 期限（DueStickyFallback），ScheduledEventID 为 open WFT
	// 的调度事件 ID：到期时按会话谓词清除会话、改投普通队列（handleStickyFallbackDue）。
	timerStickyFallback
)

// activityTimeoutKinds 是 Activity 四类超时的 timer 种类及其超时种类。
var activityTimeoutKinds = map[timerKind]protocol.TimeoutType{
	timerActivityScheduleToClose: protocol.TimeoutTypeScheduleToClose,
	timerActivityScheduleToStart: protocol.TimeoutTypeScheduleToStart,
	timerActivityStartToClose:    protocol.TimeoutTypeStartToClose,
	timerActivityHeartbeat:       protocol.TimeoutTypeHeartbeat,
}

// activityAttemptTimerKinds 是随 attempt 更替的 Activity 超时 timer；schedule_to_close 贯穿全部 attempt。
// timerActivityTask 不在其中：它由写入新 attempt 的事务提交后的快路径挂上（早于提交后换 timer 的动作），按快照判定
// 陈旧，Activity 结束时随 stopActivityTimers 停掉。
var activityAttemptTimerKinds = []timerKind{
	timerActivityScheduleToStart,
	timerActivityStartToClose,
	timerActivityHeartbeat,
}

// timerRef 定位一个进程内 timer。run 级 timer 的 ScheduledEventID 为 0。
type timerRef struct {
	Kind             timerKind
	RunID            string
	ScheduledEventID int64
}

func activityTimerRef(kind timerKind, runID string, scheduledEventID int64) timerRef {
	return timerRef{Kind: kind, RunID: runID, ScheduledEventID: scheduledEventID}
}

// timerSet 保存进程内全部 timer 句柄，每个 timer 只有键与截止时间。
// 到期时先把条目摘除，再在锁外调用 fire；业务状态由 fire 重读持久化存储。
// 锁顺序：keyedMu -> timerSet.mu。fire 在未持 timerSet.mu 时执行，可以再取 keyedMu 与 Arm/Stop。
type timerSet struct {
	clock clock.Clock
	fire  func(timerRef)

	mu   sync.Mutex
	runs map[string]map[timerRef]*armedTimer
}

type armedTimer struct {
	deadline time.Time
	timer    clock.Timer
	// fn 非空时到期调用它，代替 timerSet.fire（ArmFunc）。
	fn func()
}

func newTimerSet(clk clock.Clock, fire func(timerRef)) *timerSet {
	return &timerSet{clock: clk, fire: fire, runs: make(map[string]map[timerRef]*armedTimer)}
}

// Arm 让 ref 在 deadline 到期，替换同键的旧 timer。deadline 已过时立即到期。
func (t *timerSet) Arm(ref timerRef, deadline time.Time) {
	t.ArmFunc(ref, deadline, nil)
}

// ArmFunc 同 Arm，到期时调用 fn 而不是 timerSet.fire：timer 需要带上键之外的数据（投递意图的快照）时使用。
// fn 为 nil 时与 Arm 相同。同键已挂着同一截止时间的 timer 时保留它（扫描器每轮重挂同一个事项，不重建 timer）。
func (t *timerSet) ArmFunc(ref timerRef, deadline time.Time, fn func()) {
	entry := &armedTimer{deadline: deadline, fn: fn}
	t.mu.Lock()
	defer t.mu.Unlock()
	run := t.runs[ref.RunID]
	if run == nil {
		run = make(map[timerRef]*armedTimer)
		t.runs[ref.RunID] = run
	}
	if old := run[ref]; old != nil {
		if old.deadline.Equal(deadline) {
			return
		}
		old.timer.Stop()
	}
	// 回调先取 t.mu，此时 entry.timer 已赋值、条目已登记。
	entry.timer = t.clock.AfterFunc(deadline.Sub(t.clock.Now()), func() {
		if !t.take(ref, entry) {
			return
		}
		if entry.fn != nil {
			entry.fn()
			return
		}
		t.fire(ref)
	})
	run[ref] = entry
}

// take 摘除到期条目；条目已被 Stop 或被新的 Arm 替换时返回 false。
func (t *timerSet) take(ref timerRef, entry *armedTimer) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	run := t.runs[ref.RunID]
	if run[ref] != entry {
		return false
	}
	t.remove(run, ref)
	return true
}

func (t *timerSet) remove(run map[timerRef]*armedTimer, ref timerRef) {
	delete(run, ref)
	if len(run) == 0 {
		delete(t.runs, ref.RunID)
	}
}

func (t *timerSet) Stop(refs ...timerRef) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, ref := range refs {
		run := t.runs[ref.RunID]
		if entry := run[ref]; entry != nil {
			entry.timer.Stop()
			t.remove(run, ref)
		}
	}
}

// StopRun 停掉一个 run 的全部 timer。
func (t *timerSet) StopRun(runID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, entry := range t.runs[runID] {
		entry.timer.Stop()
	}
	delete(t.runs, runID)
}

func (t *timerSet) StopAll() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, run := range t.runs {
		for _, entry := range run {
			entry.timer.Stop()
		}
	}
	t.runs = make(map[string]map[timerRef]*armedTimer)
}

// Deadline 返回 ref 待到期 timer 的截止时间。
func (t *timerSet) Deadline(ref timerRef) (time.Time, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	entry := t.runs[ref.RunID][ref]
	if entry == nil {
		return time.Time{}, false
	}
	return entry.deadline, true
}

// fireTimer 是全部进程内 timer 的到期入口。timer 只带键，各 handler 重读持久化状态后决定是否生效。
// timer 没有请求 ctx，用 Background。
func (s *Server) fireTimer(ref timerRef) {
	ctx := context.Background()
	switch ref.Kind {
	case timerWorkflowExecution:
		s.handleWorkflowTimeout(ref.RunID)
	case timerWorkflowRun:
		s.handleRunTimeout(ref.RunID)
	case timerWorkflowTaskRetry:
		s.handleWorkflowTaskRetryFired(ctx, ref.RunID)
	case timerWorkflowTaskTimeout:
		s.handleWorkflowTaskTimeoutFired(ctx, ref.RunID, ref.ScheduledEventID)
	case timerDurable:
		s.handleTimerFired(ctx, ref.RunID, ref.ScheduledEventID)
	case timerActivityTimeout:
		s.handleActivityTimeoutDue(ref.RunID, ref.ScheduledEventID)
	case timerStickyFallback:
		s.handleStickyFallbackDue(ctx, ref.RunID)
	default:
		if reason, ok := activityTimeoutKinds[ref.Kind]; ok {
			s.handleActivityTimeout(ref.RunID, ref.ScheduledEventID, reason)
		}
	}
}

// armNear 是提交副本的加速：deadline 落在扫描窗口（dueScanLookahead）之内时把 ref 挂到本进程，已过期的立即触发；更晚
// 的由扫描器在进入窗口时挂上。
func (s *Server) armNear(ref timerRef, deadline time.Time) {
	if deadline.Before(s.clock.Now().Add(dueScanLookahead)) {
		s.timers.Arm(ref, deadline)
	}
}

// armActivityTimeouts 按持久化状态排定该 Activity 当前生效、落在扫描窗口内的超时 timer（armNear），停掉已不适用的。
func (s *Server) armActivityTimeouts(st *execution.ActivityState) {
	for kind, reason := range activityTimeoutKinds {
		ref := activityTimerRef(kind, st.RunID, st.ScheduledEventID)
		if deadline, ok := execution.ActivityTimeoutDeadline(st, reason); ok {
			s.armNear(ref, deadline)
		} else {
			s.timers.Stop(ref)
		}
	}
}

func (s *Server) stopActivityAttemptTimers(runID string, scheduledEventID int64) {
	refs := make([]timerRef, 0, len(activityAttemptTimerKinds))
	for _, kind := range activityAttemptTimerKinds {
		refs = append(refs, activityTimerRef(kind, runID, scheduledEventID))
	}
	s.timers.Stop(refs...)
}

func (s *Server) stopActivityTimers(runID string, scheduledEventID int64) {
	s.stopActivityAttemptTimers(runID, scheduledEventID)
	s.timers.Stop(activityTimerRef(timerActivityScheduleToClose, runID, scheduledEventID),
		activityTimerRef(timerActivityTask, runID, scheduledEventID))
}

// handleWorkflowTaskRetryFired 在 WFT 失败退避到期后重调度，trace 接续最近一次 WorkflowTaskFailed。是否调度由
// execution.ScheduleBlockedRetry 在 state 行锁下判定：Run 仍 blocked 且持久化的重试时刻（BlockedRetryAt）已到、没有 open
// WFT 时调度；已不在 blocked（其他触发方已经调度过）或退避还没到（读到的是旧的重试时刻）时不写；到期却因 ConfigError
// 暂停而不能调度时清掉重试时刻。
func (s *Server) handleWorkflowTaskRetryFired(ctx context.Context, runID string) {
	if state, err := s.mgr.GetWorkflowExecutionState(runID); err == nil && state != nil {
		ctx = s.telemetry.extract(ctx, state.WorkflowTask.LastFailureTraceContext)
	}
	if err := s.runInTx(ctx, "schedule_blocked_retry", func(tx execution.ExecutionTx) error {
		_, err := execution.ScheduleBlockedRetry(tx, runID, s.workflowTaskScheduleOptions(ctx, nil))
		return err
	}); err != nil {
		s.logger.Error("reschedule workflow task after workflow task failure failed", "run_id", runID, "err", err)
	}
}
