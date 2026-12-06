package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

const (
	// DefaultDueScanInterval 是扫描的间隔（统一设计 D12）：提交副本在投递前退出时，任务最多晚 RunTaskFastPathGrace 加
	// 一个间隔投出；leader 切换时到期事项最多晚锁 TTL 加一个间隔触发。
	DefaultDueScanInterval = 2 * time.Second
	// dueScanLookahead 是到期事项的窗口（两个扫描间隔）：每轮把 now + dueScanLookahead 之前到期的事项挂到本进程的
	// timer gate 上，事项在到期前至少被一轮挂上、按截止时间精确触发；提交副本只为窗口内到期的事项挂加速 timer（armNear）。
	dueScanLookahead = 2 * DefaultDueScanInterval
	// dueScanLimit 是一轮扫描读取的投递意图上限；没处理完的留给下一轮。
	dueScanLimit = 500
	// dueItemLimit 是一轮扫描每种到期事项读取的上限；没读到的留给下一轮（已过期的立即触发）。
	dueItemLimit = 1000
	// dueFireConcurrency 是扫描器挂上的到期事项同时触发的上限：一批事项同时到期时 handler 事务不超过这么多。
	dueFireConcurrency = 16
	// unindexedDueScanEvery 与 unindexedDueLimit：每这么多轮按 state 现算一次缺到期列的行（ListUnindexedDueRunIDs，
	// 默认间隔下约 30 秒），每次至多这么多个 Run。这一项只为滚动升级期间上一版本副本写下的行存在，下一版本删除。
	unindexedDueScanEvery = 15
	unindexedDueLimit     = 500
	// unknownRunTaskKindDelay 是不认识种类的行每次推后的时长：这样的行每分钟至多记一次 WARN，也不堵在到期列表的队头。
	unknownRunTaskKindDelay = time.Minute
)

// DueScanner 是到期事项与投递意图的唯一兜底触发方：每隔 Interval 做一次 ScanDue。MySQL 后端经 leader 选主（锁名
// workflow:due-scanner-v2，与全量补偿的 workflow:reconciler 不同），只有 leader 副本扫描；内存后端与内嵌的
// assembly.Engine 在本进程运行。租约切换瞬间两个副本可能同时扫描：同一行投递意图被投两份，多出的那份在领取时按
// state 丢弃；同一个到期事项被两边触发，由 handler 在 state 行锁下判定只生效一次。
type DueScanner struct {
	Server   *Server
	Interval time.Duration
}

func (DueScanner) Name() string { return "workflow-due-scanner" }

// Start 运行两个独立的循环，ctx 取消且两者都返回后返回：到期事项（armDueItems，含 sticky schedule-to-start 期限；每
// unindexedDueScanEvery 轮含第一轮另外按 state 现算一次缺到期列的行，ScanUnindexedDue）与到期投递意图的补投
// （scanDeliveries）。两个循环都立即扫描一轮（进程启动或刚成为 leader 时，已到期的事项不再等一个间隔），之后每隔 Interval 扫描；
// 一边慢（例如大批投递入队）不推后另一边。
func (d DueScanner) Start(ctx context.Context) error {
	interval := d.Interval
	if interval <= 0 {
		interval = DefaultDueScanInterval
	}
	round := 0
	scanItems := func(ctx context.Context) {
		if _, err := d.Server.armDueItems(d.Server.clock.Now()); err != nil {
			d.Server.logger.Error("workflow due item scan incomplete", "err", err)
		}
		if round%unindexedDueScanEvery == 0 {
			if _, err := d.Server.ScanUnindexedDue(); err != nil {
				d.Server.logger.Error("workflow unindexed due scan incomplete", "err", err)
			}
		}
		round++
	}
	scanDeliveries := func(ctx context.Context) {
		if _, err := d.Server.scanDeliveries(ctx, d.Server.clock.Now()); err != nil {
			d.Server.logger.Error("workflow due delivery scan incomplete", "err", err)
		}
	}
	var wg sync.WaitGroup
	for _, scan := range []func(context.Context){scanItems, scanDeliveries} {
		wg.Go(func() {
			scan(ctx)
			runEvery(ctx, interval, scan)
		})
	}
	wg.Wait()
	return nil
}

// DueScanResult 统计一轮兜底扫描。
type DueScanResult struct {
	// DueItems 是挂到本进程 timer gate 上的到期事项数（窗口内到期的与已过期的）。
	DueItems int
	// Delivered 是投出的任务数；Stale 是按 state 判定已陈旧并删除的投递意图数。
	Delivered int
	Stale     int
	// ChildActions 是做完并删行的子 Workflow 与关闭后动作（child_start、child_cancel、child_close、parent_close_policy）数。
	ChildActions int
}

// ScanDue 是一轮扫描：先把窗口内到期的事项（含 sticky schedule-to-start 期限）挂到本进程的 timer gate 上
// （armDueItems），再读 fire_at 已到的投递意图（至多 dueScanLimit 条），逐行按 state 判定陈旧（scanRunTask）：陈旧的删除，其余投递并记一次投递，下一次补投在 RunTaskRedeliveryWait 之后。单行失败不影响
// 其余行，错误汇总返回。
//
// 到期的行来自：提交副本在快路径投递前退出（立即行的 fire_at 是提交时刻加 RunTaskFastPathGrace）、投递失败的推后、
// 超出本地 timer 窗口的 Activity 重试退避与契约拒绝的退避、投递之后迟迟没有被领取（队列里丢失或在等空闲 Worker）。
func (s *Server) ScanDue(ctx context.Context) (DueScanResult, error) {
	now := s.clock.Now()
	armed, armErr := s.armDueItems(now)
	result, err := s.scanDeliveries(ctx, now)
	result.DueItems = armed
	return result, errors.Join(armErr, err)
}

// scanDeliveries 是一轮扫描里投递意图的部分：到期投递意图的补投（见 ScanDue）。
func (s *Server) scanDeliveries(ctx context.Context, now time.Time) (DueScanResult, error) {
	var result DueScanResult
	var errs []error
	tasks, err := s.mgr.ListDueRunTasks(now, dueScanLimit)
	if err != nil {
		return result, err
	}
	var backlogWorkflow, backlogActivity int
	for _, task := range tasks {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		if execution.IsChildRunTask(task.Kind) {
			// 失败的退避由 scanChildRunTask 自己记账，不走下面的固定推后。
			done, err := s.scanChildRunTask(ctx, task, now)
			if err != nil {
				errs = append(errs, fmt.Errorf("scan %s intent of run %s at event %d: %w", task.Kind, task.RunID, task.ScheduledEventID, err))
			} else if done {
				result.ChildActions++
			}
			continue
		}
		delivered, stale, err := s.scanRunTask(ctx, task, now)
		if err != nil {
			errs = append(errs, fmt.Errorf("scan %s intent of run %s at event %d: %w", task.Kind, task.RunID, task.ScheduledEventID, err))
			// 推后出错的行：fire_at 升序的列表里它不再排在队头，挡住后面到期的行。
			if deferErr := s.mgr.DeferRunTask(task.RunTaskKey, now.Add(execution.RunTaskFastPathGrace), err.Error()); deferErr != nil {
				errs = append(errs, deferErr)
			}
			continue
		}
		if stale {
			result.Stale++
		}
		if !delivered {
			continue
		}
		result.Delivered++
		if !unclaimedRedelivery(task) {
			continue
		}
		s.logger.Warn("task dispatched but not claimed; redelivering",
			slog.String("kind", string(task.Kind)),
			slog.String("run_id", task.RunID),
			slog.Int64("scheduled_event_id", task.ScheduledEventID),
			slog.Int("deliveries", task.Deliveries),
			slog.Any("last_delivered_at", task.LastDeliveredAt),
		)
		if task.Kind == execution.RunTaskWorkflowTask {
			backlogWorkflow++
		} else {
			backlogActivity++
		}
	}
	s.telemetry.recordBacklog(ctx, backlogWorkflow, backlogActivity)
	return result, errors.Join(errs...)
}

// unclaimedRedelivery 报告扫描投出的 task 是不是「投递过、补投等待到期仍没有被领取」的补投：投递过（Deliveries > 0），
// 且上一次投递之后没有被推后（LastError 为空）。DeferRunTask 写 LastError（契约拒绝的退避、入队失败、
// 扫描出错），RecordRunTaskDelivery 清空它，所以被推后的行到期再投不算投递丢失。只有这种补投记 WARN 与 backlog 计数，
// 两种 kind 同一口径。
func unclaimedRedelivery(task *execution.RunTask) bool {
	return task.Deliveries > 0 && task.LastError == ""
}

// scanRunTask 处理一行到期的投递意图 task（扫描时的快照）：
//
//   - WFT：Run 已不存在或已终态、WFT 已关闭（!WorkflowTaskOpen）、已 started、Run 因 ConfigError 暂停 → 陈旧；
//   - Activity：state 不存在、不是 Scheduled、attempt 或 stamp 与行不同 → 陈旧；重试退避还没到（副本间时钟偏差）→ 推后到
//     NextAttemptAt；
//   - 子 Workflow 与关闭后动作的四种 kind 不经过这里（scanChildRunTask）；
//   - 不认识的 kind（更新版本的副本写下的种类）→ 记 WARN，推后 unknownRunTaskKindDelay；
//   - 否则投递，并按快照记一次投递（settleRunTaskDelivery）。
//
// 陈旧的行用 DeleteStaleRunTask 按快照删除：判定之后行被重新写入或记过投递时不删。
func (s *Server) scanRunTask(ctx context.Context, task *execution.RunTask, now time.Time) (delivered, stale bool, err error) {
	switch task.Kind {
	case execution.RunTaskWorkflowTask:
		current, err := s.workflowTaskIntentCurrent(task)
		if err != nil {
			return false, false, err
		}
		if !current {
			return false, true, s.deleteStaleRunTask(task)
		}
		err = s.dispatchWorkflowTask(ctx, workflowTaskOfIntent(task))
		s.settleRunTaskDelivery(task, err)
		return err == nil, false, nil
	case execution.RunTaskActivityTask:
		st, ok, err := s.mgr.GetActivityState(task.RunID, task.ScheduledEventID)
		if err != nil {
			return false, false, err
		}
		if !ok || !activityIntentCurrent(st, task) {
			return false, true, s.deleteStaleRunTask(task)
		}
		if st.RetryBackoffPending(now) {
			return false, false, s.mgr.DeferRunTask(task.RunTaskKey, *st.NextAttemptAt, "retry backoff pending")
		}
		err = s.dispatchActivityTask(ctx, s.activityTaskFromState(st))
		s.settleRunTaskDelivery(task, err)
		return err == nil, false, nil
	default:
		// 子 Workflow 与关闭后动作的种类由 scanChildRunTask 处理；这里是更新版本写下的、本版本不认识的种类。新种类只在全部副本
		// 升级到认识它的版本之后才写入，这里是混跑时的双保险。
		s.logger.Warn("task intent of an unknown kind; deferred (written by a newer server version?)",
			slog.String("kind", string(task.Kind)), slog.String("run_id", task.RunID), slog.Int64("scheduled_event_id", task.ScheduledEventID))
		return false, false, s.mgr.DeferRunTask(task.RunTaskKey, now.Add(unknownRunTaskKindDelay), "unknown run task kind")
	}
}

// workflowTaskIntentCurrent 报告 WFT 的投递意图 task 是否仍对应待领取的 WFT：Run 运行中且没有暂停、WFT 仍 open 且没有
// started。Run 已不存在时返回 false。
func (s *Server) workflowTaskIntentCurrent(task *execution.RunTask) (bool, error) {
	state, err := s.mgr.GetWorkflowExecutionState(task.RunID)
	if errors.Is(err, execution.ErrRunNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if state.IsTerminal() || !state.WorkflowTaskOpen(task.ScheduledEventID) || state.WorkflowTask.StartedScheduledEventID == task.ScheduledEventID {
		return false, nil
	}
	run, err := s.mgr.Get(task.RunID)
	if errors.Is(err, execution.ErrRunNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return run.ConfigError == "", nil
}

// deleteStaleRunTask 按快照删除一行陈旧的投递意图。
func (s *Server) deleteStaleRunTask(task *execution.RunTask) error {
	if _, err := s.mgr.DeleteStaleRunTask(task); err != nil {
		return err
	}
	s.logger.Debug("stale task intent deleted",
		slog.String("kind", string(task.Kind)), slog.String("run_id", task.RunID), slog.Int64("scheduled_event_id", task.ScheduledEventID))
	return nil
}

// armDueItems 读出 now + dueScanLookahead 之前到期的事项（每种至多 dueItemLimit 条），挂到本进程的 timer gate 上
// （armDue）：窗口内的按截止时间触发，已过期的立即触发。每轮重读、同键替换，handler 改变了到期列（触发生效、心跳推后
// Activity 超时、WFT 再次 started）之后下一轮按新值重挂或不再读出。返回挂上的事项数。
func (s *Server) armDueItems(now time.Time) (int, error) {
	items, err := s.mgr.ListDueItems(now.Add(dueScanLookahead), dueItemLimit)
	if err != nil {
		return 0, err
	}
	armed := 0
	for _, item := range items {
		ref, ok := dueItemTimerRef(item)
		if !ok {
			s.logger.Warn("due item of an unknown kind; skipped", slog.String("kind", string(item.Kind)), slog.String("run_id", item.RunID))
			continue
		}
		s.armDue(ref, item.Deadline)
		armed++
	}
	return armed, nil
}

// dueItemTimerRef 把到期事项映射到 timer gate 的键。Run 截止时间、timer、WFT 超时与 sticky 回落与提交副本的加速 timer
// 同键（同键替换）；Activity 超时用 timerActivityTimeout（扫描器只知道最早生效的截止时间，到期时按 state 判定是哪一类）。
func dueItemTimerRef(item execution.DueItem) (timerRef, bool) {
	ref := timerRef{RunID: item.RunID, ScheduledEventID: item.ScheduledEventID}
	switch item.Kind {
	case execution.DueRunExecutionTimeout:
		ref = timerRef{Kind: timerWorkflowExecution, RunID: item.RunID}
	case execution.DueRunTimeout:
		ref = timerRef{Kind: timerWorkflowRun, RunID: item.RunID}
	case execution.DueTimer:
		ref.Kind = timerDurable
	case execution.DueActivityTimeout:
		ref.Kind = timerActivityTimeout
	case execution.DueWorkflowTaskTimeout:
		ref.Kind = timerWorkflowTaskTimeout
	case execution.DueWorkflowTaskRetry:
		ref = timerRef{Kind: timerWorkflowTaskRetry, RunID: item.RunID}
	case execution.DueStickyFallback:
		ref.Kind = timerStickyFallback
	default:
		return timerRef{}, false
	}
	return ref, true
}

// armDue 把扫描器读到的到期事项挂到 timer gate 上：到期时经 fireDue 在有界并发下触发。事项已到期、正在排队或执行
// handler（在途）时不再挂：timer 到期时条目已摘除，积压期间下一轮扫描读到同一个事项不会再起一个触发。
func (s *Server) armDue(ref timerRef, deadline time.Time) {
	if s.dueInFlight.contains(ref) {
		return
	}
	s.timers.ArmFunc(ref, deadline, func() { s.fireDue(ref) })
}

// fireDue 在 dueFireSlots 的并发上限内触发一个到期事项：一批事项同时到期时，handler 事务最多 dueFireConcurrency 个
// 同时执行，其余的 timer goroutine 排队等待，扫描循环不被阻塞。从排队起到 handler 返回，事项登记为在途（armDue 跳过
// 它）；同一个事项已在途时这次触发直接返回。槽位满时记 WARN（限频）与计数 tenuto.due.fire_saturated。
func (s *Server) fireDue(ref timerRef) {
	if !s.dueInFlight.add(ref) {
		return
	}
	defer s.dueInFlight.remove(ref)
	select {
	case s.dueFireSlots <- struct{}{}:
	default:
		s.reportDueFireSaturated()
		s.dueFireSlots <- struct{}{}
	}
	defer func() { <-s.dueFireSlots }()
	s.fireTimer(ref)
}

// dueFireSaturatedLogInterval 是触发槽位满时 WARN 的最小间隔。
const dueFireSaturatedLogInterval = 10 * time.Second

// reportDueFireSaturated 记一次「到期事项等待触发槽位」：计数每次都记，WARN 每 dueFireSaturatedLogInterval 至多一条。
func (s *Server) reportDueFireSaturated() {
	s.telemetry.recordDueFireSaturated(context.Background())
	now := s.clock.Now()
	last := s.dueSaturatedLoggedAt.Load()
	if last != 0 && now.Sub(time.Unix(0, last)) < dueFireSaturatedLogInterval {
		return
	}
	if s.dueSaturatedLoggedAt.CompareAndSwap(last, now.UnixNano()) {
		s.logger.Warn("due item triggers are waiting for a free slot; the due scanner leader is behind",
			slog.Int("concurrency", dueFireConcurrency), slog.Int("in_flight", s.dueInFlight.len()))
	}
}

// dueInFlightSet 是正在排队或执行 handler 的到期事项（键为 timerRef）。
type dueInFlightSet struct {
	mu   sync.Mutex
	refs map[timerRef]struct{}
}

func newDueInFlightSet() *dueInFlightSet { return &dueInFlightSet{refs: make(map[timerRef]struct{})} }

// add 登记 ref，已在途时返回 false。
func (d *dueInFlightSet) add(ref timerRef) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.refs[ref]; ok {
		return false
	}
	d.refs[ref] = struct{}{}
	return true
}

func (d *dueInFlightSet) remove(ref timerRef) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.refs, ref)
}

func (d *dueInFlightSet) contains(ref timerRef) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, ok := d.refs[ref]
	return ok
}

func (d *dueInFlightSet) len() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.refs)
}

// ScanUnindexedDue 按 state 现算缺到期列的行（ListUnindexedDueRunIDs，至多 unindexedDueLimit 个 Run）并挂到 timer gate
// 上：已 started 的 open WFT 的超时（WorkflowTaskTimeoutDeadline）、blocked 的 Run 的重试时刻（BlockedRetryAt）。这样的行
// 只来自滚动升级期间不写到期列的上一版本副本；返回挂上的事项数。下一版本删除（见 TODO.md）。
func (s *Server) ScanUnindexedDue() (int, error) {
	runIDs, err := s.mgr.ListUnindexedDueRunIDs(unindexedDueLimit)
	if err != nil || len(runIDs) == 0 {
		return 0, err
	}
	states, err := s.mgr.ListWorkflowExecutionStates(runIDs)
	if err != nil {
		return 0, err
	}
	armed := 0
	for _, runID := range runIDs {
		state := states[runID]
		if state == nil {
			continue
		}
		if scheduledEventID, deadline, ok := state.WorkflowTaskTimeoutDeadline(); ok {
			s.armDue(workflowTaskTimeoutRef(runID, scheduledEventID), deadline)
			armed++
		}
		if retryAt, blocked := state.BlockedRetryAt(s.wftBackoffBase, s.wftBackoffCap); blocked {
			s.armDue(timerRef{Kind: timerWorkflowTaskRetry, RunID: runID}, retryAt)
			armed++
		}
	}
	if armed > 0 {
		s.logger.Info("due items without due columns armed (rows written by an older version)", "runs", len(runIDs), "items", armed)
	}
	return armed, nil
}
