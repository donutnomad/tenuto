package engine

import (
	"context"
	"errors"
	"fmt"

	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/dispatch"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// runScanPageSize 是全量扫描 Running Run 时每页的 Run 数（见 forEachRunningRunPage）。
const runScanPageSize = 200

// RecoverRunningWorkflows 是启动恢复：对 ListRecoveryRunIDs 选出的 Run 做启动补偿（给早于投递意图的版本留下的待领取
// 任务补行、审计漏调度的 WFT、补写升级后缺少的 Run 截止时间），再做一轮全量兜底（reconcileRunningRuns）。它不承担
// 定时：到期事项由扫描器（DueScanner）按到期列触发，进程内没有要重建的 timer，启动恢复失败不影响定时。任务的投递与
// 补投也不在这里：投递意图由扫描器按 fire_at 投递。代价与待处理的事项数、Running Run 的页数成正比，不逐个读空闲的
// Run。Run 缺少配置声明的截止时间时（升级到声明超时的 Program）只有候选 Run 在这里补写（restoreRunDeadlines）；与
// Temporal 相同，执行超时在 Run 启动时确定，升级不回填空闲 Run。
func (s *Server) RecoverRunningWorkflows(ctx context.Context) error {
	_, err := s.reconcileCandidates(ctx, reconcileStartup)
	return errors.Join(err, s.reconcileRunningRuns(ctx))
}

// reconcileMode 区分 reconcileRun 的两种调用方。
type reconcileMode uint8

const (
	// reconcileFull 是全量补偿。
	reconcileFull reconcileMode = iota
	// reconcileStartup 是启动恢复：另外补写升级后缺少的 Run 截止时间（restoreRunDeadlines）。
	reconcileStartup
)

// reconcileCandidates 对 ListRecoveryRunIDs 选出的 Run 逐个做 reconcileRun。单个 Run 失败不影响其余 Run，错误汇总返回；
// ctx 取消时停止。
func (s *Server) reconcileCandidates(ctx context.Context, mode reconcileMode) (dispatch.WorkflowDispatchResult, error) {
	var result dispatch.WorkflowDispatchResult
	runIDs, err := s.mgr.ListRecoveryRunIDs()
	errs := []error{err}
	for _, runID := range runIDs {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		dispatched, err := s.reconcileRun(ctx, runID, mode)
		if err != nil {
			errs = append(errs, fmt.Errorf("reconcile run %s: %w", runID, err))
		}
		result.WorkflowTasks += dispatched.WorkflowTasks
		result.ActivityTasks += dispatched.ActivityTasks
	}
	return result, errors.Join(errs...)
}

// reconcileRunningRuns 是全量兜底，供启动恢复与低频全量补偿（DispatchPendingTasks）使用：按游标逐页检查全部
// Running Run，只处理没有到期索引的崩溃窗口。有到期索引的事项（截止时间、timer、Activity、open 或待调度的 WFT、
// blocked）由 reconcileCandidates 处理。
//
//   - History 已终态而后续动作没做完：Run 的 Status 列保持 Running（见 reconcileClosedRun），execution state 已终态。
//   - 父 Run 已关闭而父关闭策略没有做完、父 Run 已请求取消而子 Run 的取消请求没有发出：由 Running 的子 Run 凭父 Run
//     的 execution state 与子关联补做（见 recoverParentLink）。
//   - 子 Run 未建、已落终态的子 Run 未传播给父 Run：由 Running 的父 Run 凭 open ChildWorkflowState 补做（见
//     recoverChildWorkflows）。
//
// 每页是固定的几条批量读取（Run 列表、页内 execution state、父 Run 的 execution state 与子关联、open 子关联与子 Run
// 的 execution state），与页内 Run 有没有待处理事项无关；只有需要补做的 Run 才逐个处理。接续 run（continue-as-new /
// 重试）与旧 run 的终态在同一个事务里提交，没有补建窗口。单个 run 失败不影响其余 run，错误汇总返回，未完成的补偿
// 留给下一轮；ctx 取消时停止。
func (s *Server) reconcileRunningRuns(ctx context.Context) error {
	var errs []error
	err := s.forEachRunningRunPage(ctx, func(runs []*execution.Run) {
		errs = append(errs, s.reconcileRunPage(ctx, runs))
	})
	return errors.Join(append(errs, err)...)
}

// reconcileRunPage 是 reconcileRunningRuns 的一页。
func (s *Server) reconcileRunPage(ctx context.Context, runs []*execution.Run) error {
	runIDs := make([]string, len(runs))
	for i, run := range runs {
		runIDs[i] = run.ID
	}
	states, err := s.mgr.ListWorkflowExecutionStates(runIDs)
	if err != nil {
		return err
	}
	var errs []error
	open := make([]*execution.Run, 0, len(runs))
	for _, run := range runs {
		state := states[run.ID]
		switch {
		case state == nil:
			errs = append(errs, fmt.Errorf("reconcile run %s: %w", run.ID, execution.ErrRunNotFound))
		case state.IsTerminal():
			if err := s.reconcileClosedRun(ctx, run); err != nil {
				errs = append(errs, fmt.Errorf("reconcile run %s: %w", run.ID, err))
			}
		case !state.HasWorkflowStarted:
			// Run 与它的 WorkflowStarted 同事务写入。
			errs = append(errs, fmt.Errorf("reconcile run %s: run has no WorkflowStarted event", run.ID))
		default:
			open = append(open, run)
		}
	}
	open, err = s.recoverParentLinks(ctx, open, states)
	errs = append(errs, err)
	openIDs := make([]string, len(open))
	for i, run := range open {
		openIDs[i] = run.ID
	}
	return errors.Join(append(errs, s.recoverChildWorkflows(ctx, openIDs...))...)
}

// recoverParentLinks 对 runs 里的子 Run 补做父侧处理（见 recoverParentLink），父 Run 的 execution state 与子关联
// 各一条批量读取；states 是 runs 自己的 execution state。返回没有被父关闭策略终止的 Run。父 Run 已被保留期删除时
// 子关联随之删除，不再处理。
func (s *Server) recoverParentLinks(ctx context.Context, runs []*execution.Run, states map[string]*execution.WorkflowExecutionState) ([]*execution.Run, error) {
	var parentIDs []string
	var keys []execution.ChildWorkflowKey
	for _, run := range runs {
		if run.ParentRunID != "" && run.ParentScheduledEventID != 0 {
			parentIDs = append(parentIDs, run.ParentRunID)
			keys = append(keys, execution.ChildWorkflowKey{RunID: run.ParentRunID, ScheduledEventID: run.ParentScheduledEventID})
		}
	}
	if len(keys) == 0 {
		return runs, nil
	}
	parents, err := s.mgr.ListWorkflowExecutionStates(parentIDs)
	if err != nil {
		return runs, err
	}
	links, err := s.mgr.GetChildWorkflowStates(keys)
	if err != nil {
		return runs, err
	}
	var errs []error
	remaining := make([]*execution.Run, 0, len(runs))
	for _, run := range runs {
		parent := parents[run.ParentRunID]
		link := links[execution.ChildWorkflowKey{RunID: run.ParentRunID, ScheduledEventID: run.ParentScheduledEventID}]
		if parent == nil || link == nil {
			remaining = append(remaining, run)
			continue
		}
		terminated, err := s.recoverParentLink(ctx, run, states[run.ID], parent, link)
		if err != nil {
			errs = append(errs, fmt.Errorf("reconcile run %s: %w", run.ID, err))
		}
		if !terminated {
			remaining = append(remaining, run)
		}
	}
	return remaining, errors.Join(errs...)
}

// forEachRunningRunPage 按 (created_at, id) 游标逐页列出 Running 的 run 交给 visit，不做计数。游标位置与
// 处理无关：处理让 run 离开 Running 时后续页不漂移。ctx 取消时返回它的错误。
func (s *Server) forEachRunningRunPage(ctx context.Context, visit func(runs []*execution.Run)) error {
	filter := execution.StoreListFilter{Statuses: []history.Status{history.StatusRunning}, Limit: runScanPageSize, SkipTotal: true}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		page, err := s.mgr.List(filter)
		if err != nil {
			return err
		}
		if len(page.Runs) == 0 {
			return nil
		}
		visit(page.Runs)
		cursor := execution.CursorOf(page.Runs[len(page.Runs)-1])
		filter.After = &cursor
		if len(page.Runs) < runScanPageSize {
			return ctx.Err()
		}
	}
}

// reconcileRun 把一个 run 的可恢复副作用补齐到与持久化状态一致，启动恢复与全量补偿共用（mode 见 reconcileMode），每一步
// 都幂等，返回补写的投递意图数。当前状态读 execution state；History 只在补齐已终态 run 的后续动作时读取。
//
// 任务不在这里投递：待领取的 WFT 与 Activity 都有投递意图，由扫描器按 fire_at 投递与补投。到期事项（Run 截止时间、
// timer、Activity 与 WFT 超时、WFT 失败退避）也不在这里：由扫描器按到期列触发。
func (s *Server) reconcileRun(ctx context.Context, runID string, mode reconcileMode) (dispatch.WorkflowDispatchResult, error) {
	var result dispatch.WorkflowDispatchResult
	run, err := s.mgr.Get(runID)
	if err != nil {
		return result, err
	}
	state, err := s.mgr.GetWorkflowExecutionState(runID)
	if err != nil {
		return result, err
	}
	if state.IsTerminal() {
		return result, s.reconcileClosedRun(ctx, run)
	}
	if run.Status != history.StatusRunning {
		return result, nil
	}
	// Run 与它的 WorkflowStarted 同事务写入。
	if !state.HasWorkflowStarted {
		return result, fmt.Errorf("run %s has no WorkflowStarted event", runID)
	}
	// 父 Run 已关闭而父关闭策略没有做完：先补做，被终止的子 Run 没有其余副作用要恢复。
	if terminated, err := s.recoverParentClosePolicy(ctx, run); err != nil || terminated {
		return result, err
	}
	if mode == reconcileStartup && (run.DeadlineAt == nil || run.RunDeadlineAt == nil) {
		if _, err := s.restoreRunDeadlines(runID); err != nil {
			return result, err
		}
	}
	// 依赖 state 快照的两步紧跟在读取之后，缩短与并发 WFT 处理之间的窗口。
	if result.WorkflowTasks, err = s.ensureWorkflowTaskIntent(run, state); err != nil {
		return result, err
	}
	if err := s.recoverWorkflowActivation(ctx, runID, state); err != nil {
		return result, err
	}
	// 子 Workflow 的恢复失败（例如子 Run 启动失败）留给下一轮，本轮继续给这个 run 的 Activity 补写投递意图。
	childErr := s.recoverChildWorkflows(ctx, runID)
	result.ActivityTasks, err = s.ensureActivityTaskIntents(run)
	return result, errors.Join(childErr, err)
}

// reconcileClosedRun 补齐 history 已终态的 run 的后续动作，最后才把终态写回 Run：
// Status 在此之前保持 Running，后续动作失败时下一轮扫描还能找到它。
// 终态事件的载荷（输出）取自 History。
func (s *Server) reconcileClosedRun(ctx context.Context, run *execution.Run) error {
	event, status, found, err := s.runtime.StatusEventFromHistory(run.ID)
	if err != nil {
		return err
	}
	acted, err := s.recoverClosedChildWorkflow(ctx, run, status)
	if acted {
		s.auditChildRepair(ctx, string(execution.RunTaskChildClose), run.ID, run.ParentScheduledEventID)
	}
	if err != nil {
		return err
	}
	if !found {
		return nil
	}
	if history.IsTerminalStatus(status) {
		s.runClosed(run.ID)
	}
	return s.reconcileRunStatus(ctx, run.ID, event, status)
}

// reconcileRunStatus 在事务内按锁下读到的 Run 写回 History 里最后一个生命周期事件的状态。
func (s *Server) reconcileRunStatus(ctx context.Context, runID string, event history.Event, status history.Status) error {
	return s.runInTx(ctx, "reconcile_run_status", func(tx execution.ExecutionTx) error {
		run, err := tx.GetRunForUpdate(runID)
		if err != nil {
			return err
		}
		return execution.ReconcileRunStatus(tx, run, event, status)
	})
}

// recoverWorkflowActivation 是审计（设计 §5）：WFT 的调度与事实同事务提交，「有新事实、没有 open WFT、不在 blocked」的
// Run 不再由写路径产生，只来自旧版本（事件已提交、随后的事务外调度失败）与升级混跑期间的旧副本。对这样的 Run 用一个只做
// 调度判定的事务补调度，真的写了投递意图时才记 WARN 与计数（tenuto.recovery.workflow_task_repairs，正常应恒为 0）：判定
// 为不调度的 Run（ConfigError 暂停、重试 Run 的首个 WFT 退避期内）不计。blocked 的 Run 不在这里：退避到期由扫描器按
// workflow_task_retry_at 触发。
func (s *Server) recoverWorkflowActivation(ctx context.Context, runID string, state *execution.WorkflowExecutionState) error {
	if !state.NeedsWorkflowTask() || state.Blocked.Blocked {
		return nil
	}
	// 重试 run 的首个 WFT 由 RetryBackoff timer 到期时调度，退避期内不提前补调度。
	scheduled, err := s.scheduleWorkflowTaskReporting(ctx, runID, execution.ScheduleWorkflowTaskOptions{RespectRetryBackoff: true})
	if scheduled {
		s.logger.Warn("run needed a workflow task but none was scheduled; scheduled it (expected only for runs written by an older version)",
			"run_id", runID)
		s.telemetry.recordWorkflowTaskRepair(ctx)
	}
	return err
}

// recoverChildWorkflows 崩溃恢复直读 ChildWorkflowState 求这些父 Run 仍 open 的子关联（不扫父 history），子 Run 的
// 存在与状态取自它的 execution state（与 Run 同事务创建）。无论几个父 Run 都是两条批量读取：
//
//	A. 子 Run 不存在（崩溃在建子 Run 前）→ 用 state 重建子 Run（startChildWorkflowRunWithRef）。
//	B. 子 Run 已存在且终态（崩溃在 propagate 前）→ recoverClosedChildWorkflow 补发父 close。
//
// 终态的 ChildWorkflowState 跳过（已 close，父已收到）。单个子关联失败不影响其余子关联，错误汇总返回。
func (s *Server) recoverChildWorkflows(ctx context.Context, parentRunIDs ...string) error {
	links, err := s.mgr.ListOpenChildWorkflowStates(parentRunIDs)
	if err != nil || len(links) == 0 {
		return err
	}
	childRunIDs := make([]string, 0, len(links))
	for _, link := range links {
		if link.ChildRunID != "" {
			childRunIDs = append(childRunIDs, link.ChildRunID)
		}
	}
	children, err := s.mgr.ListWorkflowExecutionStates(childRunIDs)
	if err != nil {
		return err
	}
	var errs []error
	for _, link := range links {
		repair, err := s.recoverChildWorkflow(ctx, link, children[link.ChildRunID])
		if repair != "" {
			s.auditChildRepair(ctx, repair, link.RunID, link.ScheduledEventID)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("recover child workflow %s of run %s: %w", link.ChildID, link.RunID, err))
		}
	}
	return errors.Join(errs...)
}

// auditChildRepair 记录恢复路径补做了一个子 Workflow 或关闭后动作（审计，与 recoverWorkflowActivation 同形）：这些动作与
// 产生事实的事务同事务写投递意图（child_start、child_cancel、child_close、parent_close_policy 行），由快路径与扫描器
// 完成，恢复路径找到仍要做的动作只来自没有写这些行的版本（滚动升级期间的旧副本、升级前的 Run），或与快路径并发的
// 窗口（快路径宽限 RunTaskFastPathGrace 之内）。动作幂等，补做之后记 WARN 与计数（tenuto.recovery.child_repairs，正常应恒为 0）。
func (s *Server) auditChildRepair(ctx context.Context, kind, runID string, scheduledEventID int64) {
	s.logger.Warn("recovery repaired a child workflow action that had no delivery intent (expected only for runs written by an older version)",
		"kind", kind, "run_id", runID, "scheduled_event_id", scheduledEventID)
	s.telemetry.recordChildRepair(ctx, kind)
}

// recoverChildWorkflow 恢复一个子关联；child 是子 Run 的 execution state，子 Run 不存在时为 nil。repair 是补做的动作种类
// （execution.RunTaskChildStart 建子 Run、RunTaskChildClose 传播子 Run 的终态），没有事可做时为空。
func (s *Server) recoverChildWorkflow(ctx context.Context, st *execution.ChildWorkflowState, child *execution.WorkflowExecutionState) (repair string, err error) {
	var childStatus history.Status
	if child != nil {
		childStatus = child.Status
	}
	switch execution.ChildRecoveryFor(st, child != nil, childStatus) {
	case execution.ChildRecoverySkip:
		return "", nil
	case execution.ChildRecoveryPropagateClose:
		// continue-as-new 的子 Run 由接续 Run 的终态传播，不读 Run。
		if childStatus == history.StatusContinuedAsNew {
			return "", nil
		}
		run, err := s.mgr.Get(st.ChildRunID)
		if err != nil {
			return "", err
		}
		acted, err := s.recoverClosedChildWorkflow(ctx, run, childStatus)
		return repairKind(acted, execution.RunTaskChildClose), err
	}
	// Run selected restart; engine resolves the pinned definition and starts it.
	configRef, err := s.workflowConfigRef(s.runNamespace(st.RunID), st.WorkflowType, st.WorkflowConfigVersion)
	if err != nil {
		return "", err
	}
	return string(execution.RunTaskChildStart), s.startChildWorkflowRunWithRef(ctx, parentChildRunRequest{
		parentRunID:      st.RunID,
		childID:          st.ChildID,
		childRunID:       st.ChildRunID,
		scheduledEventID: st.ScheduledEventID,
		input:            st.Input,
		configRef:        configRef,
	})
}

// repairKind 是 acted 为真时的动作种类，否则为空。
func repairKind(acted bool, kind execution.RunTaskKind) string {
	if !acted {
		return ""
	}
	return string(kind)
}

// recoverClosedChildWorkflow 把已终态的子 Run 的终态传播到父 Run；acted 报告是否有传播要做（传播本身按子关联状态判重）。
func (s *Server) recoverClosedChildWorkflow(ctx context.Context, run *execution.Run, status history.Status) (acted bool, err error) {
	action, needed, err := s.runtime.ChildCloseRecoveryActionFor(run, status)
	if err != nil || !needed {
		return false, err
	}
	return true, s.propagateChildWorkflowClose(ctx, run.ID, run.ParentRunID, action.EventType, action.Output, action.Reason, action.Failure)
}

// ensureWorkflowTaskIntent 给 open 且未 started 的 WFT 补写缺失的投递意图（INSERT IGNORE 语义，已有行不改），返回补写的
// 行数。投递意图与 WorkflowTaskScheduled 同事务提交，缺行只来自早于投递意图的版本；补写的行在 RunTaskRedeliveryBase 之后
// 由扫描器投递，那之前队列里已有的那份被领取时这行随之删除。暂停的 Run 没有投递意图（set-policy 恢复重写它）。补写的行
// 不带 trace context（trace 只是 sideband 元数据，不为它每次都读调度事件）。
func (s *Server) ensureWorkflowTaskIntent(run *execution.Run, state *execution.WorkflowExecutionState) (int, error) {
	open := state.OpenWorkflowTaskEventID
	if open == 0 || state.WorkflowTask.StartedScheduledEventID == open || run.ConfigError != "" {
		return 0, nil
	}
	return s.ensureRunTask(&execution.RunTask{
		RunTaskKey: execution.RunTaskKey{RunID: run.ID, Kind: execution.RunTaskWorkflowTask, ScheduledEventID: open},
		Namespace:  run.Namespace,
		FireAt:     s.clock.Now().Add(execution.RunTaskRedeliveryBase),
	})
}

// ensureRunTask 补写一行缺失的投递意图，返回写入的行数（0 或 1）。
func (s *Server) ensureRunTask(task *execution.RunTask) (int, error) {
	inserted, err := s.mgr.EnsureRunTask(task)
	if err != nil || !inserted {
		return 0, err
	}
	s.logger.Warn("pending task had no delivery intent; intent written (expected only for tasks scheduled by an older version)",
		"kind", string(task.Kind), "run_id", task.RunID, "scheduled_event_id", task.ScheduledEventID)
	return 1, nil
}

// ensureActivityTaskIntents 给缺少投递意图的 Scheduled Activity 补行（INSERT IGNORE 语义，已有行不改）：重试退避未到期的
// fire_at 为 NextAttemptAt，其余为 now + RunTaskRedeliveryBase，由扫描器投递。返回补写的行数。投递意图与写入 attempt
// 的事实同事务提交，缺行只来自早于投递意图的版本。
func (s *Server) ensureActivityTaskIntents(run *execution.Run) (int, error) {
	states, err := s.mgr.ListActivityStates(run.ID)
	if err != nil {
		return 0, err
	}
	now := s.clock.Now()
	count := 0
	for _, st := range states {
		if !st.IsScheduled() {
			continue
		}
		fireAt := now.Add(execution.RunTaskRedeliveryBase)
		if st.RetryBackoffPending(now) {
			fireAt = *st.NextAttemptAt
		}
		inserted, err := s.ensureRunTask(&execution.RunTask{
			RunTaskKey: execution.RunTaskKey{RunID: run.ID, Kind: execution.RunTaskActivityTask, ScheduledEventID: st.ScheduledEventID},
			Namespace:  run.Namespace,
			Attempt:    st.Attempt,
			Stamp:      st.Stamp,
			FireAt:     fireAt,
		})
		if err != nil {
			return count, err
		}
		count += inserted
	}
	return count, nil
}
