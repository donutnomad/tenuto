package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	tenutotel "github.com/donutnomad/tenuto/telemetry"

	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/definition"
	"github.com/donutnomad/tenuto/server/biz/domain/dispatch"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// PollWorkflowTask 取一个 workflow task lease。不再属于 open Workflow Task 的陈旧投递由 Server Ack 丢弃，
// 继续下一轮 poll；用循环而非递归，队列里堆积大量陈旧投递时栈深度恒定。
//
// 等待随 ctx、StopLongPolls 或 Worker session 关闭（ShutdownWorkerPolls）结束；取到 lease 之后的准备、领取与
// Ack/Nack 不随它们取消（见 pollWorkflowTaskOnce）。
func (s *Server) PollWorkflowTask(ctx context.Context) (protocol.TaskLease, error) {
	workerInfo, _ := protocol.WorkerInfoFrom(ctx)
	if err := dispatch.ValidateTaskWorkerIdentifiers(workerInfo.Identity, workerInfo.BuildID); err != nil {
		return protocol.TaskLease{}, err
	}
	ctx, cancel, err := s.taskPollContext(ctx)
	if err != nil {
		return protocol.TaskLease{}, err
	}
	defer cancel()
	for {
		polled, matched, err := s.pollWorkflowTaskOnce(ctx)
		if err != nil {
			return protocol.TaskLease{}, err
		}
		if !matched {
			// 暂停 Run 的 task 已被 Ack，继续下一轮 poll。
			continue
		}
		leaseCtx := context.WithoutCancel(ctx)
		lease, started, err := s.startWorkflowTask(leaseCtx, polled)
		if err != nil {
			if err := s.settlePrepareFailure(leaseCtx, polled.lease, err); err != nil {
				return protocol.TaskLease{}, err
			}
			continue
		}
		if started {
			return lease, nil
		}
		// 这份投递没有开始（WFT 已关闭、另一份投递正在执行、Run 已暂停或选版已变），已被 Ack 或 Nack，继续下一轮 poll。
	}
}

// settlePrepareFailure 处理准备 lease 时的失败，分类见 execution.ClassifyWorkflowTaskPrepareError。确定性失败（Run 的配置或
// 数据决定、每次准备都会重现）时 Run 以 ConfigError 暂停，Run 已不存在时直接丢弃任务；这两种情况都确认这份投递并返回 nil，
// 调用方继续下一轮 poll。暂时性失败原样返回 cause：投递不确认，由队列重投。
func (s *Server) settlePrepareFailure(ctx context.Context, lease protocol.TaskLease, cause error) error {
	switch execution.ClassifyWorkflowTaskPrepareError(cause) {
	case execution.PrepareFailurePauseRun:
		if err := s.pauseRunForPrepareFailure(ctx, lease.Task.RunID, cause); err != nil {
			return errors.Join(cause, err)
		}
	case execution.PrepareFailureDropTask:
		s.logger.Warn("workflow task dropped: run not found",
			slog.String("run_id", lease.Task.RunID),
			slog.Int64("scheduled_event_id", lease.Task.ScheduledEventID),
			slog.Any("err", cause),
		)
	default:
		return cause
	}
	if err := s.ackPausedWorkflowTask(ctx, lease); err != nil {
		return errors.Join(cause, err)
	}
	return nil
}

// pauseRunForPrepareFailure 在 workflow 的 keyed lock 下把准备失败的原因写成 Run 的 ConfigError。
func (s *Server) pauseRunForPrepareFailure(ctx context.Context, runID string, cause error) error {
	_, release, err := s.lockRunWorkflow(ctx, runID)
	if err != nil {
		return err
	}
	defer release()
	return s.pauseRun(runID, "workflow task cannot be prepared: "+cause.Error())
}

// polledWorkflowTask 是取到并补全了任务字段的 Workflow Task lease，以及它的 Program 版本所依据的升级候选。
//
// 领取沿用准备 lease 时在事务外读到的结果，不再重读：branch 取自 Run 创建后不变的 branch token；config 是
// 这次 lease 选中的 Program 版本的配置引用；state 是 execution state，两次读取之间没有本次领取自己的写入，沿用等价于
// 两次读取之间恰好没有并发写入，领取的事务按锁下读到的状态重新校验。state 为 nil 时领取前重新读取（准备时选版的
// 事务写过 Run，见 pollWorkflowTaskOnce）。
type polledWorkflowTask struct {
	lease      protocol.TaskLease
	workerInfo protocol.WorkerInfo
	candidate  execution.UpgradeCandidate
	branch     runBranch
	config     definition.WorkflowConfigRef
	state      *execution.WorkflowExecutionState
}

// pollWorkflowTaskOnce 取一个 lease 并补全其任务字段。matched=false 表示该 lease 属于暂停的 Run，
// 或准备时遇到确定性失败（都已 Ack），调用方应继续下一轮 poll。
//
// 任务字段按事务外读到的 Run 准备，Program 版本是 proposeWorkflowTaskProgram 的建议；领取的事务按锁下读到的 Run
// 重新确定（startWorkflowTask）。
func (s *Server) pollWorkflowTaskOnce(ctx context.Context) (polledWorkflowTask, bool, error) {
	workerInfo, _ := protocol.WorkerInfoFrom(ctx)
	s.recordWorkflowWorker(workerInfo, s.clock.Now())
	lease, err := s.dequeueWorkflowTask(ctx, workerInfo.Identity)
	if err != nil {
		return polledWorkflowTask{}, false, err
	}
	// lease 已在手：poll 的期限可能正好到期，此后的读取、Ack 与 Nack 都不能因此失败。Ack/Nack 失败时这份投递
	// 既不确认也不放回，要等队列的可见性超时（TaskQ 默认 60s）才再出现。领取成功的 lease 照常返回：Worker 的
	// HTTP 请求比服务端的 poll 期限活得久，仍会收到它。
	ctx = context.WithoutCancel(ctx)
	// 取到 lease 之后的失败经 settlePrepareFailure 分类：确定性失败不让同一个任务无限重投。
	unprepared := func(err error) (polledWorkflowTask, bool, error) {
		return polledWorkflowTask{}, false, s.settlePrepareFailure(ctx, lease, err)
	}
	run, runErr := s.mgr.Get(lease.Task.RunID)
	if runErr != nil {
		return unprepared(runErr)
	}
	session, taskExecutionState, stateErr := s.mgr.GetStickySession(run.ID)
	if stateErr != nil {
		return unprepared(stateErr)
	}
	pollState := &dispatch.WorkflowTaskState{
		ExecutionGeneration:  taskExecutionState.ExecutionGeneration,
		StickyGeneration:     session.Generation,
		StickyWorkerIdentity: session.WorkerIdentity,
	}
	// 已 started 的 Workflow Task 被重新投递时沿用 started 时选中的 Program 版本：
	// WorkflowTaskStarted 先到先得，提交时按它记录的版本校验。
	polled := polledWorkflowTask{workerInfo: workerInfo, state: taskExecutionState}
	proposal := execution.ProgramVersionChoice{
		Version:     taskExecutionState.WorkflowTaskProgramVersion(lease.Task.ScheduledEventID),
		ConfigError: run.ConfigError,
	}
	if proposal.Version == "" {
		polled.candidate, proposal = s.proposeWorkflowTaskProgram(run)
	}
	// ConfigError 是确定性配置/契约/target 冲突：任务不派发，暂停推进等待人工修复。UpgradeError 只是最近一次
	// 升级尝试的诊断，不阻塞重试。暂停在事务内按锁下读到的 Run 确认（选版判定的暂停随这个事务写入）；确认时 Run
	// 已被恢复，按事务内的选版继续准备。
	if proposal.ConfigError != "" {
		choice, err := s.chooseWorkflowTaskProgram(ctx, run.ID, lease.Task.ScheduledEventID, polled.candidate)
		if err != nil {
			return unprepared(err)
		}
		if choice.ConfigError != "" {
			if ackErr := s.ackPausedWorkflowTask(ctx, lease); ackErr != nil {
				return polledWorkflowTask{}, false, ackErr
			}
			return polledWorkflowTask{}, false, nil
		}
		proposal = choice
		// 选版的事务可能改过 Run 与 execution state：领取前重新读取。
		polled.state = nil
		if run, runErr = s.mgr.Get(run.ID); runErr != nil {
			return unprepared(runErr)
		}
	}
	polled.branch.treeID, polled.branch.branchID, polled.branch.err = runBranchInfoFromRun(run)
	lease.Task = dispatch.PrepareWorkflowTask(lease.Task, dispatch.WorkflowTaskRun{
		Namespace: run.Namespace, WorkflowID: run.WorkflowID, WorkflowType: run.WorkflowType,
		ProgramVersion: proposal.Version,
	}, dispatch.WorkflowTaskWorker{Identity: workerInfo.Identity, BuildID: workerInfo.BuildID}, pollState, history.ExecutorABIVersionV1)
	// 记在这里而非 dequeue 之后：暂停 Run 的 task 走上面的 Ack 分支直接丢弃，
	// 它们从未真正开始执行，不该算进 schedule-to-start 分布。
	s.telemetry.recordScheduleToStart(ctx, lease.Task, s.clock.Now())
	polled.lease = lease
	polled.config = runConfigRef(run, lease.Task.ProgramVersion)
	return polled, true, nil
}

// startWorkflowTask 完成 token 签发、fence 校验与 WorkflowTaskStarted 落库，started 为 true 时调用方把 lease
// 交给 Worker。Run 已终态或该 WFT 已关闭时这份投递已经陈旧：Server 直接 Ack 丢弃，返回 started=false。交给
// Worker 的陈旧投递在上报时被激活 fence 拒绝，Worker Nack 后队列无限重投。领取的事务按锁下读到的 Run
// 确定 Program 版本：Run 已暂停时 Server 确认丢弃这份投递，版本与 lease 准备的不同时 Nack 它重新准备，都返回
// started=false。同一个 open WFT 的另一份投递正在执行时，这份投递被激活 fence 拒绝：Server 直接 Ack 它，返回
// started=false。
func (s *Server) startWorkflowTask(ctx context.Context, polled polledWorkflowTask) (protocol.TaskLease, bool, error) {
	lease, workerInfo := polled.lease, polled.workerInfo
	state := polled.state
	if state == nil {
		var err error
		if state, err = s.mgr.GetWorkflowExecutionState(lease.Task.RunID); err != nil {
			return protocol.TaskLease{}, false, err
		}
	}
	scheduledEventID := lease.Task.ScheduledEventID
	var err error
	lease.Task.ActivationID = history.WorkflowActivationID(lease.Task)
	lease.Task, err = s.tokens.Attach(lease.Task)
	if err != nil {
		return protocol.TaskLease{}, false, err
	}
	if state.IsTerminal() || !state.WorkflowTaskOpen(scheduledEventID) {
		return protocol.TaskLease{}, false, s.wfQueue.Ack(ctx, lease)
	}
	if err := s.validateWorkflowTaskWorkerCapabilities(ctx, polled.config, lease, workerInfo); err != nil {
		return protocol.TaskLease{}, false, err
	}
	if polled.branch.err != nil {
		return protocol.TaskLease{}, false, polled.branch.err
	}
	tid, bid := polled.branch.treeID, polled.branch.branchID
	timeout := execution.WorkflowTaskStartToCloseTimeout(workerInfo.WorkflowTaskTimeout)
	now := s.clock.Now()
	var result execution.WorkflowTaskStartResult
	// 选版、激活与 WorkflowTaskStarted 同一事务提交：两者要么都写入，要么都不写入。
	if err := s.runInTx(ctx, "start_workflow_task", func(tx execution.ExecutionTx) error {
		var err error
		result, err = execution.StartWorkflowTask(tx, execution.WorkflowTaskStart{
			RunID: lease.Task.RunID, TreeID: tid, BranchID: bid, ScheduledEventID: scheduledEventID,
			ExecutionGeneration: lease.Task.ExecutionGeneration,
			ActivationID:        lease.Task.ActivationID,
			WorkerIdentity:      workerInfo.Identity, WorkerBuildID: workerInfo.BuildID,
			ProgramVersion: lease.Task.ProgramVersion, Candidate: polled.candidate,
			Timeout: timeout, Now: now,
		})
		return err
	}); err != nil {
		return protocol.TaskLease{}, false, err
	}
	if result.Choice.ConfigError != "" {
		// Run 已暂停（另一个事务暂停了它，或本次选版判定为配置错误）：这份投递不派发。
		if err := s.ackPausedWorkflowTask(ctx, lease); err != nil {
			return protocol.TaskLease{}, false, err
		}
		return protocol.TaskLease{}, false, nil
	}
	if result.Choice.Version != lease.Task.ProgramVersion {
		// 准备 lease 之后 Run 的策略或版本被另一个事务改过：放回队列，下一次领取按新的 Run 重新准备。
		if err := s.wfQueue.Nack(ctx, lease); err != nil {
			return protocol.TaskLease{}, false, err
		}
		return protocol.TaskLease{}, false, nil
	}
	if !result.Started {
		// 上面读到的 state 之后，这个 WFT 可能已被另一份投递完成：此时 Ack 丢弃这份投递。
		current, err := s.mgr.GetWorkflowExecutionState(lease.Task.RunID)
		if err != nil {
			return protocol.TaskLease{}, false, err
		}
		if current.IsTerminal() || !current.WorkflowTaskOpen(scheduledEventID) {
			return protocol.TaskLease{}, false, s.wfQueue.Ack(ctx, lease)
		}
		if current.CurrentActivationID == "" || current.CurrentActivationID == lease.Task.ActivationID {
			// 准备 lease 之后执行代数变了（Activity reset 或 reset）：放回队列，下一次领取按当前代数重新准备。不确认也不放回时，这份投递要等队列的可见性超时（TaskQ 默认 60s）才再出现。
			return protocol.TaskLease{}, false, s.wfQueue.Nack(ctx, lease)
		}
		// 另一份投递正在执行这个 WFT：交给 Worker 只会在完成时被激活 fence 拒绝后重投。由 Server 确认
		// 丢弃这份投递；正在执行的那份若没有完成，由 Server 侧的 start-to-close 超时重新调度。
		if err := s.wfQueue.Ack(ctx, lease); err != nil {
			return protocol.TaskLease{}, false, err
		}
		return protocol.TaskLease{}, false, nil
	}
	// 已领取：sticky 回落不再适用，停掉投递时挂的加速 timer，免得它 5 秒后空开一个加锁事务。
	s.stopStickyFallback(lease.Task.RunID, scheduledEventID)
	s.armWorkflowTaskTimeout(lease.Task.RunID, scheduledEventID, now.Add(timeout))
	return lease, true, nil
}

func (s *Server) validateWorkflowTaskWorkerCapabilities(ctx context.Context, config definition.WorkflowConfigRef, lease protocol.TaskLease, workerInfo protocol.WorkerInfo) error {
	// 校验本次 lease 实际选中的内容版本，而不是 Run 的 current：AutoUpgrade 候选若需要
	// 更高 wlang capability，必须在派发前 Nack 等有能力 worker，不能放行后让 WFT 失败重试。
	if err := ctx.Err(); err != nil {
		return err
	}
	wf, err := s.workflowConfigs.GetWorkflowConfig(config)
	if err != nil {
		return err
	}
	if err := wf.Program.ValidateCapabilities(workerInfo.WorkflowCapabilities); err != nil {
		if nackErr := s.wfQueue.Nack(ctx, lease); nackErr != nil {
			return errors.Join(err, fmt.Errorf("requeue incompatible workflow task: %w", nackErr))
		}
		return err
	}
	return nil
}

func (s *Server) PollActivityTask(ctx context.Context, taskQueue string) (protocol.TaskLease, error) {
	pollCtx, cancel, err := s.taskPollContext(ctx)
	if err != nil {
		return protocol.TaskLease{}, err
	}
	defer cancel()
	lease, err := s.actQueue.Dequeue(pollCtx, taskQueue)
	if err != nil {
		return protocol.TaskLease{}, err
	}
	s.telemetry.recordScheduleToStart(ctx, lease.Task, s.clock.Now())
	return lease, nil
}

// ackPausedWorkflowTask 确认丢弃暂停 Run 的投递。暂停的事务已删除这个 WFT 的投递意图，set-policy 恢复重写它。
func (s *Server) ackPausedWorkflowTask(ctx context.Context, lease protocol.TaskLease) error {
	return s.wfQueue.Ack(ctx, lease)
}

// AckWorkflowTask 确认 Worker 处理完的 WFT 投递，见 ackSettledLease。
func (s *Server) AckWorkflowTask(ctx context.Context, lease protocol.TaskLease) error {
	s.ackSettledLease(ctx, s.wfQueue, lease)
	return nil
}

func (s *Server) NackWorkflowTask(ctx context.Context, lease protocol.TaskLease) error {
	return s.wfQueue.Nack(ctx, lease)
}

// AckActivityTask 确认 Worker 处理完的 Activity 投递，见 ackSettledLease。
func (s *Server) AckActivityTask(ctx context.Context, lease protocol.TaskLease) error {
	s.ackSettledLease(ctx, s.actQueue, lease)
	return nil
}

// ackSettledLease 确认一份结局已经落库的投递；队列的确认失败只记 WARN，不返回给 Worker。
//
// Worker 只在这两种时刻确认：Server 已记下这份投递的结局（Activity 的 attempt started、WFT 的完成或失败上报、
// Server 交还 WFT 时的 WorkflowTaskTimedOut），或 Server 按已落库的状态判定这份投递不执行（BeginActivityTask
// 的 Execute=false）。确认只是清理队列：没有送达时（TaskQ 分区换主期间重试用完、租约属于旧的 ownership epoch）
// 任务在可见性超时后重新投递，Server 按落库的状态丢弃它——Activity 由 BeginActivityTask 按 stamp、attempt 与
// started 判定不执行，WFT 由 startWorkflowTask 按 WFT 是否仍 open 与激活 fence 判定。确认失败不改变结局，Worker
// 也没有可做的补救，应答 5xx 只会让 Worker 记一条错误。
func (s *Server) ackSettledLease(ctx context.Context, queue interface {
	Ack(context.Context, protocol.TaskLease) error
}, lease protocol.TaskLease) {
	if err := queue.Ack(ctx, lease); err != nil {
		s.logger.Warn("task queue ack failed; the queue redelivers the task after its visibility timeout and the server drops the redelivery",
			"task_type", lease.Task.Type, "run_id", lease.Task.RunID, "scheduled_event_id", lease.Task.ScheduledEventID,
			"attempt", lease.Task.Attempt, "err", err)
	}
}

func (s *Server) NackActivityTask(ctx context.Context, lease protocol.TaskLease) error {
	return s.actQueue.Nack(ctx, lease)
}

func (s *Server) runExists(runID string) bool {
	run, err := s.mgr.Get(runID)
	return err == nil && run != nil
}

func (s *Server) runNamespace(runID string) string {
	run, err := s.mgr.Get(runID)
	if err != nil || run == nil {
		return protocol.DefaultNamespace
	}
	return protocol.NormalizeNamespace(run.Namespace)
}

// runHeader 返回 Run 的 header，它启动的其他 Run 继承同样的值。
func (s *Server) runHeader(runID string) (map[string]string, error) {
	run, err := s.mgr.Get(runID)
	if err != nil {
		return nil, err
	}
	return run.Header, nil
}

// validateWorkflowTaskToken 校验 ctx 里的 task token 属于 run 的这个 WFT；fence 按 states 读到的 execution state 判定。
func (s *Server) validateWorkflowTaskToken(ctx context.Context, run *execution.Run, scheduledEventID int64, states interface {
	GetWorkflowExecutionState(runID string) (*execution.WorkflowExecutionState, error)
}) error {
	token := protocol.WorkflowTaskTokenFrom(ctx)
	if token == "" {
		return protocol.InvalidRequestf("workflow task token is required")
	}
	task, err := s.tokens.Decode(token)
	if err != nil {
		return err
	}
	if err := execution.ValidateWorkflowTaskToken(task, run.ID, scheduledEventID, states); err != nil {
		return err
	}
	return dispatch.ValidateTaskNamespace(task, run.Namespace)
}

// DispatchPendingTasks 是全量补偿：对 ListRecoveryRunIDs 选出的 Run 做 reconcileRun（含给早于投递意图的版本留下的
// 待领取任务补行），再逐页做没有到期索引的兜底（reconcileRunningRuns），返回本轮补写的投递意图数。补写的行由扫描器投递。单个 run 失败计入返回的 error，不影响其余 run。每页 Running Run 是固定的几条批量查询，reconciler 按
// ReconcileFullScanInterval 低频调用，HTTP 的 dispatch-pending 也经这里。
func (s *Server) DispatchPendingTasks(ctx context.Context) (dispatch.WorkflowDispatchResult, error) {
	result, err := s.reconcileCandidates(ctx, reconcileFull)
	return result, errors.Join(err, s.reconcileRunningRuns(ctx))
}

// workflowTaskScheduleOptions 是本 Server 的 WFT 调度参数：当前时刻、ctx 的 trace 与 WFT 失败退避；run 是事务内读到的
// Run（可以为 nil）。
func (s *Server) workflowTaskScheduleOptions(ctx context.Context, run *execution.Run) execution.ScheduleWorkflowTaskOptions {
	return execution.ScheduleWorkflowTaskOptions{
		Run: run, Now: s.clock.Now(), TraceContext: s.telemetry.inject(ctx),
		BackoffBase: s.wftBackoffBase, BackoffCap: s.wftBackoffCap,
	}
}

// ensureWorkflowTask 在产生事实的事务末尾按 execution.EnsureWorkflowTaskScheduled 调度 Workflow Task；写入的投递意图
// 由 runInTx 在提交后投递。
func (s *Server) ensureWorkflowTask(ctx context.Context, tx execution.ExecutionTx, runID string, run *execution.Run) error {
	_, err := execution.EnsureWorkflowTaskScheduled(tx, runID, s.workflowTaskScheduleOptions(ctx, run))
	return err
}

// scheduleWorkflowTask 用一个只做调度判定的事务调度 Workflow Task：恢复补偿这类没有新事实的场合使用（WFT 失败退避到期
// 走 execution.ScheduleBlockedRetry）。mode 只取 Resume 与 RespectRetryBackoff，其余参数取本 Server 的。
func (s *Server) scheduleWorkflowTask(ctx context.Context, runID string, mode execution.ScheduleWorkflowTaskOptions) error {
	_, err := s.scheduleWorkflowTaskReporting(ctx, runID, mode)
	return err
}

// scheduleWorkflowTaskReporting 同 scheduleWorkflowTask，另外报告事务是否写了 WFT 的投递意图（判定为不调度时为 false）。
func (s *Server) scheduleWorkflowTaskReporting(ctx context.Context, runID string, mode execution.ScheduleWorkflowTaskOptions) (bool, error) {
	var scheduled bool
	err := s.runInTx(ctx, "schedule_workflow_task", func(tx execution.ExecutionTx) error {
		opts := s.workflowTaskScheduleOptions(ctx, nil)
		opts.Resume, opts.RespectRetryBackoff = mode.Resume, mode.RespectRetryBackoff
		task, err := execution.EnsureWorkflowTaskScheduled(tx, runID, opts)
		scheduled = task != nil
		return err
	})
	return scheduled && err == nil, err
}

// intentTx 记下事务写入的投递意图（WFT 与 Activity），供提交后的快路径投递。死锁重放的每一次尝试用新的 intentTx。
type intentTx struct {
	execution.ExecutionTx
	tasks []*execution.RunTask
}

func (t *intentTx) UpsertRunTask(task *execution.RunTask) error {
	if err := t.ExecutionTx.UpsertRunTask(task); err != nil {
		return err
	}
	t.tasks = slices.DeleteFunc(t.tasks, func(other *execution.RunTask) bool { return other.RunTaskKey == task.RunTaskKey })
	t.tasks = append(t.tasks, task)
	return nil
}

func (t *intentTx) DeleteRunTask(key execution.RunTaskKey) error {
	t.tasks = slices.DeleteFunc(t.tasks, func(task *execution.RunTask) bool { return task.RunTaskKey == key })
	return t.ExecutionTx.DeleteRunTask(key)
}

func (t *intentTx) DeleteRunTasks(runID string) error {
	t.tasks = slices.DeleteFunc(t.tasks, func(task *execution.RunTask) bool { return task.RunID == runID })
	return t.ExecutionTx.DeleteRunTasks(runID)
}

// capturingIntents 包装 fn，返回的 intents 在事务成功后是本事务（最后一次尝试）写入的投递意图。
func capturingIntents(fn func(execution.ExecutionTx) error) (wrapped func(execution.ExecutionTx) error, intents func() []*execution.RunTask) {
	var last *intentTx
	return func(tx execution.ExecutionTx) error {
			last = &intentTx{ExecutionTx: tx}
			return fn(last)
		}, func() []*execution.RunTask {
			if last == nil {
				return nil
			}
			return last.tasks
		}
}

// runTaskLocalTimerWindow 是快路径给延迟的投递意图挂本地 timer 的窗口：fire_at 在这之内的由提交副本按时投递，更远的
// 留给扫描器（DueScanner）在 fire_at 之后的一轮投递。两倍扫描间隔，与设计 D12 的扫描窗口相同。
const runTaskLocalTimerWindow = 2 * DefaultDueScanInterval

// deliverRunTasks 是投递意图的快路径：事务提交后立即投递本事务写入的意图。WFT 意图直接投递；Activity 意图按
// state 重建任务后投递，重试退避未到期的延迟行见 deliverActivityTask。投递之后记一次投递（RecordRunTaskDelivery），
// 行一直留到领取它的事务删除；没有被领取时由扫描器在补投等待到期后再投。
func (s *Server) deliverRunTasks(ctx context.Context, tasks []*execution.RunTask) {
	ctx = context.WithoutCancel(ctx)
	for _, task := range tasks {
		switch task.Kind {
		case execution.RunTaskWorkflowTask:
			s.settleRunTaskDelivery(task, s.dispatchWorkflowTask(ctx, workflowTaskOfIntent(task)))
		case execution.RunTaskActivityTask:
			s.deliverActivityTask(ctx, task)
		case execution.RunTaskExternalSignal, execution.RunTaskExternalUpdate:
			s.deliverExternalTask(task)
		}
	}
}

// workflowTaskOfIntent 是 WFT 投递意图对应的队列任务；sticky 路由在投递时解析。
func workflowTaskOfIntent(task *execution.RunTask) protocol.Task {
	return protocol.Task{
		Namespace:        task.Namespace,
		Type:             protocol.TaskTypeWorkflow,
		RunID:            task.RunID,
		ScheduledEventID: task.ScheduledEventID,
		TraceContext:     cloneStringMap(task.TraceContext),
	}
}

// settleRunTaskDelivery 记下一次投递：成功时按投递意图的快照记一次投递（RecordRunTaskDelivery 的 CAS，下次补投在
// RunTaskRedeliveryWait 之后），失败时把意图推后 RunTaskFastPathGrace 并记下错误（DeferRunTask），由扫描器重试。快照之后
// 行已被领取、重写或由另一方记过投递时 CAS 不命中，不改行。
func (s *Server) settleRunTaskDelivery(seen *execution.RunTask, err error) {
	now := s.clock.Now()
	if err != nil {
		s.logger.Error("task dispatch failed; the due scanner retries it",
			slog.String("kind", string(seen.Kind)),
			slog.String("run_id", seen.RunID),
			slog.Int64("scheduled_event_id", seen.ScheduledEventID),
			slog.Any("err", err),
		)
		if deferErr := s.mgr.DeferRunTask(seen.RunTaskKey, now.Add(execution.RunTaskFastPathGrace), err.Error()); deferErr != nil {
			s.logger.Warn("defer task intent failed", slog.String("run_id", seen.RunID), slog.Any("err", deferErr))
		}
		return
	}
	next := now.Add(execution.RunTaskRedeliveryWait(seen.Deliveries + 1))
	if _, err := s.mgr.RecordRunTaskDelivery(seen, next, now); err != nil {
		s.logger.Warn("record task delivery failed", slog.String("run_id", seen.RunID), slog.Any("err", err))
	}
}

// deliverActivityTask 是 Activity 投递意图的快路径：读 ActivityState，按 ActivityTaskFromState 重建任务（README 不变式 7）
// 后投递。seen 是写入这行的事务里的快照。
//
//   - attempt 已开始、已结束，或已被更新的 attempt / stamp 取代（与 seen 不同）：什么也不做，新的那行由写它的事务投递；
//   - 重试退避未到期（延迟行）：NextAttemptAt 在 runTaskLocalTimerWindow 之内时挂本地 timer（timerActivityTask）到期再走
//     这里，更远的留给扫描器；进程重启丢掉的 timer 同样由扫描器在 fire_at 之后投递；
//   - 否则立即投递。
func (s *Server) deliverActivityTask(ctx context.Context, seen *execution.RunTask) {
	st, ok, err := s.mgr.GetActivityState(seen.RunID, seen.ScheduledEventID)
	if err != nil {
		s.logger.Error("read activity state for delivery failed; the due scanner delivers it",
			slog.String("run_id", seen.RunID), slog.Int64("scheduled_event_id", seen.ScheduledEventID), slog.Any("err", err))
		return
	}
	if !ok || !activityIntentCurrent(st, seen) {
		return
	}
	now := s.clock.Now()
	if st.RetryBackoffPending(now) {
		if st.NextAttemptAt.Sub(now) <= runTaskLocalTimerWindow {
			s.timers.ArmFunc(activityTimerRef(timerActivityTask, seen.RunID, seen.ScheduledEventID), *st.NextAttemptAt, func() {
				s.deliverActivityTask(context.Background(), seen)
			})
		}
		return
	}
	s.settleRunTaskDelivery(seen, s.dispatchActivityState(ctx, st))
}

// activityIntentCurrent 报告 Activity 的投递意图 seen 是否仍对应 state 里待领取的 attempt：Scheduled，且 attempt、stamp
// 与意图相同。
func activityIntentCurrent(st *execution.ActivityState, seen *execution.RunTask) bool {
	return st.IsScheduled() && st.Stamp == seen.Stamp && st.Attempt == seen.Attempt
}

// dispatchTimeout 是一次入队（投进 TaskQ 的 Workflow 或 Activity 队列）的期限。入队是对分区 owner 的一次 RPC，健康时是毫秒级；
// owner 失联（网络分区、半开连接、owner 的数据库停滞）时 RPC 没有应答也没有错误，没有期限就一直等到连接恢复：持有 Workflow 级
// 锁与到期触发槽位（dueFireConcurrency）的 handler 停在提交后的快路径里，十几个这样的 handler 就让整个 leader 的到期事项
// 不再触发。超时按入队失败处理：投递意图推后 RunTaskFastPathGrace，由扫描器重投（重投按 round-robin 重新选分区；超时但其实成功的入队
// 多出的那份，在领取时按 state 丢弃）。
const dispatchTimeout = 2 * time.Second

func (s *Server) dispatchWorkflowTask(ctx context.Context, task protocol.Task) (err error) {
	task.Type = protocol.TaskTypeWorkflow
	task = dispatch.NormalizeTask(task)
	startedAt := s.clock.Now()
	ctx, cancel := context.WithTimeout(ctx, dispatchTimeout)
	defer cancel()
	ctx, span := s.telemetry.start(ctx, "DispatchWorkflowTask", tenutotel.TaskSpanAttributes(task)...)
	defer func() {
		s.telemetry.recordDispatch(ctx, task, dispatchOutcome(err), s.clock.Now().Sub(startedAt))
		tenutotel.FinishSpan(span, err)
	}()
	return s.dispatcher.DispatchWorkflow(ctx, task)
}

func (s *Server) dispatchActivityTask(ctx context.Context, task protocol.Task) (err error) {
	task.Type = protocol.TaskTypeActivity
	task = dispatch.NormalizeTask(task)
	startedAt := s.clock.Now()
	ctx, cancel := context.WithTimeout(ctx, dispatchTimeout)
	defer cancel()
	ctx, span := s.telemetry.start(ctx, "DispatchActivityTask", tenutotel.TaskSpanAttributes(task)...)
	defer func() {
		s.telemetry.recordDispatch(ctx, task, dispatchOutcome(err), s.clock.Now().Sub(startedAt))
		tenutotel.FinishSpan(span, err)
	}()
	return s.dispatcher.DispatchActivity(ctx, task)
}

func dispatchOutcome(err error) string {
	if err != nil {
		return "error"
	}
	return "success"
}
