package engine

import (
	"context"
	"errors"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// LeaseAction 是 withWorkflowLease 中 fn 返回的"后续动作"声明（对标 Temporal UpdateWorkflowAction）。
// fn 只描述意图，由骨架在同一事务的末尾统一执行——保持 fn 体纯业务。
type LeaseAction struct {
	// ScheduleWFT 表示需要调度一次 WorkflowTask（仅当 run 仍 Running），见 execution.EnsureWorkflowTaskScheduled。Run 已有
	// open WFT 时它不写任何东西：WFT 已 started 时 fn 写下的事实进了缓冲区，由这个 WFT 的关闭事务 flush 后调度下一个
	// WFT，这里既不调度也不重投。
	ScheduleWFT bool
	// AfterSignal 表示这次调度由 Signal 触发：重试 Run 仍在首个 Workflow Task 的退避期内时不调度，
	// 见 execution.ScheduleWorkflowTaskOptions.RespectRetryBackoff。
	AfterSignal bool
}

// resolveRun 加载请求寻址的 Run，规则见 execution.ResolveRun。它在事务之外读取，只供读路径使用；写路径经
// resolveRunRef 寻址，在事务内用 ExecutionTx.GetRunForUpdate 读取 Run。
func (s *Server) resolveRun(namespace, workflowID, runID string) (*execution.Run, error) {
	return execution.ResolveRun(s.mgr, namespace, workflowID, runID)
}

// runRef 是 Run 创建后不再改变的字段。事务之外的读取只用它们寻址、取 keyed lock 与派发；写事务依据的 Run 字段
// （状态、策略、配置错误、当前内容版本）在事务内用 ExecutionTx.GetRunForUpdate 读取。
type runRef struct {
	ID, Namespace, WorkflowID, WorkflowType string
	// branch 是 Run 的 History 分支，事务外取出后可以带进写事务。
	branch runBranch
}

func refOf(run *execution.Run) runRef {
	return runRef{ID: run.ID, Namespace: run.Namespace, WorkflowID: run.WorkflowID, WorkflowType: run.WorkflowType, branch: branchOf(run)}
}

// resolveRunRef 按 execution.ResolveRun 的规则解析请求寻址的 Run，返回它不变的字段。
func (s *Server) resolveRunRef(namespace, workflowID, runID string) (runRef, error) {
	run, err := s.resolveRun(namespace, workflowID, runID)
	if err != nil {
		return runRef{}, err
	}
	return refOf(run), nil
}

// runRefOf 读取 runID 不变的字段。
func (s *Server) runRefOf(runID string) (runRef, error) {
	run, err := s.mgr.Get(runID)
	if err != nil {
		return runRef{}, err
	}
	return refOf(run), nil
}

// lockRunWorkflow 拿 runID 所属 (namespace, workflowID) 的 keyed lock，err 为 nil 时调用方负责 release。
func (s *Server) lockRunWorkflow(ctx context.Context, runID string) (runRef, func(), error) {
	ref, err := s.runRefOf(runID)
	if err != nil {
		return runRef{}, nil, err
	}
	release, err := s.keyedMu.Lock(ctx, workflowLockKey(ref.Namespace, ref.WorkflowID))
	if err != nil {
		return runRef{}, nil, err
	}
	return ref, release, nil
}

// maxCurrentRunLeaseAttempts 是按 Workflow ID 寻址的写请求在 current Run 换掉之后重新解析的总次数上限
// （对标 Temporal consistency_checker 的 getCurrentWorkflowLease）。
const maxCurrentRunLeaseAttempts = 3

// errLeasedCurrentRunClosed 表示按 Workflow ID 解析出的 Run 在事务内读到时已经结束：另一个副本在解析之后提交了
// continue-as-new、失败重试或 reset。事务回滚，调用方在事务外重新解析 current。
var errLeasedCurrentRunClosed = errors.New("leased current run is closed")

// withWorkflowLease 是写操作的统一骨架（对标 Temporal GetAndUpdateWorkflowWithNew）。
//
// 流程：拿 per-(namespace, workflowID) 锁 → 锁内解析 current（runID=="" 时，防解析后漂移）→ 在 RunInTx 内用
// GetRunForUpdate 读取 run 并调 fn 原子写回，同一事务末尾按 LeaseAction 调度 WFT → 提交后投递 → defer release。fn 拿到的
// run 是持有 execution state 行锁时读到的，其它副本已提交的改动都在里面。
//
// ⚠️ key 用 workflowLockKey(namespace, workflowID)（per-(namespace, workflowID) 粒度）：
// 覆盖"解析 current → 操作"全窗口，且 reset 的 base+current 同属一个 (namespace, workflowID)，
// 一把锁全覆盖，天然无 ABBA 死锁；不同 namespace 下的同名 workflowID 互不阻塞。
//
// Run 按 resolveRun 的规则寻址：不属于请求 namespace（或给出的 workflowID）的 Run 与不存在一样。调用方给出
// runID 时，锁 key 取这个 Run 自己的 (namespace, workflowID)：只带 runID 的请求与同一 Workflow 的其它写操作
// 因此争同一把锁。
//
// keyed lock 只在本进程内互斥。没给 runID 时，事务内读到的 Run 已经结束，说明另一个副本在解析之后关闭了它：
// 在事务外重新解析 current，换成另一个 Run 时重试整个 lease（最多 maxCurrentRunLeaseAttempts 次）；current 没变
// 时 fn 照常处理这个已结束的 Run。
func (s *Server) withWorkflowLease(ctx context.Context, namespace, workflowID, runID string,
	fn func(tx execution.ExecutionTx, run *execution.Run) (LeaseAction, error)) error {
	if runID != "" {
		ref, err := s.resolveRunRef(namespace, workflowID, runID)
		if err != nil {
			return err
		}
		namespace, workflowID = ref.Namespace, ref.WorkflowID
	}
	release, err := s.keyedMu.Lock(ctx, workflowLockKey(namespace, workflowID)) // 拿锁
	if err != nil {
		return err
	}
	defer release()

	// 没给 runID 时在锁内解析 current，本进程内解析与写入之间 current 不会变。
	ref, err := s.resolveRunRef(namespace, workflowID, runID)
	if err != nil {
		return err
	}

	var act LeaseAction
	for attempt := 1; ; attempt++ {
		checkCurrent := runID == "" && attempt <= maxCurrentRunLeaseAttempts
		txErr := s.runInTx(ctx, "workflow_lease", func(tx execution.ExecutionTx) error {
			act = LeaseAction{} // 死锁重放与换 current 重试时上一次尝试的结果作废。
			run, e := tx.GetRunForUpdate(ref.ID)
			if e != nil {
				return e
			}
			if checkCurrent && history.IsTerminalStatus(run.Status) {
				return errLeasedCurrentRunClosed
			}
			if act, e = fn(tx, run); e != nil || !act.ScheduleWFT {
				return e
			}
			opts := s.workflowTaskScheduleOptions(ctx, run)
			opts.RespectRetryBackoff = act.AfterSignal
			_, e = execution.EnsureWorkflowTaskScheduled(tx, run.ID, opts)
			return e
		})
		if !errors.Is(txErr, errLeasedCurrentRunClosed) {
			if txErr != nil {
				return txErr
			}
			break
		}
		current, e := s.resolveRunRef(namespace, workflowID, "")
		if e != nil {
			return e
		}
		if current.ID == ref.ID {
			// current 没变：按现状处理这个已结束的 Run。
			attempt = maxCurrentRunLeaseAttempts
		}
		ref = current
	}
	return nil
}

// ensureStartedThenAcceptUpdate 是 UpdateWithStart 的原子内核。在 per-(namespace, workflowID) keyed lock 内：
//   - 该 Workflow ID 没有进行中的 Run → 新 Run、current CAS、WorkflowStarted 与 UpdateAccepted 写入同一个事务；
//   - 已有进行中的 Run → 复用它，只写 UpdateAccepted（updateID 已记录时返回记录的结果）。
//
// updateID 已记录在刚结束的 current Run 上时，这次调用是一次重试：返回记录的结果，不启动新 Run。externalRequestID 的含义见
// updateWithStart。
// 队列调度和 timer 注册在提交完成后执行；long-poll 等待在锁外，由调用方负责。
func (s *Server) ensureStartedThenAcceptUpdate(
	ctx context.Context, namespace, workflowType, workflowID string,
	startInput map[string]any,
	updateName, updateID string,
	args protocol.Payloads,
	existing recordedUpdate,
	result *protocol.WorkflowUpdateResult,
	externalRequestID string,
) (runID string, err error) {
	release, err := s.keyedMu.Lock(ctx, workflowLockKey(namespace, workflowID)) // 拿锁：覆盖 start + accept 全窗口
	if err != nil {
		return "", err
	}
	defer release()

	for attempt := 1; ; attempt++ {
		runID, err = s.startOrAcceptUpdate(ctx, namespace, workflowType, workflowID, startInput, updateName, updateID, args,
			existing, result, externalRequestID, attempt < maxCurrentRunLeaseAttempts)
		if !retryWithStart(err, attempt) {
			return runID, err
		}
	}
}

// startOrAcceptUpdate 是 ensureStartedThenAcceptUpdate 的一次尝试。checkCurrent 时复用的 Run 在事务内已经结束
// （另一个副本在解析之后关闭了它）返回 errLeasedCurrentRunClosed，调用方重新解析 current。
func (s *Server) startOrAcceptUpdate(
	ctx context.Context, namespace, workflowType, workflowID string,
	startInput map[string]any,
	updateName, updateID string,
	args protocol.Payloads,
	existing recordedUpdate,
	result *protocol.WorkflowUpdateResult,
	externalRequestID string,
	checkCurrent bool,
) (string, error) {
	plan, currentID, err := s.planStart(ctx, namespace, workflowType, workflowID, startInput, execution.InitiatorEnums.Workflow)
	if err != nil {
		return "", err
	}
	if plan != nil {
		// 锁外读到的记录只在读它的 Run 仍是 current 时算数：current 在读取之后换成了别的 Run 时，那个 Run 上没有这个 Update。
		if existing.runID != plan.expectedCurrent && plan.expectedCurrent != "" {
			// 读取记录之后 current 换过：在将被接替的 Run 上重新查，它可能就是同一个 updateID 启动的。
			existing = s.lookupUpdate(namespace, "", plan.expectedCurrent, updateID)
		}
		if record, ok := existing.on(plan.expectedCurrent); ok {
			*result = execution.RecordedUpdateResult(plan.expectedCurrent, updateID, record)
			return plan.expectedCurrent, nil
		}
		if err := s.commitStart(ctx, plan, func(tx execution.ExecutionTx) error {
			accepted, _, e := execution.AcceptOrReuseUpdate(tx, plan.run, plan.treeID, plan.branchID, updateName, updateID, externalRequestID, args, history.WorkflowUpdateRecord{}, false)
			*result = accepted
			if e != nil || externalRequestID == "" {
				return e
			}
			return execution.RecordExternalUpdateRun(tx, externalRequestID, plan.run.ID)
		}); err != nil {
			return "", err
		}
		return plan.run.ID, nil
	}

	if txErr := s.runInTx(ctx, "workflow_lease", func(tx execution.ExecutionTx) error {
		current, e := tx.GetRunForUpdate(currentID)
		if e != nil {
			return e
		}
		if e := execution.RequireCurrentRunOf(current, namespace, workflowID); e != nil {
			return e
		}
		if checkCurrent && history.IsTerminalStatus(current.Status) {
			return errLeasedCurrentRunClosed
		}
		if e := requireWorkflowType(current, workflowType); e != nil {
			return e
		}
		treeID, branchID, e := runBranchInfoFromRun(current)
		if e != nil {
			return e
		}
		record, hasRecord := existing.on(currentID)
		accepted, sched, e := execution.AcceptOrReuseUpdate(tx, current, treeID, branchID, updateName, updateID, externalRequestID, args, record, hasRecord)
		if e != nil {
			return e
		}
		if externalRequestID != "" {
			if e := execution.RecordExternalUpdateRun(tx, externalRequestID, currentID); e != nil {
				return e
			}
		}
		*result = accepted
		if !sched {
			return nil
		}
		return s.ensureWorkflowTask(ctx, tx, currentID, current)
	}); txErr != nil {
		return "", txErr
	}
	return currentID, nil
}

// ensureStartedThenSignal 是 SignalWithStart 的原子内核。在 per-(namespace, workflowID) keyed lock 内：
//   - requestID 已经生效（见 signalWithStartByRequest）→ 返回第一次的 Run 与 Signal 事件 ID，不启动、不再记 Signal；
//   - 该 Workflow ID 没有进行中的 Run → 新 Run、current CAS、WorkflowStarted（记下 requestID）与 WorkflowSignaled
//     写入同一个事务；
//   - 已有进行中的 Run → 复用它，只写 WorkflowSignaled，并调度 Workflow Task（重试 Run 的退避期内也立即调度）。
//
// requestID 非空时是启动与 Signal 的幂等键（Signal 一侧见 execution.RecordSignal）；为空时调用方重试会多记一条
// WorkflowSignaled，Run 已结束时还会启动新 Run。
func (s *Server) ensureStartedThenSignal(
	ctx context.Context, namespace, workflowType, workflowID string,
	startInput map[string]any,
	signalName, requestID string, signalInput map[string]any,
) (runID string, eventID int64, err error) {
	release, err := s.keyedMu.Lock(ctx, workflowLockKey(namespace, workflowID)) // 拿锁：覆盖 start + signal 全窗口
	if err != nil {
		return "", 0, err
	}
	defer release()

	for attempt := 1; ; attempt++ {
		runID, eventID, err = s.startOrSignal(ctx, namespace, workflowType, workflowID, startInput, signalName, requestID, signalInput,
			attempt < maxCurrentRunLeaseAttempts)
		if !retryWithStart(err, attempt) {
			return runID, eventID, err
		}
	}
}

// retryWithStart 报告 WithStart 的这次尝试是否输给了并发的启动或关闭：复用的 Run 在事务内已经结束，或 current 指针的
// CAS 输给另一个启动（不持有同一把 keyed lock 的 StartWorkflow 或另一个副本）。重新解析 current 即可复用胜出的 Run。
func retryWithStart(err error, attempt int) bool {
	return attempt < maxCurrentRunLeaseAttempts &&
		(errors.Is(err, errLeasedCurrentRunClosed) || errors.Is(err, execution.ErrCurrentRunConflict))
}

// startOrSignal 是 ensureStartedThenSignal 的一次尝试，checkCurrent 的含义同 startOrAcceptUpdate。
func (s *Server) startOrSignal(
	ctx context.Context, namespace, workflowType, workflowID string,
	startInput map[string]any,
	signalName, requestID string, signalInput map[string]any,
	checkCurrent bool,
) (runID string, eventID int64, err error) {
	plan, currentID, err := s.planStart(ctx, namespace, workflowType, workflowID, startInput, execution.InitiatorEnums.Workflow)
	if err != nil {
		return "", 0, err
	}
	// 幂等判断读这次尝试要接替或复用的 current：提交时的 current CAS 与行锁保证它没有再换过。
	resolved := currentID
	if plan != nil {
		resolved = plan.expectedCurrent
	}
	if runID, eventID, err := s.signalWithStartByRequest(resolved, requestID); err != nil || runID != "" {
		return runID, eventID, err
	}
	if plan != nil {
		plan.started.WorkflowStarted.RequestID = requestID
		if err := s.commitStart(ctx, plan, func(tx execution.ExecutionTx) error {
			id, e := execution.RecordSignal(tx, plan.run, plan.treeID, plan.branchID, signalName, requestID, signalInput)
			eventID = id
			return e
		}); err != nil {
			return "", 0, err
		}
		return plan.run.ID, eventID, nil
	}

	if txErr := s.runInTx(ctx, "signal_with_start", func(tx execution.ExecutionTx) error {
		eventID = 0 // 死锁重放时上一次尝试的结果作废。
		current, e := tx.GetRunForUpdate(currentID)
		if e != nil {
			return e
		}
		if e := execution.RequireCurrentRunOf(current, namespace, workflowID); e != nil {
			return e
		}
		if checkCurrent && history.IsTerminalStatus(current.Status) {
			return errLeasedCurrentRunClosed
		}
		if e := requireWorkflowType(current, workflowType); e != nil {
			return e
		}
		// runBranchInfoFromRun 是纯内存版（不走 mgr.Get），避免在 RunInTx 内重入存储导致死锁。
		treeID, branchID, e := runBranchInfoFromRun(current)
		if e != nil {
			return e
		}
		if eventID, e = execution.RecordSignal(tx, current, treeID, branchID, signalName, requestID, signalInput); e != nil {
			return e
		}
		// 同事务调度（已有 open WFT 时不写）。重试 Run 的退避期内也立即调度：同 Temporal
		// signalwithstartworkflow 在 EnableSignalWithStartWorkflowTaskBackoff 默认关闭时的行为，与普通 Signal 不同。
		return s.ensureWorkflowTask(ctx, tx, currentID, current)
	}); txErr != nil {
		return "", 0, txErr
	}
	return currentID, eventID, nil
}

// requireWorkflowType 要求复用的进行中 Run 与请求的 Workflow Type 一致。
func requireWorkflowType(run *execution.Run, workflowType string) error {
	if got := run.WorkflowType; got != workflowType {
		return protocol.InvalidRequestf("workflow %q is running type %q, requested %q", run.WorkflowID, got, workflowType)
	}
	return nil
}
