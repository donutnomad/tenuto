package execution

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
)

// ============================================
// Workflow Task 调度
// ============================================
// WFT 调度意图与让 Run 需要它的事实同事务提交：产生事实的事务在末尾调用 EnsureWorkflowTaskScheduled，需要 WFT 时
// 同事务追加 WorkflowTaskScheduled 并写 WFT 的投递意图（outbox 行）；没有事务外的调度。提交后由引擎的快路径投递，
// 领取它的事务（StartWorkflowTask）删除这行。
// ============================================

// ScheduleWorkflowTaskOptions 是一次调度判定的参数。
type ScheduleWorkflowTaskOptions struct {
	// Run 是本事务 GetRunForUpdate 读到的 Run（可以带本事务的改动）；为 nil 时在需要调度时读取。
	Run *Run
	// Now 是投递意图的写入时刻，FireAt = Now + RunTaskFastPathGrace。
	Now time.Time
	// TraceContext 写进 WorkflowTaskScheduled 与投递意图。
	TraceContext map[string]string
	// BackoffBase、BackoffCap 是 WFT 失败退避的参数（见 WorkflowExecutionState.BlockedRetryAt）；非正时取默认值。
	BackoffBase, BackoffCap time.Duration
	// Resume 用于 WFT 失败退避到期与 set-policy 恢复：不看 blocked 退避，Run 运行中就调度（没有待处理的事实也调度）；
	// 已有 open 且未 started 的 WFT 时重写它的投递意图（暂停时删掉了它）。
	Resume bool
	// RespectRetryBackoff 用于 Signal 与恢复补偿：重试 Run 仍在首个 WFT 的退避期内（PendingOnWorkflowTaskBackoff）时
	// 不调度，事实留在 History 里由退避到期的 WFT 一并处理，与 Temporal signalworkflow 的
	// createWorkflowTask := !IsWorkflowPendingOnWorkflowTaskBackoff() 一致。取消请求、Update 与 SignalWithStart 不看退避。
	RespectRetryBackoff bool
}

// RunTaskFastPathGrace 是新写入的立即投递意图的 FireAt 距写入时刻的宽限：提交副本的快路径正常时，扫描器在这之前
// 看不到它。
const RunTaskFastPathGrace = 2 * time.Second

// EnsureWorkflowTaskScheduled 在产生事实的事务末尾调用（在本事务全部 state / Activity / timer / child 读写之后，
// outbox 行是锁层级的叶子）：Run 需要 WFT 且允许调度时追加 WorkflowTaskScheduled 并 upsert WFT 的投递意图，返回写入的
// 意图供提交后的快路径投递；不需要或不允许时返回 nil。Run 已不存在时返回满足 errors.Is(err, ErrRunNotFound) 的错误。
//
// 判定（逐条搬自原先事务外的 scheduleWorkflowTask、resumeWorkflowTask、appendWorkflowTask 与
// scheduleWorkflowTaskAfterSignal）：
//   - Run 不在 Running，或因 ConfigError 暂停：不调度。暂停期间到达的事实留在 History 里，set-policy 恢复时统一处理；
//   - 已有 open WFT：不写（未 started 的那份意图仍在；started 期间到达的事实进了缓冲区，由这个 WFT 的关闭事务 flush
//     之后按 ActivationPending 调度）；Resume 时重写
//     未 started 的那份意图；
//   - 没有待处理的事实（NeedsWorkflowTask 为假）且不在 blocked、不是 Resume：不调度；
//   - blocked 且退避未到期（Resume 除外）：不调度，事实由退避到期的重试一并处理，与 Temporal 在 WFT 失败后保留
//     transient WFT、新事件并入下一次尝试一致；
//   - RespectRetryBackoff 且 PendingOnWorkflowTaskBackoff：不调度。
func EnsureWorkflowTaskScheduled(tx ExecutionTx, runID string, opts ScheduleWorkflowTaskOptions) (*RunTask, error) {
	state, err := tx.GetWorkflowExecutionStateForUpdate(runID)
	if err != nil {
		return nil, err
	}
	if state.Status != history.StatusRunning {
		return nil, nil
	}
	open := state.OpenWorkflowTaskEventID
	if open != 0 && (!opts.Resume || state.WorkflowTask.StartedScheduledEventID == open) {
		return nil, nil
	}
	if open == 0 && !opts.Resume {
		retryAt, blocked := state.BlockedRetryAt(opts.BackoffBase, opts.BackoffCap)
		if blocked && retryAt.After(opts.Now) {
			return nil, nil
		}
		if !blocked && !state.WorkflowTask.ActivationPending {
			return nil, nil
		}
	}
	run := opts.Run
	if run == nil {
		if run, err = tx.GetRunForUpdate(runID); err != nil {
			return nil, err
		}
	}
	if run.ConfigError != "" {
		return nil, nil
	}
	if open != 0 {
		return upsertWorkflowTaskIntent(tx, run, open, opts)
	}
	if opts.RespectRetryBackoff && !state.HadOrHasWorkflowTask() {
		timers, err := tx.ListTimerStates(runID)
		if err != nil {
			return nil, err
		}
		if state.PendingOnWorkflowTaskBackoff(timers) {
			return nil, nil
		}
	}
	branch, err := DeserializeBranchToken(run.BranchToken)
	if err != nil {
		return nil, fmt.Errorf("run %s: %w", run.ID, err)
	}
	event := history.NewWorkflowTaskScheduledEvent(protocol.DefaultWorkflowTaskTimeout.Milliseconds())
	event.WorkflowTaskScheduled.TraceContext = cloneStringMap(opts.TraceContext)
	eventID, _, err := tx.AppendWorkflowTaskScheduled(runID, branch.TreeID, branch.BranchID, event)
	if err != nil {
		return nil, err
	}
	return upsertWorkflowTaskIntent(tx, run, eventID, opts)
}

// ScheduleBlockedRetry 是 WFT 失败退避到期的事务：按 EnsureWorkflowTaskScheduled 调度重试的 WFT。到期却不能调度时
// （Run 因 ConfigError 暂停），清掉 workflow_task_retry_at：否则这一行一直排在到期索引的队头，扫描器每轮都读出它、
// 触发一个不做事的事务。暂停的 Run 由 set-policy 恢复或升级（EnsureWorkflowTaskScheduled 的 Resume，不看 blocked 与
// 重试时刻）重新调度，不依赖这个到期列。
func ScheduleBlockedRetry(tx ExecutionTx, runID string, opts ScheduleWorkflowTaskOptions) (*RunTask, error) {
	task, err := EnsureWorkflowTaskScheduled(tx, runID, opts)
	if err != nil || task != nil {
		return task, err
	}
	state, err := tx.GetWorkflowExecutionStateForUpdate(runID)
	if err != nil {
		return nil, err
	}
	if !state.Blocked.Blocked || state.WorkflowTaskRetryAt == nil || state.WorkflowTaskRetryAt.After(opts.Now) || state.Status != history.StatusRunning {
		return nil, nil
	}
	run := opts.Run
	if run == nil {
		if run, err = tx.GetRunForUpdate(runID); err != nil {
			return nil, err
		}
	}
	if run.ConfigError == "" {
		return nil, nil
	}
	return nil, tx.SetWorkflowTaskRetryAt(runID, nil)
}

func upsertWorkflowTaskIntent(tx ExecutionTx, run *Run, scheduledEventID int64, opts ScheduleWorkflowTaskOptions) (*RunTask, error) {
	task := &RunTask{
		RunTaskKey:   RunTaskKey{RunID: run.ID, Kind: RunTaskWorkflowTask, ScheduledEventID: scheduledEventID},
		Namespace:    run.Namespace,
		FireAt:       opts.Now.Add(RunTaskFastPathGrace),
		TraceContext: cloneStringMap(opts.TraceContext),
	}
	if err := tx.UpsertRunTask(task); err != nil {
		return nil, err
	}
	return task, nil
}

// workflowTaskIntentKey 是 Run 的 open WFT 的投递意图主键。
func workflowTaskIntentKey(runID string, scheduledEventID int64) RunTaskKey {
	return RunTaskKey{RunID: runID, Kind: RunTaskWorkflowTask, ScheduledEventID: scheduledEventID}
}

// workflowTaskScheduleCheck 决定提交前是否核对 WFT 调度（CheckWorkflowTaskScheduled）：只在测试二进制里执行，
// 与 LockTracker 的 fail-fast 一致。
var workflowTaskScheduleCheck atomic.Bool

func init() { workflowTaskScheduleCheck.Store(testing.Testing()) }

// WorkflowTaskScheduleCheckEnabled 报告后端是否应在 RunInTx 提交前调用 CheckWorkflowTaskScheduled。
func WorkflowTaskScheduleCheckEnabled() bool { return workflowTaskScheduleCheck.Load() }

// SkipWorkflowTaskScheduleCheckForTest 关闭提交前的 WFT 调度核对，返回恢复函数。只给故意构造「有待处理事实、
// 没有调度」的状态（例如验证恢复补偿）的测试使用；它改的是进程级开关，调用它的测试不能并行。
func SkipWorkflowTaskScheduleCheckForTest() (restore func()) {
	previous := workflowTaskScheduleCheck.Swap(false)
	return func() { workflowTaskScheduleCheck.Store(previous) }
}

// CheckWorkflowTaskScheduled 是测试构建在 RunInTx 提交前对一个 Run 的核对：state 的 NeedsWorkflowTask 为真时，要么本事务
// 写了它的 WFT 投递意图（wroteIntent），要么 Run 处于允许不调度的状态：已终态、blocked 退避、因 ConfigError 暂停、
// 重试 Run 的首个 WFT 退避。run 与 timers 只在需要判定这些例外时读取。违例说明某条写路径漏调了
// EnsureWorkflowTaskScheduled。
func CheckWorkflowTaskScheduled(state *WorkflowExecutionState, wroteIntent bool, run func() (*Run, error), timers func() ([]*TimerState, error)) error {
	if wroteIntent || !state.NeedsWorkflowTask() || state.Status != history.StatusRunning || state.Blocked.Blocked {
		return nil
	}
	current, err := run()
	if err != nil {
		return err
	}
	if current.ConfigError != "" {
		return nil
	}
	if !state.HadOrHasWorkflowTask() {
		list, err := timers()
		if err != nil {
			return err
		}
		if state.PendingOnWorkflowTaskBackoff(list) {
			return nil
		}
	}
	return fmt.Errorf("run %s has facts waiting for a workflow task but the transaction did not schedule one", state.RunID)
}
