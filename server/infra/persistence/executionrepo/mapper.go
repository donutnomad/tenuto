package executionrepo

import (
	"time"

	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

func (p *RunPO) ToPO(run *execution.Run) *RunPO {
	if run == nil {
		return nil
	}
	return &RunPO{
		ID:                     run.ID,
		Namespace:              run.Namespace,
		WorkflowID:             run.WorkflowID,
		WorkflowType:           run.WorkflowType,
		WorkflowConfigVersion:  run.WorkflowConfigVersion,
		OriginalConfigVersion:  run.OriginalWorkflowConfigVersion,
		Policy:                 run.Policy,
		PolicySource:           run.PolicySource,
		TargetWorkerIdentity:   run.TargetWorkerIdentity,
		UpgradeError:           run.UpgradeError,
		ConfigError:            run.ConfigError,
		ParentRunID:            run.ParentRunID,
		ParentChildID:          run.ParentChildID,
		ParentScheduledEventID: run.ParentScheduledEventID,
		FirstRunID:             run.FirstRunID,
		ContinuedRunID:         run.ContinuedRunID,
		ResetRunID:             run.ResetRunID,
		BranchTokenJSON:        run.BranchToken,
		Status:                 string(run.Status),
		CreatedAt:              run.CreatedAt,
		DeadlineAt:             truncateMillis(run.DeadlineAt),
		RunDeadlineAt:          truncateMillis(run.RunDeadlineAt),
		Attempt:                run.Attempt,
		Initiator:              run.Initiator,
		IsCurrent:              run.IsCurrent,
	}
}

func (p *WorkflowExecutionStatePO) ToPO(state *execution.WorkflowExecutionState) *WorkflowExecutionStatePO {
	if state == nil {
		return nil
	}
	return &WorkflowExecutionStatePO{
		RunID:                       state.RunID,
		NextEventID:                 state.NextEventID,
		LastEventID:                 state.LastEventID,
		HistoryEventCount:           state.HistoryEventCount,
		HistorySizeBytes:            state.HistorySizeBytes,
		Status:                      string(state.Status),
		ClosedAt:                    state.ClosedAt,
		FailureReason:               state.FailureReason,
		IsReset:                     state.IsReset,
		Blocked:                     state.Blocked.Blocked,
		OpenWorkflowTaskEventID:     state.OpenWorkflowTaskEventID,
		OpenWorkflowTaskScheduledAt: state.WorkflowTask.OpenScheduledAt,
		WorkflowTaskRetryAt:         truncateMillis(state.WorkflowTaskRetryAt),
		ExecutionGeneration:         state.ExecutionGeneration,
		CurrentActivationID:         state.CurrentActivationID,
		CurrentActivationAttempt:    state.CurrentActivationAttempt,
		StateVersion:                state.StateVersion,
		UpdatedAt:                   state.UpdatedAt,
	}
}

// truncateMillis 把时间截断到毫秒（execution.DueTime）。时间列是 DATETIME(3)，MySQL 写入时把亚毫秒部分四舍五入，
// 持久化的截止时间可能比进程内按纳秒计时的值晚最多 0.5ms，扫描按 <= now 读出的事项在 handler 复核时会判为未到期。
// 到期时间（Activity 的各个计时起点、timer 与 Run 的截止时间、WFT 的到期列）写入前一律向下截断；领域层构造截止
// 时间时已经截过，这里再截一次，保证落库的值与进程内的值相同。ToPO 是这些行写入的唯一入口：整行插入直接用它，
// patch 写入的生成代码 ToPatch 也先调 ToPO 再取改过的列。
func truncateMillis(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	truncated := execution.DueTime(*t)
	return &truncated
}

func (p *ActivityStatePO) ToPO(state *execution.ActivityState) *ActivityStatePO {
	if state == nil {
		return nil
	}
	return &ActivityStatePO{
		RunID:                    state.RunID,
		ScheduledEventID:         state.ScheduledEventID,
		ActivityID:               state.ActivityID,
		ActivityType:             state.ActivityType,
		TaskQueue:                state.TaskQueue,
		TargetWorkerIdentity:     state.TargetWorkerIdentity,
		Attempt:                  state.Attempt,
		Stamp:                    state.Stamp,
		StartedEventID:           state.StartedEventID,
		ActivityReset:            state.ActivityReset,
		CancelRequested:          state.CancelRequested,
		WorkerIdentity:           state.WorkerIdentity,
		WorkerBuildID:            state.WorkerBuildID,
		StartRequestID:           state.StartRequestID,
		LastHeartbeatAt:          truncateMillis(state.LastHeartbeatAt),
		RetryLastFailure:         state.RetryLastFailure,
		NextAttemptAt:            truncateMillis(state.NextAttemptAt),
		TimeoutAt:                truncateMillis(execution.ActivityTimeoutAt(state)),
		Status:                   string(state.Status),
		ScheduledTime:            state.ScheduledTime.Truncate(time.Millisecond),
		StartedTime:              truncateMillis(state.StartedTime),
		ScheduleToStartTimeoutMs: state.ScheduleToStartTimeoutMs,
		StartToCloseTimeoutMs:    state.StartToCloseTimeoutMs,
		ScheduleToCloseTimeoutMs: state.ScheduleToCloseTimeoutMs,
		HeartbeatTimeoutMs:       state.HeartbeatTimeoutMs,
		CreatedAt:                state.CreatedAt,
		UpdatedAt:                state.UpdatedAt,
	}
}

func (p *TimerStatePO) ToPO(state *execution.TimerState) *TimerStatePO {
	if state == nil {
		return nil
	}
	return &TimerStatePO{
		RunID:            state.RunID,
		ScheduledEventID: state.ScheduledEventID,
		TimerID:          state.TimerID,
		Deadline:         execution.DueTime(state.Deadline),
		Status:           string(state.Status),
		Kind:             string(state.Kind),
		CreatedAt:        state.CreatedAt,
		UpdatedAt:        state.UpdatedAt,
	}
}

func (p *ChildWorkflowStatePO) ToPO(state *execution.ChildWorkflowState) *ChildWorkflowStatePO {
	if state == nil {
		return nil
	}
	return &ChildWorkflowStatePO{
		RunID:                 state.RunID,
		ScheduledEventID:      state.ScheduledEventID,
		ChildID:               state.ChildID,
		ChildRunID:            state.ChildRunID,
		WorkflowType:          state.WorkflowType,
		WorkflowConfigVersion: state.WorkflowConfigVersion,
		Status:                string(state.Status),
		ParentClosePolicy:     string(state.ParentClosePolicy),
		CancelRequested:       state.CancelRequested,
		Error:                 state.Error,
		Reason:                state.Reason,
		CreatedAt:             state.CreatedAt,
		UpdatedAt:             state.UpdatedAt,
	}
}
