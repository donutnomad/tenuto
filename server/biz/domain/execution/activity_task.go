package execution

import (
	"time"

	"github.com/donutnomad/tenuto/protocol"
)

// ActivityTaskFromState rebuilds a dispatchable task using the authoritative
// attempt, stamp, and routing fields stored with the Activity, and the
// identity of the Run that scheduled it.
func ActivityTaskFromState(run *Run, state *ActivityState) protocol.Task {
	return protocol.Task{
		Namespace:              protocol.NormalizeNamespace(run.Namespace),
		Type:                   protocol.TaskTypeActivity,
		WorkflowID:             run.WorkflowID,
		WorkflowType:           run.WorkflowType,
		RunID:                  state.RunID,
		ScheduledTime:          state.ScheduledTime,
		ActivityID:             state.ActivityID,
		ScheduledEventID:       state.ScheduledEventID,
		Attempt:                state.Attempt,
		Stamp:                  state.Stamp,
		ActivityType:           state.ActivityType,
		TaskQueue:              state.TaskQueue,
		TargetWorkerIdentity:   state.TargetWorkerIdentity,
		Input:                  state.Input,
		ScheduleToStartTimeout: time.Duration(state.ScheduleToStartTimeoutMs) * time.Millisecond,
		StartToCloseTimeout:    time.Duration(state.StartToCloseTimeoutMs) * time.Millisecond,
		ScheduleToCloseTimeout: time.Duration(state.ScheduleToCloseTimeoutMs) * time.Millisecond,
		HeartbeatTimeout:       time.Duration(state.HeartbeatTimeoutMs) * time.Millisecond,
		LastHeartbeatDetails:   state.LastHeartbeat,
		TraceContext:           cloneStringMap(state.TraceContext),
		Header:                 cloneStringMap(run.Header),
	}
}

// ============================================
// Activity 的投递意图
// ============================================
// 让一个 Activity attempt 变成可派发（Scheduled）的事务同事务写它的投递意图（outbox 行）：WFT 完成的
// CmdScheduleActivity、失败与超时后的重试、Worker 停止交还、Reset Activity、Reset Workflow 带进新 Run 的未开始
// Activity。领取它的 StartActivity 事务删除这行；没有开始就结束的 Activity（取消、ScheduleToStart 等超时、未开始就
// 完成）在结束的事务里删除；Run 终态删除 Run 的全部投递意图。行只存键与 attempt、stamp，任务载荷在投递时由
// ActivityTaskFromState 从 state 重建（README 不变式 7）。
// ============================================

// activityTaskIntentKey 是 Activity 的投递意图主键。
func activityTaskIntentKey(runID string, scheduledEventID int64) RunTaskKey {
	return RunTaskKey{RunID: runID, Kind: RunTaskActivityTask, ScheduledEventID: scheduledEventID}
}

// upsertActivityTaskIntent 写 Scheduled attempt 的投递意图：重试退避未到期时 FireAt 是 NextAttemptAt（延迟行），
// 否则是 now + RunTaskFastPathGrace（立即行）。在本事务对这个 Activity 的 state 写入之后调用。
func upsertActivityTaskIntent(tx ExecutionTx, namespace string, state *ActivityState, now time.Time) error {
	fireAt := now.Add(RunTaskFastPathGrace)
	if state.RetryBackoffPending(now) {
		fireAt = *state.NextAttemptAt
	}
	return tx.UpsertRunTask(&RunTask{
		RunTaskKey: activityTaskIntentKey(state.RunID, state.ScheduledEventID),
		Namespace:  namespace,
		Attempt:    state.Attempt,
		Stamp:      state.Stamp,
		FireAt:     fireAt,
	})
}

// upsertActivityTaskIntentOfRun 同 upsertActivityTaskIntent，namespace 取本事务锁下读到的 Run（重试、交还、
// Reset Activity 这些只带 Run ID 的事务用）。
func upsertActivityTaskIntentOfRun(tx ExecutionTx, state *ActivityState, now time.Time) error {
	run, err := tx.GetRunForUpdate(state.RunID)
	if err != nil {
		return err
	}
	return upsertActivityTaskIntent(tx, run.Namespace, state, now)
}

// deleteUnstartedActivityTaskIntent 在 Activity 结束的事务里删除它的投递意图：只有没有开始的 attempt 还有这行
// （开始的事务已删除它）。在改写 state 之前调用，按结束前的 StartedEventID 判定。
func deleteUnstartedActivityTaskIntent(tx ExecutionTx, state *ActivityState) error {
	if state.StartedEventID != EmptyEventID {
		return nil
	}
	return tx.DeleteRunTask(activityTaskIntentKey(state.RunID, state.ScheduledEventID))
}
