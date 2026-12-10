package execution

import (
	"fmt"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
)

// closeRun 在 Run 结束的事务里写入终态（completed 时含输出），关闭它的 pending 项（closePendingStates），并写关闭后动作的
// 投递意图（enqueueRunClosed）。notifyParent 为假的关闭路径（重试接续、continue-as-new、reset 终止）不向父 Run 传播。
func closeRun(tx ExecutionTx, run *Run, status history.Status, output map[string]any, notifyParent bool) error {
	if err := run.MarkTerminal(status, output); err != nil {
		return err
	}
	if err := tx.UpdateRun(run); err != nil {
		return err
	}
	if err := closePendingStates(tx, run.ID); err != nil {
		return err
	}
	return enqueueRunClosed(tx, run, status, notifyParent)
}

// closePendingStates 在 Run 结束的事务里关闭它仍未触发的 timer 与仍未结束的 Activity（RunClosed，不写事件，
// 与 Temporal 关闭 Run 时随 mutable state 丢弃 pending timer 与 activity 一致），并删除它的全部投递意图。
func closePendingStates(tx ExecutionTx, runID string) error {
	if err := tx.CloseScheduledTimers(runID); err != nil {
		return err
	}
	if err := tx.CloseOpenActivities(runID); err != nil {
		return err
	}
	return tx.DeleteRunTasks(runID)
}

// MarkTerminal sets the Run's terminal status, and its output for a completed
// Run. The caller persists it in the transaction that appends the terminal
// History event, or for continue-as-new and retry, in the transaction that
// creates the next Run.
func (r *Run) MarkTerminal(status history.Status, output map[string]any) error {
	if !history.IsTerminalStatus(status) {
		return fmt.Errorf("terminal run status required: %s", status)
	}
	r.setStatus(status)
	if status == history.StatusCompleted {
		r.setOutput(output)
	}
	return nil
}

// ReconcileRunStatus writes the status of the Run's latest lifecycle event,
// and the output of a WorkflowCompleted event, onto the Run. Recovery uses it
// for a Run whose status projection lags its History.
func ReconcileRunStatus(tx ExecutionTx, run *Run, event history.Event, status history.Status) error {
	run.setStatus(status)
	if status == history.StatusCompleted && event.WorkflowCompleted != nil {
		run.setOutput(event.WorkflowCompleted.Output)
	}
	if err := tx.UpdateRun(run); err != nil {
		return err
	}
	if history.IsTerminalStatus(status) {
		return closePendingStates(tx, run.ID)
	}
	return nil
}

// Terminate commits the terminal History event and status in one transaction.
// A started Workflow Task is closed first as WorkflowTaskFailed(force_close),
// which flushes the Run's buffered events before the terminal event.
// inserted=false means History already holds a terminal event, which may be of
// another type (completed, failed, cancelled, continued-as-new). The status
// projection then stays untouched: recovery derives it from the event that
// actually closed the Run (ReconcileRunStatus).
func Terminate(tx ExecutionTx, run *Run, treeID, branchID, reason string) (bool, error) {
	return terminate(tx, run, treeID, branchID, history.NewWorkflowTerminatedEvent(reason), true)
}

// terminate 是 Terminate；notifyParent 为假时（reset 终止被取代的 Run，父 Run 的子关联已改指新 Run）不写 child_close 行。
func terminate(tx ExecutionTx, run *Run, treeID, branchID string, terminated history.Event, notifyParent bool) (bool, error) {
	if err := closeStartedWorkflowTask(tx, run.ID, treeID, branchID, "workflow terminated: "+terminated.WorkflowTerminated.Reason); err != nil {
		return false, err
	}
	_, inserted, err := tx.AppendIdempotent(run.ID, treeID, branchID, terminated)
	if err != nil || !inserted {
		return false, err
	}
	return true, closeRun(tx, run, history.StatusTerminated, nil, notifyParent)
}

// CheckTerminationStatus preserves the direct API's terminal-state policy
// after History reconciliation.
func CheckTerminationStatus(runID string, status history.Status) error {
	if history.IsTerminalStatus(status) {
		return protocol.InvalidRequestf("workflow %s is %s", runID, status)
	}
	return nil
}

func EnsureTerminable(current *Run) error {
	return CheckTerminationStatus(current.ID, current.Status)
}

func TerminationReason(reason string) string {
	if reason == "" {
		return "terminated"
	}
	return reason
}

// AppendWorkflowFailed writes the terminal WorkflowFailed event inside the
// caller's transaction and marks the Run failed in the same transaction. A
// Workflow Task still started (a server-side failure such as a Run timeout or
// the History limit) is closed first as WorkflowTaskFailed(force_close). A
// failure that is retried (NewExecutionRunID set) leaves the Run to
// CommitRetryRun, which the caller runs in the same transaction: it creates the
// retry Run and closes this one. inserted=false means History already holds a
// terminal event and the Run stays untouched.
func AppendWorkflowFailed(tx ExecutionTx, run *Run, treeID, branchID string, failed history.Event) (inserted bool, err error) {
	if failed.WorkflowFailed == nil {
		return false, fmt.Errorf("workflow failed event required for run %s", run.ID)
	}
	if err := closeStartedWorkflowTask(tx, run.ID, treeID, branchID, "workflow failed: "+failed.WorkflowFailed.Error); err != nil {
		return false, err
	}
	_, inserted, err = tx.AppendIdempotent(run.ID, treeID, branchID, failed)
	if err != nil || !inserted || failed.WorkflowFailed.NewExecutionRunID != "" {
		return inserted, err
	}
	return true, closeRun(tx, run, history.StatusFailed, nil, true)
}
