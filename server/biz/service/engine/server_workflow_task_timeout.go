package engine

import (
	"context"
	"log/slog"
	"time"

	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// workflowTaskTimeoutMessage 是 Server 计时到期时 WorkflowTaskTimedOut 的错误文本。
const workflowTaskTimeoutMessage = "workflow task start-to-close timeout"

func workflowTaskTimeoutRef(runID string, scheduledEventID int64) timerRef {
	return timerRef{Kind: timerWorkflowTaskTimeout, RunID: runID, ScheduledEventID: scheduledEventID}
}

// armWorkflowTaskTimeout 是提交副本的加速：已 started 的 WFT 的截止时间落在扫描窗口内时挂到本进程（armNear），同一个
// WFT 再次被领取时替换旧的 timer；更晚的由扫描器按 workflow_task_timeout_at 触发。
func (s *Server) armWorkflowTaskTimeout(runID string, scheduledEventID int64, deadline time.Time) {
	s.armNear(workflowTaskTimeoutRef(runID, scheduledEventID), deadline)
}

// stopWorkflowTaskTimeout 在 WFT 关闭时停掉它的本进程 timer：start-to-close 超时，以及领取之前挂着的 sticky 回落。
func (s *Server) stopWorkflowTaskTimeout(runID string, scheduledEventID int64) {
	s.timers.Stop(workflowTaskTimeoutRef(runID, scheduledEventID))
	s.stopStickyFallback(runID, scheduledEventID)
}

// handleWorkflowTaskTimeoutFired 是 Server 侧 WFT start-to-close 超时的到期入口：领取它的 Worker 没有在
// 超时内关闭它（例如领取后崩溃）时记为超时并调度新的 WFT。
func (s *Server) handleWorkflowTaskTimeoutFired(ctx context.Context, runID string, scheduledEventID int64) {
	_, release, err := s.lockRunWorkflow(ctx, runID)
	if err != nil {
		return
	}
	defer release()
	if err := s.timeoutWorkflowTask(ctx, runID, scheduledEventID, workflowTaskTimeoutMessage, true); err != nil {
		s.logger.Error("time out workflow task failed; the due scanner times it out again",
			slog.String("run_id", runID),
			slog.Int64("scheduled_event_id", scheduledEventID),
			slog.Any("err", err),
		)
	}
}

// timeoutWorkflowTask 记 WorkflowTaskTimedOut 并在同一事务里调度下一个 WFT，Worker 上报的超时与 Server 计时到期
// 共用这一条路径。调用方持有 workflow 的 keyed lock。两条路径对同一个 WFT 只有一方写入关闭事件。
// WorkflowTaskTimedOut 让 ActivationPending 保持为 true，下一个 WFT 因此随超时一起提交。
func (s *Server) timeoutWorkflowTask(ctx context.Context, runID string, scheduledEventID int64, message string, serverTimer bool) error {
	treeID, branchID, err := s.runBranchInfo(runID)
	if err != nil {
		return err
	}
	var result execution.WorkflowTaskCloseResult
	if err := s.runInTx(ctx, "timeout_workflow_task", func(tx execution.ExecutionTx) error {
		var err error
		result, err = execution.TimeoutWorkflowTask(tx, execution.WorkflowTaskTimeout{
			RunID: runID, TreeID: treeID, BranchID: branchID, ScheduledEventID: scheduledEventID,
			Message: message, Now: s.clock.Now(), ServerTimer: serverTimer,
		})
		if err != nil || !result.Inserted {
			return err
		}
		return s.ensureWorkflowTask(ctx, tx, runID, nil)
	}); err != nil || !result.Inserted {
		return err
	}
	s.stopWorkflowTaskTimeout(runID, scheduledEventID)
	return nil
}
