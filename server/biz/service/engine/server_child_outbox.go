package engine

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// ============================================
// 子 Workflow 与 Run 关闭后的动作（D13，种类与键见 execution/child_outbox.go）
// ============================================
// 动作本身是原有的幂等函数（startChildWorkflowRunWithRef、requestChildCancellation、propagateChildWorkflowClose、
// enforceParentClosePolicy）：每个动作在目标 Run 的锁下按 state 判重，快路径（事务提交后的原有调用）与扫描器重复执行
// 只生效一次。快路径成功后 completeRunTask 删行；没有做完时行留着，扫描器在 fire_at 到期后调用这里的 handler。
//
// handler 的结果三种：完成（行已无事可做：动作做完、目标已不存在或已陈旧）→ 删行；等待（子 Run 还没有建好，child_cancel 要
// 等它）→ 推后 RunTaskFastPathGrace，行留着；出错 → 记 WARN，按 RunTaskRedeliveryWait 的退避推后（deliveries 记失败次数）。
// ============================================

// completeRunTask 是快路径的收尾：动作成功后删除它的行。写入开关关闭时没有行（行只由写入开关打开的副本写入），不发语句。
// 删除失败不影响动作的结果：行留着，扫描器重做时动作按 state 判重，之后删行。
func (s *Server) completeRunTask(key execution.RunTaskKey) {
	if !execution.ChildOutboxEnabled() {
		return
	}
	if _, err := s.mgr.CompleteRunTask(key); err != nil {
		s.logger.Warn("complete task intent failed; the due scanner redoes and deletes it",
			slog.String("kind", string(key.Kind)), slog.String("run_id", key.RunID), slog.Int64("scheduled_event_id", key.ScheduledEventID), slog.Any("err", err))
	}
}

// scanChildRunTask 处理一行到期的子 Workflow 与关闭后动作的投递意图 task（扫描时的快照），返回动作是否完成并删行。
// 出错时自己按退避推后（task.Deliveries 是失败次数），返回错误供扫描汇总。
func (s *Server) scanChildRunTask(ctx context.Context, task *execution.RunTask, now time.Time) (done bool, err error) {
	done, err = s.runChildTask(ctx, task)
	switch {
	case err != nil:
		next := now.Add(execution.RunTaskRedeliveryWait(task.Deliveries + 1))
		s.logger.Warn("child workflow task intent failed; deferred",
			slog.String("kind", string(task.Kind)), slog.String("run_id", task.RunID), slog.Int64("scheduled_event_id", task.ScheduledEventID),
			slog.Int("failures", task.Deliveries+1), slog.Time("next", next), slog.Any("err", err))
		if _, recordErr := s.mgr.RecordRunTaskDelivery(task, next, now); recordErr != nil {
			err = errors.Join(err, recordErr)
		}
		return false, err
	case done:
		// 快照之后行被重写（同键重新写入）时按主键删除同样安全：行只对应一次事实，动作已按 state 完成。
		_, err = s.mgr.CompleteRunTask(task.RunTaskKey)
		return err == nil, err
	default:
		return false, s.mgr.DeferRunTask(task.RunTaskKey, now.Add(execution.RunTaskFastPathGrace), "child run not created yet")
	}
}

// runChildTask 按 task 的种类做动作。done 为 false 且 err 为 nil 表示要等待。
func (s *Server) runChildTask(ctx context.Context, task *execution.RunTask) (done bool, err error) {
	switch task.Kind {
	case execution.RunTaskChildStart:
		return s.childStartIntent(ctx, task)
	case execution.RunTaskChildCancel:
		return s.childCancelIntent(ctx, task)
	case execution.RunTaskChildClose:
		return s.childCloseIntent(ctx, task)
	default:
		return s.parentClosePolicyIntent(ctx, task)
	}
}

// childStartIntent 建 child_start 行对应的子 Run：父 Run、子关联已不存在，父 Run 已终态（不再补建），或子关联已结束、子 Run
// 已建好时没有事可做。子 Run 已建好且已终态而子关联仍 open 时顺带补传播（recoverChildWorkflow）。
func (s *Server) childStartIntent(ctx context.Context, task *execution.RunTask) (bool, error) {
	parent, err := s.mgr.GetWorkflowExecutionState(task.RunID)
	if errors.Is(err, execution.ErrRunNotFound) || err == nil && parent.IsTerminal() {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	link, found, err := s.mgr.GetChildWorkflowState(task.RunID, task.ScheduledEventID)
	if err != nil || !found {
		return err == nil, err
	}
	var child *execution.WorkflowExecutionState
	if link.ChildRunID != "" {
		child, err = s.mgr.GetWorkflowExecutionState(link.ChildRunID)
		if errors.Is(err, execution.ErrRunNotFound) {
			child, err = nil, nil
		}
		if err != nil {
			return false, err
		}
	}
	_, err = s.recoverChildWorkflow(ctx, link, child)
	return true, err
}

// childCancelIntent 对 child_cancel 行对应的子 Workflow 发取消请求：父 Run 已终态（父关闭策略接管）、子关联已不存在或
// 已结束时没有事可做；子 Run 还没有建好时等待。
func (s *Server) childCancelIntent(ctx context.Context, task *execution.RunTask) (bool, error) {
	parent, err := s.mgr.GetWorkflowExecutionState(task.RunID)
	if errors.Is(err, execution.ErrRunNotFound) || err == nil && parent.IsTerminal() {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return s.requestChildCancellation(ctx, task.RunID, task.ScheduledEventID)
}

// childCloseIntent 把 child_close 行对应的子 Run 的终态传播到父 Run：子 Run 已不存在、History 里没有终态事件时没有事可做；
// 父 Run 已被保留期删除时同样。传播按子关联的状态判重（propagateChildWorkflowClose）。
func (s *Server) childCloseIntent(ctx context.Context, task *execution.RunTask) (bool, error) {
	run, err := s.mgr.Get(task.RunID)
	if errors.Is(err, execution.ErrRunNotFound) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	_, status, found, err := s.runtime.StatusEventFromHistory(run.ID)
	if err != nil {
		return false, err
	}
	if !found || !history.IsTerminalStatus(status) {
		return true, nil
	}
	// 父 Run 已被保留期删除（ErrRunNotFound）时没有事可做。
	_, err = s.recoverClosedChildWorkflow(ctx, run, status)
	if errors.Is(err, execution.ErrRunNotFound) {
		return true, nil
	}
	return err == nil, err
}

// parentClosePolicyIntent 对 parent_close_policy 行对应的已关闭父 Run 的子 Workflow 执行父关闭策略。
func (s *Server) parentClosePolicyIntent(ctx context.Context, task *execution.RunTask) (bool, error) {
	if _, err := s.mgr.GetWorkflowExecutionState(task.RunID); errors.Is(err, execution.ErrRunNotFound) {
		return true, nil
	} else if err != nil {
		return false, err
	}
	_, err := s.enforceParentClosePolicy(ctx, task.RunID)
	return err == nil, err
}
