package memory

import (
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/domain/sticky"
)

// 本文件是 ExecutionManager 读已提交数据的入口：持有 commitMu 读锁调用各 store，读不到提交了一部分的事务。
// ListDueItems、ListRecoveryRunIDs、GetEventPage 同样持有这把锁，取 txMu 的读方法与提交本就互斥。

func (m *ExecutionManager) GetEvents(runID string) ([]history.Event, error) {
	m.commitMu.RLock()
	defer m.commitMu.RUnlock()
	return m.EventStore.GetEvents(runID)
}

func (m *ExecutionManager) Get(runID string) (*execution.Run, error) {
	m.commitMu.RLock()
	defer m.commitMu.RUnlock()
	return m.RunStore.Get(runID)
}

func (m *ExecutionManager) GetCurrentRunID(namespace, workflowID string) (string, error) {
	m.commitMu.RLock()
	defer m.commitMu.RUnlock()
	return m.RunStore.GetCurrentRunID(namespace, workflowID)
}

func (m *ExecutionManager) CountRuns(namespace string) ([]execution.RunCount, error) {
	m.commitMu.RLock()
	defer m.commitMu.RUnlock()
	return m.RunStore.CountRuns(namespace)
}

func (m *ExecutionManager) ListRunningTargetWorkers() ([]execution.TargetWorker, error) {
	m.commitMu.RLock()
	defer m.commitMu.RUnlock()
	return m.RunStore.ListRunningTargetWorkers()
}

func (m *ExecutionManager) GetActivityState(runID string, scheduledEventID int64) (*execution.ActivityState, bool, error) {
	m.commitMu.RLock()
	defer m.commitMu.RUnlock()
	return m.ActivityStateStore.GetActivityState(runID, scheduledEventID)
}

func (m *ExecutionManager) ListActivityStates(runID string) ([]*execution.ActivityState, error) {
	m.commitMu.RLock()
	defer m.commitMu.RUnlock()
	return m.ActivityStateStore.ListActivityStates(runID)
}

func (m *ExecutionManager) GetTimerState(runID string, scheduledEventID int64) (*execution.TimerState, bool, error) {
	m.commitMu.RLock()
	defer m.commitMu.RUnlock()
	return m.TimerStateStore.GetTimerState(runID, scheduledEventID)
}

func (m *ExecutionManager) ListTimerStates(runID string) ([]*execution.TimerState, error) {
	m.commitMu.RLock()
	defer m.commitMu.RUnlock()
	return m.TimerStateStore.ListTimerStates(runID)
}

func (m *ExecutionManager) GetChildWorkflowState(runID string, scheduledEventID int64) (*execution.ChildWorkflowState, bool, error) {
	m.commitMu.RLock()
	defer m.commitMu.RUnlock()
	return m.ChildWorkflowStateStore.GetChildWorkflowState(runID, scheduledEventID)
}

func (m *ExecutionManager) ListChildWorkflowStates(runID string) ([]*execution.ChildWorkflowState, error) {
	m.commitMu.RLock()
	defer m.commitMu.RUnlock()
	return m.ChildWorkflowStateStore.ListChildWorkflowStates(runID)
}

func (m *ExecutionManager) ListOpenChildWorkflowStates(runIDs []string) ([]*execution.ChildWorkflowState, error) {
	m.commitMu.RLock()
	defer m.commitMu.RUnlock()
	return m.ChildWorkflowStateStore.ListOpenChildWorkflowStates(runIDs)
}

func (m *ExecutionManager) GetChildWorkflowStates(keys []execution.ChildWorkflowKey) (map[execution.ChildWorkflowKey]*execution.ChildWorkflowState, error) {
	m.commitMu.RLock()
	defer m.commitMu.RUnlock()
	return m.ChildWorkflowStateStore.GetChildWorkflowStates(keys)
}

func (m *ExecutionManager) GetWorkflowExecutionState(runID string) (*execution.WorkflowExecutionState, error) {
	m.commitMu.RLock()
	defer m.commitMu.RUnlock()
	return m.WorkflowExecutionStateStore.GetWorkflowExecutionState(runID)
}

func (m *ExecutionManager) ListWorkflowExecutionStates(runIDs []string) (map[string]*execution.WorkflowExecutionState, error) {
	m.commitMu.RLock()
	defer m.commitMu.RUnlock()
	return m.WorkflowExecutionStateStore.ListWorkflowExecutionStates(runIDs)
}

func (m *ExecutionManager) GetStickySession(runID string) (sticky.Session, *execution.WorkflowExecutionState, error) {
	m.commitMu.RLock()
	defer m.commitMu.RUnlock()
	return m.WorkflowExecutionStateStore.GetStickySession(runID)
}

func (m *ExecutionManager) GetEventsRange(runID string, afterExclusive, throughInclusive int64) ([]history.Event, error) {
	m.commitMu.RLock()
	defer m.commitMu.RUnlock()
	return m.EventStore.getEventsRange(runID, afterExclusive, throughInclusive), nil
}

// List 用 execution state 投影的搜索属性与 blocked 过滤，与 gorm 后端读同一份投影。
func (m *ExecutionManager) List(filter execution.StoreListFilter) (execution.StoreListResult, error) {
	m.commitMu.RLock()
	defer m.commitMu.RUnlock()
	return m.RunStore.list(filter, func(run *execution.Run) (map[string]string, bool, bool) {
		state, err := m.WorkflowExecutionStateStore.GetWorkflowExecutionState(run.ID)
		if err != nil {
			return nil, false, false
		}
		return state.SearchAttributes, state.Blocked.Blocked, true
	})
}
