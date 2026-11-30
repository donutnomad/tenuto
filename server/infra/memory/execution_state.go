package memory

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/clock"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/domain/sticky"
	"github.com/donutnomad/tenuto/server/infra/systemclock"
)

type WorkflowExecutionStateStore struct {
	mu     sync.RWMutex
	states map[string]*execution.WorkflowExecutionState
	// sessions 是 Run 的 sticky 会话；没有记录的 Run 是 sticky.NewSession。与 MySQL 上同一行的 sticky 列对应。
	sessions map[string]sticky.Session
	// clock 给激活与 Run 同步写入的时间字段取当前时刻。
	clock clock.Clock
}

// sessionLocked 返回 Run 的 sticky 会话，调用方持有 mu。
func (s *WorkflowExecutionStateStore) sessionLocked(runID string) sticky.Session {
	if session, ok := s.sessions[runID]; ok {
		return session
	}
	return sticky.NewSession(runID)
}

func (s *WorkflowExecutionStateStore) GetStickySession(runID string) (sticky.Session, *execution.WorkflowExecutionState, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	state, ok := s.states[runID]
	if !ok {
		return sticky.Session{}, nil, fmt.Errorf("workflow execution state %s: %w", runID, execution.ErrRunNotFound)
	}
	return s.sessionLocked(runID), execution.CloneWorkflowExecutionState(state), nil
}

// clearStickySession 见 ExecutionManager.ClearStickySession。
func (s *WorkflowExecutionStateStore) clearStickySession(seen sticky.Session) (int64, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	runID := seen.RunID
	if _, ok := s.states[runID]; !ok {
		return 0, false, fmt.Errorf("workflow execution state %s: %w", runID, execution.ErrRunNotFound)
	}
	session := s.sessionLocked(runID)
	if session.Generation != seen.Generation || session.BoundEventID != seen.BoundEventID {
		return session.Generation, false, nil
	}
	session = session.Cleared()
	s.sessions[runID] = session
	return session.Generation, true, nil
}

// ListStickyFallbackCandidates 按调度时间（同一时刻按 runID）升序返回候选，判据同 MySQL 的查询。
func (s *WorkflowExecutionStateStore) ListStickyFallbackCandidates(scheduledBefore time.Time, limit int) ([]execution.StickyFallbackCandidate, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var candidates []execution.StickyFallbackCandidate
	for runID, state := range s.states {
		session := s.sessionLocked(runID)
		scheduledAt := state.WorkflowTask.OpenScheduledAt
		if state.Status != history.StatusRunning || session.WorkerIdentity == "" || scheduledAt == nil || scheduledAt.After(scheduledBefore) {
			continue
		}
		candidates = append(candidates, execution.StickyFallbackCandidate{Session: session, State: execution.CloneWorkflowExecutionState(state)})
	}
	slices.SortFunc(candidates, func(a, b execution.StickyFallbackCandidate) int {
		if c := a.State.WorkflowTask.OpenScheduledAt.Compare(*b.State.WorkflowTask.OpenScheduledAt); c != 0 {
			return c
		}
		return strings.Compare(a.State.RunID, b.State.RunID)
	})
	if limit > 0 && len(candidates) > limit {
		candidates = candidates[:limit]
	}
	return candidates, nil
}

// putSession 写入事务提交的 sticky 会话。
func (s *WorkflowExecutionStateStore) putSession(session sticky.Session) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sessions[session.RunID] = session
}

// stickySession 返回已提交的 sticky 会话。
func (s *WorkflowExecutionStateStore) stickySession(runID string) sticky.Session {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.sessionLocked(runID)
}

func NewWorkflowExecutionStateStore() *WorkflowExecutionStateStore {
	return &WorkflowExecutionStateStore{
		states:   make(map[string]*execution.WorkflowExecutionState),
		sessions: make(map[string]sticky.Session),
		clock:    systemclock.Clock{},
	}
}

func (s *WorkflowExecutionStateStore) GetWorkflowExecutionState(runID string) (*execution.WorkflowExecutionState, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	state, ok := s.states[runID]
	if !ok {
		return nil, fmt.Errorf("workflow execution state %s: %w", runID, execution.ErrRunNotFound)
	}
	return execution.CloneWorkflowExecutionState(state), nil
}

func (s *WorkflowExecutionStateStore) ListWorkflowExecutionStates(runIDs []string) (map[string]*execution.WorkflowExecutionState, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make(map[string]*execution.WorkflowExecutionState, len(runIDs))
	for _, runID := range runIDs {
		if state, ok := s.states[runID]; ok {
			result[runID] = execution.CloneWorkflowExecutionState(state)
		}
	}
	return result, nil
}

// beginWorkflowActivation 在已提交的 state 上执行 BeginActivation，由事务提交时调用。
func (s *WorkflowExecutionStateStore) beginWorkflowActivation(runID string, scheduledEventID, executionGeneration int64, activationID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	state, ok := s.states[runID]
	if !ok {
		return false, fmt.Errorf("workflow execution state %s: %w", runID, execution.ErrRunNotFound)
	}
	begun := state.BeginActivation(scheduledEventID, executionGeneration, activationID, s.clock.Now())
	state.ClearPatch()
	return begun, nil
}

func (s *WorkflowExecutionStateStore) put(state *execution.WorkflowExecutionState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.states[state.RunID] = execution.CloneWorkflowExecutionState(state)
}

func (s *WorkflowExecutionStateStore) updateFromRun(run *execution.Run) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	state, ok := s.states[run.ID]
	if !ok {
		return fmt.Errorf("workflow execution state %s: %w", run.ID, execution.ErrRunNotFound)
	}
	state.SyncFromRun(run, s.clock.Now())
	return nil
}
