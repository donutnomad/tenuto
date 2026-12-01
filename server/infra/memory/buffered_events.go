package memory

import (
	"slices"

	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// bufferedEvent 是 Run 缓冲区里的一条事件（execution 的 buffered events）：event 的 ID 为 0，flush 时分配；
// size 是准入时按最大事件 ID 估算的字节数（execution.EstimateBufferedEventSize）。
type bufferedEvent struct {
	event history.Event
	size  int64
}

// pendingBufferOp 是事务内对缓冲区的一次写入：event 非空是准入一条，否则清空 Run 的缓冲区（flush）。
type pendingBufferOp struct {
	runID string
	event *bufferedEvent
}

// bufferedEvents 返回本事务可见的 Run 缓冲区：已提交的缓冲区叠加本事务的准入与清空，按到达顺序。
func (t *memExecutionTx) bufferedEvents(runID string) []bufferedEvent {
	events := slices.Clone(t.buffered[runID])
	for _, op := range t.pendingBufferOps {
		if op.runID != runID {
			continue
		}
		if op.event == nil {
			events = nil
		} else {
			events = append(events, *op.event)
		}
	}
	return events
}

// ListBufferedEventTypes 返回本事务可见的 Run 缓冲区里事件的类型，按到达顺序。
func (t *memExecutionTx) ListBufferedEventTypes(runID string) ([]history.EventType, error) {
	if err := t.lockState(runID); err != nil {
		return nil, err
	}
	buffered := t.bufferedEvents(runID)
	if len(buffered) == 0 {
		return nil, nil
	}
	if err := t.locks.BufferedEventRows(runID); err != nil {
		return nil, err
	}
	types := make([]history.EventType, len(buffered))
	for i, b := range buffered {
		types[i] = b.event.EventType()
	}
	return types, nil
}

// historyHasDedupe 报告 Run 已提交或本事务待提交的 History 里是否有去重键为 key 的事件。
func (t *memExecutionTx) historyHasDedupe(runID, key string) bool {
	if _, found := t.events.findDedupe(runID, key); found {
		return true
	}
	return slices.ContainsFunc(t.pendingEvents, func(pe pendingEvent) bool {
		k, ok := history.DedupeKey(pe.event)
		return pe.runID == runID && ok && k == key
	})
}

// bufferedTotals 返回缓冲区的事件数与估算字节数。
func bufferedTotals(events []bufferedEvent) (count, size int64) {
	for _, buffered := range events {
		size += buffered.size
	}
	return int64(len(events)), size
}

// findBufferedDedupe 报告本事务可见的 Run 缓冲区里是否有去重键为 key 的事件。
func (t *memExecutionTx) findBufferedDedupe(runID, key string) bool {
	return slices.ContainsFunc(t.bufferedEvents(runID), func(buffered bufferedEvent) bool {
		k, ok := history.DedupeKey(buffered.event)
		return ok && k == key
	})
}

// bufferEvent 把已准入缓冲的事件（execution.AdmitFact）记进本事务的缓冲写入：按「已提交 + 已缓冲 + 本条」检查
// History 硬上限，返回 BufferedEventID。
func (t *memExecutionTx) bufferEvent(runID string, event history.Event) (int64, error) {
	if err := t.locks.BufferedEventRows(runID); err != nil {
		return 0, err
	}
	size, err := execution.EstimateBufferedEventSize(event)
	if err != nil {
		return 0, err
	}
	if err := t.checkHistoryBudget(runID, []int64{size}, false); err != nil {
		return 0, err
	}
	t.pendingBufferOps = append(t.pendingBufferOps, pendingBufferOp{runID: runID, event: &bufferedEvent{event: event, size: size}})
	return execution.BufferedEventID, nil
}

// flushBuffered 把 Run 的缓冲事件按到达顺序写入 History（execution.WireBufferedEvents 分配 ID、接线），清空缓冲区。
// 缓冲事件已在准入时计入 History 硬上限，这里不再检查。缓冲区为空时什么也不做。
func (t *memExecutionTx) flushBuffered(runID, treeID, branchID string) error {
	buffered := t.bufferedEvents(runID)
	if len(buffered) == 0 {
		return nil
	}
	if err := t.locks.BufferedEventRows(runID); err != nil {
		return err
	}
	state, err := t.GetWorkflowExecutionStateForUpdate(runID)
	if err != nil {
		return err
	}
	// History 里已有同一去重键的事件（只会是缓冲非空期间旁路写入的旧数据）时跳过它，与 MySQL 后端一致；已被本次 WFT 的
	// 命令取消的 Timer 的 TimerFired 丢弃（execution.FlushableBufferedEvent）。
	events := make([]history.Event, 0, len(buffered))
	for _, b := range buffered {
		if key, ok := history.DedupeKey(b.event); ok && t.historyHasDedupe(runID, key) {
			continue
		}
		if !execution.FlushableBufferedEvent(state, b.event) {
			continue
		}
		events = append(events, b.event)
	}
	wired := execution.WireBufferedEvents(events, t.nextEventID(runID))
	for _, event := range wired {
		stored, size, err := storedEvent(event)
		if err != nil {
			return err
		}
		t.pendingEvents = append(t.pendingEvents, pendingEvent{runID: runID, treeID: treeID, branchID: branchID, event: stored, size: size})
	}
	t.pendingBufferOps = append(t.pendingBufferOps, pendingBufferOp{runID: runID})
	return execution.RecordFlushedActivityStarts(t, runID, wired)
}

// applyBufferOps 把本事务对 runID 缓冲区的准入与 flush 按顺序记到 state 上（execution.ApplyBufferedEvent；flush 归零）。
func (t *memExecutionTx) applyBufferOps(state *execution.WorkflowExecutionState, runID string) {
	for _, op := range t.pendingBufferOps {
		if op.runID != runID {
			continue
		}
		if op.event == nil {
			state.SetBufferedEvents(0, 0)
		} else {
			execution.ApplyBufferedEvent(state, op.event.event, op.event.size)
		}
	}
}

// flushStrandedBuffer 是追加 WorkflowTaskScheduled 前与提交前的兜底（execution.CheckBufferedEventsFlushed）：没有 started
// WFT 的 Run 缓冲区非空时，测试里返回错误，生产 flush（branch 取自 Run）。
func (t *memExecutionTx) flushStrandedBuffer(runID string) error {
	state, err := t.GetWorkflowExecutionStateForUpdate(runID)
	if err != nil {
		return err
	}
	flush, err := execution.CheckBufferedEventsFlushed(state)
	if err != nil || !flush {
		return err
	}
	run, err := t.GetRunForUpdate(runID)
	if err != nil {
		return err
	}
	branch, err := execution.DeserializeBranchToken(run.BranchToken)
	if err != nil {
		return err
	}
	return t.flushBuffered(runID, branch.TreeID, branch.BranchID)
}

// commitBufferOps 把本事务的缓冲写入应用到已提交的缓冲区与 execution state（applyBufferOps）。在事件提交之后调用。
func (t *memExecutionTx) commitBufferOps() error {
	touched := map[string]bool{}
	for _, op := range t.pendingBufferOps {
		touched[op.runID] = true
	}
	for runID := range touched {
		events := t.bufferedEvents(runID)
		if len(events) == 0 {
			delete(t.buffered, runID)
		} else {
			t.buffered[runID] = events
		}
		state, err := t.executionStates.GetWorkflowExecutionState(runID)
		if err != nil {
			return err
		}
		t.applyBufferOps(state, runID)
		t.executionStates.put(state)
	}
	return nil
}

// bufferedEventsByDedupeKeys 返回已提交的 Run 缓冲区里去重键属于 keys 的事件，ID 为 0（还没有写入 History）。
func (m *ExecutionManager) bufferedEventsByDedupeKeys(runID string, keys []string) []history.Event {
	var result []history.Event
	for _, buffered := range m.buffered[runID] {
		if key, ok := history.DedupeKey(buffered.event); ok && slices.Contains(keys, key) {
			result = append(result, buffered.event)
		}
	}
	return result
}
