package executionrepo

import (
	"fmt"

	"github.com/donutnomad/gsql"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	infradb "github.com/donutnomad/tenuto/server/infra/db"
)

// ============================================
// 缓冲行的访问方式
// ============================================
// 事务内对 tenuto_buffered_events 的读写一律按主键 (run_id, seq) 等值访问已存在的行：缓冲区的行数是持有 state 行锁读到的
// BufferedEventCount，seq 恰好是 0..count-1。REPEATABLE READ 下按 run_id 的范围加锁读或范围 DELETE 会锁住间隙；Run ID 是
// UUIDv7、表又稀疏，相邻的 Run 共享间隙，两个 Run 的 Signal 事务各自扑空查重之后 INSERT，插入意向锁互相等待成死锁，
// flush 最新 Run 时的 next-key 锁也会挡住更新的 Run 的插入。主键等值命中已存在的行只加记录锁，新行的插入不会被挡。
// 去重在这组加锁读到的行里比对 dedupe_key，不走唯一索引上会扑空的查询。
// ============================================

// lockBufferedRows 按主键加锁读 Run 缓冲区的全部行（seq 0..count-1），按 seq 升序。调用方持有 state 行锁，count 来自它。
// 加锁读读到最新提交的行，不受较早建立的一致性读快照影响：普通读会漏掉快照之后、本事务取锁之前提交的行，随后按主键的
// DELETE 却不会删到它们，事实就留在表里与 state 的计数对不上。
func (t *gormExecutionTx) lockBufferedRows(state *execution.WorkflowExecutionState) ([]*BufferedEventPO, error) {
	if state.BufferedEventCount == 0 {
		return nil, nil
	}
	if err := t.locks.BufferedEventRows(state.RunID); err != nil {
		return nil, err
	}
	rows, err := infradb.Find(t.db, gsql.From[BufferedEventPO](BufferedEventSchema).
		Where(BufferedEventSchema.RunID.Eq(state.RunID), BufferedEventSchema.Seq.In(bufferedSeqs(state.BufferedEventCount)...)).
		Order(BufferedEventSchema.Seq).
		ForUpdate())
	if err != nil {
		return nil, err
	}
	if int64(len(rows)) != state.BufferedEventCount {
		return nil, fmt.Errorf("run %s: execution state counts %d buffered events, table has %d", state.RunID, state.BufferedEventCount, len(rows))
	}
	return rows, nil
}

func bufferedSeqs(count int64) []int64 {
	seqs := make([]int64, count)
	for i := range seqs {
		seqs[i] = int64(i)
	}
	return seqs
}

// ListBufferedEventTypes 返回 Run 缓冲区里事件的类型，按 seq 顺序（在 lockBufferedRows 读到的行里取）。
func (t *gormExecutionTx) ListBufferedEventTypes(runID string) ([]history.EventType, error) {
	state, err := t.lockedState(runID)
	if err != nil {
		return nil, err
	}
	rows, err := t.lockBufferedRows(state)
	if err != nil {
		return nil, err
	}
	types := make([]history.EventType, len(rows))
	for i, row := range rows {
		types[i] = history.EventType(row.Type)
	}
	return types, nil
}

// bufferedDedupe 报告 Run 缓冲区里是否有去重键为 dedupeKey 的事件（在 lockBufferedRows 读到的行里比对）。
func (t *gormExecutionTx) bufferedDedupe(state *execution.WorkflowExecutionState, dedupeKey string) (bool, error) {
	rows, err := t.lockBufferedRows(state)
	if err != nil {
		return false, err
	}
	for _, row := range rows {
		if row.DedupeKey != nil && *row.DedupeKey == dedupeKey {
			return true, nil
		}
	}
	return false, nil
}

// bufferEvent 把已准入缓冲的事件（execution.AdmitFact）写进 Run 的缓冲区：先按去重键查 History（加锁读）与缓冲区，再以
// seq = BufferedEventCount 插入一行。按「已提交 + 已缓冲 + 本条」检查 History 硬上限。返回 BufferedEventID；去重命中
// History 时返回那条事件的 ID 与 inserted=false。调用方持有 state 行锁。
func (t *gormExecutionTx) bufferEvent(state *execution.WorkflowExecutionState, branchID string, event history.Event, dedupeKey *string) (int64, bool, error) {
	runID := state.RunID
	if err := t.locks.BufferedEventRows(runID); err != nil {
		return 0, false, err
	}
	if dedupeKey != nil {
		if id, found, err := findDedupedEventID(t.db, branchID, *dedupeKey); err != nil || found {
			return id, false, err
		}
		if found, err := t.bufferedDedupe(state, *dedupeKey); err != nil || found {
			return execution.BufferedEventID, false, err
		}
	}
	size, err := execution.EstimateBufferedEventSize(event)
	if err != nil {
		return 0, false, err
	}
	if err := t.checkHistoryBudget(state, size, false); err != nil {
		return 0, false, err
	}
	eventJSON, err := history.CanonicalEventJSON(event)
	if err != nil {
		return 0, false, err
	}
	if err := t.db.Create(&BufferedEventPO{
		RunID: runID, Seq: state.BufferedEventCount, Type: string(event.EventType()), DedupeKey: dedupeKey,
		Timestamp: event.Timestamp, EventSizeBytes: size, EventJSON: eventJSON,
	}).Error; err != nil {
		return 0, false, err
	}
	execution.ApplyBufferedEvent(state, event, size)
	return execution.BufferedEventID, true, nil
}

// flushBuffered 把 Run 的缓冲事件按 seq 顺序写入 History（execution.WireBufferedEvents 分配 ID、接线），按主键删除缓冲行，
// 并把 flush 出的 ActivityStarted 的真实 ID 回写到 Activity state（execution.RecordFlushedActivityStarts）。缓冲事件已在
// 准入时计入 History 硬上限，这里不再检查。缓冲区是否为空看持有行锁的 state，为空时不读表。
func (t *gormExecutionTx) flushBuffered(state *execution.WorkflowExecutionState, treeID, branchID string) error {
	rows, err := t.lockBufferedRows(state)
	if err != nil || len(rows) == 0 {
		return err
	}
	runID := state.RunID
	if err := gsql.From[BufferedEventPO](BufferedEventSchema).
		Where(BufferedEventSchema.RunID.Eq(runID), BufferedEventSchema.Seq.In(bufferedSeqs(state.BufferedEventCount)...)).
		Delete(t.db).Error; err != nil {
		return err
	}
	// 已被本次 WFT 的命令取消的 Timer 的 TimerFired 丢弃（execution.FlushableBufferedEvent）；缓冲行整批删除，seq 不受影响。
	events := make([]history.Event, 0, len(rows))
	keys := make([]*string, 0, len(rows))
	for _, row := range rows {
		event, err := history.DecodeEventJSON(row.EventJSON)
		if err != nil {
			return fmt.Errorf("decode buffered event %d of run %s: %w", row.Seq, runID, err)
		}
		if !execution.FlushableBufferedEvent(state, event) {
			continue
		}
		events = append(events, event)
		keys = append(keys, row.DedupeKey)
	}
	state.SetBufferedEvents(0, 0)
	// 去重键随缓冲行搬进 tenuto_events。History 里已有同键的事件（只会是缓冲非空期间旁路写入的旧数据）时跳过这一行：
	// 事实已经在 History 里，不能让它卡住这个 Run 之后的每一次 WFT 关闭。
	written := make([]history.Event, 0, len(events))
	for i, event := range execution.WireBufferedEvents(events, state.NextEventID) {
		event.ID = state.NextEventID
		if _, inserted, err := t.insertEvent(state, treeID, branchID, event, keys[i], false); err != nil {
			return err
		} else if inserted {
			written = append(written, event)
		}
	}
	return execution.RecordFlushedActivityStarts(t, runID, written)
}

// flushStrandedBuffer 是追加 WorkflowTaskScheduled 前与提交前的兜底（execution.CheckBufferedEventsFlushed）：没有 started
// WFT 的 Run 缓冲区非空时，测试里返回错误，生产 flush（branch 取自 Run）。
func (t *gormExecutionTx) flushStrandedBuffer(state *execution.WorkflowExecutionState) error {
	flush, err := execution.CheckBufferedEventsFlushed(state)
	if err != nil || !flush {
		return err
	}
	run, err := t.GetRunForUpdate(state.RunID)
	if err != nil {
		return err
	}
	branch, err := runBranch(run)
	if err != nil {
		return err
	}
	return t.flushBuffered(state, branch.TreeID, branch.BranchID)
}

// bufferedEventsByDedupeKeys 返回 Run 缓冲区里去重键属于 keys 的事件（非事务的一致性读，不加锁），按到达顺序，ID 为 0。
func bufferedEventsByDedupeKeys(db infradb.DB, runID string, keys []string) ([]history.Event, error) {
	rows, err := infradb.Find(db, gsql.From[BufferedEventPO](BufferedEventSchema).
		Where(BufferedEventSchema.RunID.Eq(runID), BufferedEventSchema.DedupeKey.In(keys...)).
		Order(BufferedEventSchema.Seq))
	if err != nil {
		return nil, err
	}
	events := make([]history.Event, 0, len(rows))
	for _, row := range rows {
		event, err := history.DecodeEventJSON(row.EventJSON)
		if err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	return events, nil
}
