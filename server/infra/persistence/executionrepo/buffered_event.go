package executionrepo

import (
	"fmt"

	"github.com/donutnomad/gsql"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	infradb "github.com/donutnomad/tenuto/server/infra/db"
	"gorm.io/gorm"
)

// bufferEvent 把已准入缓冲的事件（execution.AdmitFact）写进 Run 的缓冲区：先按去重键查 History（加锁读），再插入缓冲行；
// (run_id, dedupe_key) 撞键说明同一事实已在缓冲区里。按「已提交 + 已缓冲 + 本条」检查 History 硬上限。返回
// BufferedEventID；去重命中 History 时返回那条事件的 ID 与 inserted=false。调用方持有 state 行锁。
func (t *gormExecutionTx) bufferEvent(state *execution.WorkflowExecutionState, branchID string, event history.Event, dedupeKey *string) (int64, bool, error) {
	runID := state.RunID
	if err := t.locks.BufferedEventRows(runID); err != nil {
		return 0, false, err
	}
	if dedupeKey != nil {
		if id, found, err := findDedupedEventID(t.db, branchID, *dedupeKey); err != nil || found {
			return id, false, err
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
	row := &BufferedEventPO{
		RunID: runID, Seq: state.BufferedEventCount, Type: string(event.EventType()), DedupeKey: dedupeKey,
		Timestamp: event.Timestamp, EventSizeBytes: size, EventJSON: eventJSON,
	}
	result := t.db.Clauses(onDuplicateKeyNoop("run_id")).Create(row)
	if result.Error != nil {
		return 0, false, result.Error
	}
	if result.RowsAffected == 0 {
		// seq 取自持有行锁的 state，(run_id, seq) 不会重复；没有写入只能是去重键已在缓冲区里。
		if dedupeKey != nil {
			if found, err := bufferedDedupeExists(t.db, runID, *dedupeKey); err != nil || found {
				return execution.BufferedEventID, false, err
			}
		}
		return 0, false, fmt.Errorf("buffer event %s of run %s: seq %d already exists", event.EventType(), runID, row.Seq)
	}
	state.SetBufferedEvents(state.BufferedEventCount+1, state.BufferedSizeBytes+size)
	return execution.BufferedEventID, true, nil
}

// flushBuffered 把 Run 的缓冲事件按 seq 顺序写入 History（execution.WireBufferedEvents 分配 ID、接线），删除缓冲行。
// 缓冲事件已在准入时计入 History 硬上限，这里不再检查。
//
// 缓冲区是否为空看持有行锁的 state（准入与 flush 都在这把锁下改它），为空时不读表。读缓冲行必须加锁读：InnoDB 的
// 一致性读快照在事务第一次普通读时建立，可能早于本事务取得 state 行锁；普通 SELECT 会漏掉另一个事务在快照之后、
// 本事务取锁之前提交的缓冲行，随后按 run_id 的 DELETE 却会删掉它们，事实静默丢失。
func (t *gormExecutionTx) flushBuffered(state *execution.WorkflowExecutionState, treeID, branchID string) error {
	if state.BufferedEventCount == 0 {
		return nil
	}
	runID := state.RunID
	if err := t.locks.BufferedEventRows(runID); err != nil {
		return err
	}
	rows, err := infradb.Find(t.db, gsql.From[BufferedEventPO](BufferedEventSchema).
		Where(BufferedEventSchema.RunID.Eq(runID)).
		Order(BufferedEventSchema.Seq).
		ForUpdate())
	if err != nil {
		return err
	}
	if err := gsql.From[BufferedEventPO](BufferedEventSchema).
		Where(BufferedEventSchema.RunID.Eq(runID)).Delete(t.db).Error; err != nil {
		return err
	}
	events := make([]history.Event, len(rows))
	for i, row := range rows {
		event, err := history.DecodeEventJSON(row.EventJSON)
		if err != nil {
			return fmt.Errorf("decode buffered event %d of run %s: %w", row.Seq, runID, err)
		}
		events[i] = event
	}
	state.SetBufferedEvents(0, 0)
	// 去重键随缓冲行搬进 tenuto_events：准入时已查过 History，同一事务内撞键说明不变式被破坏。
	for i, event := range execution.WireBufferedEvents(events, state.NextEventID) {
		key := rows[i].DedupeKey
		if _, inserted, err := t.insertEvent(state, treeID, branchID, event, key, false); err != nil {
			return err
		} else if !inserted {
			return fmt.Errorf("flush buffered event %s of run %s: dedupe key %q already in history", event.EventType(), runID, *key)
		}
	}
	return nil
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

// bufferedDedupeExists 加锁读取 Run 缓冲区里是否有去重键为 dedupeKey 的事件。
func bufferedDedupeExists(db *gorm.DB, runID, dedupeKey string) (bool, error) {
	row, err := gsql.From[BufferedEventPO](BufferedEventSchema).
		Where(BufferedEventSchema.RunID.Eq(runID), BufferedEventSchema.DedupeKey.Eq(&dedupeKey)).
		ForUpdate().Take(db)
	return row != nil, err
}

// bufferedEventsByDedupeKeys 返回 Run 缓冲区里去重键属于 keys 的事件（非事务读），按到达顺序，ID 为 0。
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
