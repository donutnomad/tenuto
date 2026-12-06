package executionrepo

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/donutnomad/gsql"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	infradb "github.com/donutnomad/tenuto/server/infra/db"
	"gorm.io/gorm/clause"
)

// 投递意图（outbox，tenuto_run_tasks）：事务内的写入由 gormExecutionTx 实现，扫描器与快路径的单语句读写由
// Repository 实现。时间列与 last_error 按领域层的 execution.RunTaskTime、RunTaskError 写入，与内存后端一致。

var _ execution.RunTaskStore = (*Repository)(nil)

// runTaskUpsertColumns 是撞主键时改写的列：除主键与 created_at 外的全部列。
var runTaskUpsertColumns = []string{
	"namespace", "attempt", "stamp", "fire_at", "deliveries", "last_delivered_at", "last_error", "trace_context_json", "updated_at",
}

// UpsertRunTask 是一条 INSERT … ON DUPLICATE KEY UPDATE：补投记账归零，created_at 保留。
func (t *gormExecutionTx) UpsertRunTask(task *execution.RunTask) error {
	t.locks.Leaf()
	row, err := runTaskRow(task, t.store.clock.Now())
	if err != nil {
		return err
	}
	t.recordWorkflowTaskIntent(task.RunTaskKey, true)
	return t.db.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "run_id"}, {Name: "kind"}, {Name: "scheduled_event_id"}},
		DoUpdates: clause.AssignmentColumns(runTaskUpsertColumns),
	}).Create(row).Error
}

// runTaskRow 把 task 改成 Normalize 之后的样子，返回要插入的行。
func runTaskRow(task *execution.RunTask, now time.Time) (*RunTaskPO, error) {
	task.ApplyDefaultFireAt(now)
	task.Normalize()
	traceContext, err := marshalStringMap(task.TraceContext)
	if err != nil {
		return nil, fmt.Errorf("run task trace context: %w", err)
	}
	return &RunTaskPO{
		RunID:            task.RunID,
		Kind:             string(task.Kind),
		ScheduledEventID: task.ScheduledEventID,
		Namespace:        task.Namespace,
		Attempt:          task.Attempt,
		Stamp:            task.Stamp,
		FireAt:           task.FireAt,
		TraceContextJSON: traceContext,
		CreatedAt:        now,
		UpdatedAt:        now,
	}, nil
}

func (t *gormExecutionTx) DeleteRunTask(key execution.RunTaskKey) error {
	t.locks.Leaf()
	t.recordWorkflowTaskIntent(key, false)
	return gsql.From[RunTaskPO](RunTaskSchema).Where(runTaskKeyIs(key)...).Delete(t.db).Error
}

// DeleteRunTasks 先用一次不加锁的读取列出 Run 现有的行，再按主键逐行删除，不用 `DELETE … WHERE run_id = ?` 的范围删：
// MySQL 的可重复读下范围删即使没有命中行也锁住间隙，两个处理不同 Run 的终态事务落在同一个间隙里、各自再插入 child_close
// 或 parent_close_policy 时互相等待（死锁，由 RunInTx 重放）。主键点删只锁存在的行；Run 没有任何行（常见情形）时不加锁。
// 读取是一致性读：本事务写入的行可见。前提：调用事务在任何不加锁读之前已持有该 Run 的 L1 行锁（所有终态入口都以
// GetRunForUpdate / lockedState 开头），run_tasks 行的写入方都持有这把锁，所以快照晚于它们的提交，不会漏看它们写的行；
// 快照之后才由不持 L1 的路径（扫描器、投递）改动的行不属于这里的职责。残留的极低概率死锁：点删一个刚被扫描器删掉的键时
// 取间隙锁，与另一个终态事务互等，由 RunInTx 重放吸收。
func (t *gormExecutionTx) DeleteRunTasks(runID string) error {
	t.locks.Leaf()
	t.recordWorkflowTaskIntent(execution.RunTaskKey{RunID: runID, Kind: execution.RunTaskWorkflowTask}, false)
	rows, err := infradb.Find(t.db, gsql.From[RunTaskPO](RunTaskSchema).Where(RunTaskSchema.RunID.Eq(runID)))
	if err != nil {
		return err
	}
	for _, row := range rows {
		key := execution.RunTaskKey{RunID: row.RunID, Kind: execution.RunTaskKind(row.Kind), ScheduledEventID: row.ScheduledEventID}
		if err := gsql.From[RunTaskPO](RunTaskSchema).Where(runTaskKeyIs(key)...).Delete(t.db).Error; err != nil {
			return err
		}
	}
	return nil
}

// ListDueRunTasks 先把 dueBefore 截到毫秒：MySQL 拿 DATETIME(3) 列与亚毫秒参数比较时会把参数四舍五入，
// 进位后会多返回 fire_at 晚于 dueBefore 的行。命中 idx_run_tasks_fire_at：二级索引带主键列，(fire_at, 主键) 的排序不需要额外排序。
func (s *Repository) ListDueRunTasks(dueBefore time.Time, limit int) ([]*execution.RunTask, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("run task scan limit must be positive")
	}
	rows, err := infradb.Find(s.db, gsql.From[RunTaskPO](RunTaskSchema).
		Where(RunTaskSchema.FireAt.Lte(execution.RunTaskTime(dueBefore))).
		Order(RunTaskSchema.FireAt).
		Order(RunTaskSchema.RunID).
		Order(RunTaskSchema.Kind).
		Order(RunTaskSchema.ScheduledEventID).
		Limit(limit))
	if err != nil {
		return nil, err
	}
	tasks := make([]*execution.RunTask, 0, len(rows))
	for _, row := range rows {
		task, err := runTaskRowToTask(row)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}
	return tasks, nil
}

// GetRunTask 按主键读一行，不存在时返回 nil。
func (s *Repository) GetRunTask(key execution.RunTaskKey) (*execution.RunTask, error) {
	rows, err := infradb.Find(s.db, gsql.From[RunTaskPO](RunTaskSchema).Where(runTaskKeyIs(key)...).Limit(1))
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return runTaskRowToTask(rows[0])
}

// RecordRunTaskDelivery 是一条带 deliveries = ? AND fire_at = ? 条件的 UPDATE；行已被领取事务删除、或删除后
// 以同键重新写入时匹配 0 行。deliveries 每次命中都加一，命中的行一定有列被改写，affected rows 即是否命中。
func (s *Repository) RecordRunTaskDelivery(seen *execution.RunTask, next, now time.Time) (bool, error) {
	result := gsql.From[RunTaskPO](RunTaskSchema).
		Where(append(runTaskKeyIs(seen.RunTaskKey),
			RunTaskSchema.Deliveries.Eq(seen.Deliveries),
			RunTaskSchema.FireAt.Eq(seen.FireAt))...).
		Update(s.db, map[string]any{
			"deliveries":        RunTaskSchema.Deliveries.Add(1),
			"fire_at":           execution.RunTaskTime(next),
			"last_delivered_at": execution.RunTaskTime(now),
			"last_error":        "",
			"updated_at":        s.clock.Now(),
		})
	if result.Error != nil {
		return false, result.Error
	}
	return result.RowsAffected > 0, nil
}

func (s *Repository) DeferRunTask(key execution.RunTaskKey, at time.Time, errMsg string) error {
	return gsql.From[RunTaskPO](RunTaskSchema).
		Where(runTaskKeyIs(key)...).
		Update(s.db, map[string]any{
			"fire_at":    execution.RunTaskTime(at),
			"last_error": execution.RunTaskError(errMsg),
			"updated_at": s.clock.Now(),
		}).Error
}

// DeleteStaleRunTask 是一条带 deliveries = ? AND fire_at = ? 条件的 DELETE。
func (s *Repository) DeleteStaleRunTask(seen *execution.RunTask) (bool, error) {
	result := gsql.From[RunTaskPO](RunTaskSchema).
		Where(append(runTaskKeyIs(seen.RunTaskKey),
			RunTaskSchema.Deliveries.Eq(seen.Deliveries),
			RunTaskSchema.FireAt.Eq(seen.FireAt))...).
		Delete(s.db)
	if result.Error != nil {
		return false, result.Error
	}
	return result.RowsAffected > 0, nil
}

// CompleteRunTask 是一条按主键的 DELETE。
func (s *Repository) CompleteRunTask(key execution.RunTaskKey) (bool, error) {
	result := gsql.From[RunTaskPO](RunTaskSchema).Where(runTaskKeyIs(key)...).Delete(s.db)
	if result.Error != nil {
		return false, result.Error
	}
	return result.RowsAffected > 0, nil
}

// EnsureRunTask 撞主键时不改任何列（onDuplicateKeyNoop），RowsAffected 为 0。
func (s *Repository) EnsureRunTask(task *execution.RunTask) (bool, error) {
	row, err := runTaskRow(task, s.clock.Now())
	if err != nil {
		return false, err
	}
	created := s.db.Clauses(onDuplicateKeyNoop("run_id")).Create(row)
	if created.Error != nil {
		return false, created.Error
	}
	return created.RowsAffected > 0, nil
}

func runTaskKeyIs(key execution.RunTaskKey) []clause.Expression {
	return []clause.Expression{
		RunTaskSchema.RunID.Eq(key.RunID),
		RunTaskSchema.Kind.Eq(string(key.Kind)),
		RunTaskSchema.ScheduledEventID.Eq(key.ScheduledEventID),
	}
}

func runTaskRowToTask(row *RunTaskPO) (*execution.RunTask, error) {
	traceContext, err := unmarshalStringMap(row.TraceContextJSON)
	if err != nil {
		return nil, fmt.Errorf("run task trace context: %w", err)
	}
	return &execution.RunTask{
		RunTaskKey: execution.RunTaskKey{
			RunID:            row.RunID,
			Kind:             execution.RunTaskKind(row.Kind),
			ScheduledEventID: row.ScheduledEventID,
		},
		Namespace:       row.Namespace,
		Attempt:         row.Attempt,
		Stamp:           row.Stamp,
		FireAt:          row.FireAt,
		Deliveries:      row.Deliveries,
		LastDeliveredAt: row.LastDeliveredAt,
		LastError:       row.LastError,
		TraceContext:    traceContext,
		CreatedAt:       row.CreatedAt,
		UpdatedAt:       row.UpdatedAt,
	}, nil
}

// recordWorkflowTaskIntent 为提交前的 WFT 调度核对记下本事务对 WFT 投递意图的最后一次写入。
func (t *gormExecutionTx) recordWorkflowTaskIntent(key execution.RunTaskKey, wrote bool) {
	if key.Kind != execution.RunTaskWorkflowTask {
		return
	}
	if t.wroteWorkflowTask == nil {
		t.wroteWorkflowTask = make(map[string]bool)
	}
	t.wroteWorkflowTask[key.RunID] = wrote
}

// checkWorkflowTasksScheduled 对本事务持有行锁的每个 Run 做 execution.CheckWorkflowTaskScheduled。
func (t *gormExecutionTx) checkWorkflowTasksScheduled() error {
	for _, runID := range slices.Sorted(maps.Keys(t.states)) {
		if err := execution.CheckWorkflowTaskScheduled(t.states[runID], t.wroteWorkflowTask[runID],
			func() (*execution.Run, error) { return t.GetRunForUpdate(runID) },
			func() ([]*execution.TimerState, error) { return t.ListTimerStates(runID) },
		); err != nil {
			return err
		}
	}
	return nil
}
