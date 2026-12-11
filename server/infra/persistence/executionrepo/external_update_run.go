package executionrepo

import (
	"fmt"

	"github.com/donutnomad/gsql"
	infradb "github.com/donutnomad/tenuto/server/infra/db"
)

// 外部 Update 操作的记录（tenuto_external_update_runs，见 execution.RecordExternalUpdateRun 与
// execution.RecordExternalUpdateFailure）：接受 Update 的事务或写回请求失败的调用方事务插入，执行者在 Update-With-Start
// 之前按主键点读；行随记下的 Run（接受它的目标 Run，或写回失败的调用方 Run）在保留期删除（deleteRunRows）。

// InsertExternalUpdateRun 插入一行；主键已有行时不改它（onDuplicateKeyNoop），再用加锁读取出记录的 Run：加锁读读最新
// 提交的版本，看得到快照之后其他事务提交的行。
func (t *gormExecutionTx) InsertExternalUpdateRun(requestID, runID string) (string, bool, error) {
	t.locks.Leaf()
	created := t.db.Clauses(onDuplicateKeyNoop("request_id")).
		Create(&ExternalUpdateRunPO{RequestID: requestID, RunID: runID, CreatedAt: t.store.clock.Now()})
	if created.Error != nil || created.RowsAffected > 0 {
		return runID, created.Error == nil, created.Error
	}
	rows, err := infradb.Find(t.db, gsql.From[ExternalUpdateRunPO](ExternalUpdateRunSchema).
		Where(ExternalUpdateRunSchema.RequestID.Eq(requestID)).
		ForUpdate())
	if err != nil {
		return "", false, err
	}
	if len(rows) == 0 {
		return "", false, fmt.Errorf("external update %s: insert hit an existing row that is gone", requestID)
	}
	return rows[0].RunID, false, nil
}

// GetExternalUpdateRunID 按主键点读。
func (s *Repository) GetExternalUpdateRunID(requestID string) (string, bool, error) {
	rows, err := infradb.Find(s.db, gsql.From[ExternalUpdateRunPO](ExternalUpdateRunSchema).
		Where(ExternalUpdateRunSchema.RequestID.Eq(requestID)).
		Limit(1))
	if err != nil || len(rows) == 0 {
		return "", false, err
	}
	return rows[0].RunID, true, nil
}
