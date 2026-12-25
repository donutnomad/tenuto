package executionrepo

import (
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/infra/persistence/schedulerepo"
)

// RecordScheduleStart 在本事务里更新 tenuto_schedules 的一行。
func (t *gormExecutionTx) RecordScheduleStart(start execution.ScheduleStart) error {
	t.locks.Leaf()
	return schedulerepo.New(t.db).RecordStart(start)
}
