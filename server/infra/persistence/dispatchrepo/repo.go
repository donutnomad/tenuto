package dispatchrepo

import (
	"github.com/donutnomad/gsql"
	"github.com/donutnomad/tenuto/server/biz/domain/dispatch"
	infradb "github.com/donutnomad/tenuto/server/infra/db"
	"gorm.io/gorm"
)

// Repository 是派发聚合的 gorm 仓储：Activity Worker 路由登记（tenuto_activity_worker_versions）。
//
// 任务派发记录（tenuto_task_dispatches）已由投递意图（execution.RunTask，tenuto_run_tasks）取代：本版本不读不写它，
// 滚动升级期间旧版本副本仍会写入；表留到之后的迁移删除，在那之前保留期整树删除经 DeleteRunDispatches 一并删除这些行。
type Repository struct {
	db infradb.DB
}

var _ dispatch.WorkerVersionRepository = (*Repository)(nil)

func New(database infradb.DB) *Repository {
	return &Repository{db: database}
}

// DeleteRunDispatches 在调用方的事务 tx 内删除这些 Run 的全部派发记录，供保留期回收整树删除时调用。
func DeleteRunDispatches(tx *gorm.DB, runIDs []string) error {
	if len(runIDs) == 0 {
		return nil
	}
	return gsql.From[TaskDispatchPO](TaskDispatchSchema).Where(TaskDispatchSchema.RunID.IN(runIDs...)).Delete(tx).Error
}
