package persistence

import (
	"testing"

	"github.com/donutnomad/tenuto/server/biz/domain/dispatch"
	"github.com/donutnomad/tenuto/server/biz/domain/dispatch/dispatchtest"
)

// Worker 版本仓储的契约与内存实现共用 dispatchtest；gorm 特有的行级断言在 dispatchrepo 包。

func TestWorkerVersionRepositoryContract(t *testing.T) {
	t.Parallel()
	dispatchtest.RunWorkerVersionRepositoryContract(t, func(t *testing.T) dispatch.WorkerVersionRepository { return newTestStore(t).WorkerVersions })
}
