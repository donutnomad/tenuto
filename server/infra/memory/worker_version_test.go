package memory_test

import (
	"testing"

	"github.com/donutnomad/tenuto/server/biz/domain/dispatch"
	"github.com/donutnomad/tenuto/server/biz/domain/dispatch/dispatchtest"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

func TestWorkerVersionRepositoryContract(t *testing.T) {
	dispatchtest.RunWorkerVersionRepositoryContract(t, func(*testing.T) dispatch.WorkerVersionRepository {
		return memory.NewWorkerVersionRepository()
	})
}
