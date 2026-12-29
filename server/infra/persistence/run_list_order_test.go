package persistence

import (
	"testing"

	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/domain/execution/executiontest"
)

func TestRunListOrderContract(t *testing.T) {
	t.Parallel()
	executiontest.RunListOrderContract(t, func(t *testing.T) execution.ExecutionManager { return newTestStore(t).Executions })
}

func TestRunListVisibilityContract(t *testing.T) {
	t.Parallel()
	executiontest.RunListVisibilityContract(t, func(t *testing.T) execution.ExecutionManager { return newTestStore(t).Executions })
}

func TestDueItemsContract(t *testing.T) {
	t.Parallel()
	executiontest.DueItemsContract(t, func(t *testing.T) execution.ExecutionManager { return newTestStore(t).Executions })
}

func TestRecoveryRunIDsContract(t *testing.T) {
	t.Parallel()
	executiontest.RecoveryRunIDsContract(t, func(t *testing.T) execution.ExecutionManager { return newTestStore(t).Executions })
}

func TestRunScanWithoutTotalContract(t *testing.T) {
	t.Parallel()
	executiontest.RunScanWithoutTotalContract(t, func(t *testing.T) execution.ExecutionManager { return newTestStore(t).Executions })
}

func TestRunListSearchAttributeContract(t *testing.T) {
	t.Parallel()
	executiontest.RunListSearchAttributeContract(t, func(t *testing.T) execution.ExecutionManager { return newTestStore(t).Executions })
}

func TestRunListPageTokenContract(t *testing.T) {
	t.Parallel()
	executiontest.RunListPageTokenContract(t, func(t *testing.T) execution.ExecutionManager { return newTestStore(t).Executions })
}
