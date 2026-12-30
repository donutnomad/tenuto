package persistence

import (
	"testing"

	"github.com/donutnomad/tenuto/server/biz/domain/clock"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/domain/execution/executiontest"
)

func newContractManager(t *testing.T) execution.ExecutionManager { return newTestStore(t).Executions }

func TestGormEventRoundTripContract(t *testing.T) {
	t.Parallel()
	executiontest.EventRoundTripContract(t, newContractManager)
}

func TestGormEventNumberTypesContract(t *testing.T) {
	t.Parallel()
	executiontest.EventNumberTypesContract(t, newContractManager)
}

func TestGormEventsByDedupeKeysContract(t *testing.T) {
	t.Parallel()
	executiontest.EventsByDedupeKeysContract(t, newContractManager)
}

func TestGormStatePatchContract(t *testing.T) {
	t.Parallel()
	executiontest.StatePatchContract(t, newContractManager)
}

func TestGormExecutionStateContract(t *testing.T) {
	t.Parallel()
	executiontest.ExecutionStateContract(t, newContractManager)
}

func TestGormWorkflowTaskStartContract(t *testing.T) {
	t.Parallel()
	executiontest.WorkflowTaskStartContract(t, newContractManager)
}

func TestGormTransactionContract(t *testing.T) {
	t.Parallel()
	executiontest.TransactionContract(t, newContractManager)
}

func TestGormHistoryBranchContract(t *testing.T) {
	t.Parallel()
	executiontest.HistoryBranchContract(t, newContractManager)
}

func TestGormRunTaskContract(t *testing.T) {
	t.Parallel()
	executiontest.RunTaskContract(t, newContractManager)
}

func TestGormExternalUpdateRunContract(t *testing.T) {
	t.Parallel()
	executiontest.ExternalUpdateRunContract(t, newContractManager)
}

func TestGormRunReadUnderLockContract(t *testing.T) {
	t.Parallel()
	executiontest.RunReadUnderLockContract(t, newContractManager)
}

func TestGormEventTimestampContract(t *testing.T) {
	t.Parallel()
	executiontest.EventTimestampContract(t, func(t *testing.T, clk clock.Clock) execution.ExecutionManager {
		return newMySQLStore(t, Config{Clock: clk}).Executions
	})
}

func TestGormStickySessionContract(t *testing.T) {
	t.Parallel()
	executiontest.StickySessionContract(t, newContractManager)
}

func TestGormBufferedEventsContract(t *testing.T) {
	t.Parallel()
	executiontest.BufferedEventsContract(t, newContractManager)
}

func TestGormRunDiagnosticsContract(t *testing.T) {
	t.Parallel()
	executiontest.RunDiagnosticsContract(t, newContractManager)
}

func TestGormRunHeaderContract(t *testing.T) {
	t.Parallel()
	executiontest.RunHeaderContract(t, newContractManager)
}
