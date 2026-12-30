package memory_test

import (
	"os"
	"testing"

	"github.com/donutnomad/tenuto/server/biz/domain/clock"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/domain/execution/executiontest"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// TestMain 关闭提交前的 WFT 调度核对：这里的契约与单元测试直接驱动存储和领域函数，不经过引擎的写路径。
func TestMain(m *testing.M) {
	execution.SkipWorkflowTaskScheduleCheckForTest()
	os.Exit(m.Run())
}

func newContractManager(*testing.T) execution.ExecutionManager { return memory.NewExecutionManager() }

func TestMemoryEventRoundTripContract(t *testing.T) {
	executiontest.EventRoundTripContract(t, newContractManager)
}

func TestMemoryEventNumberTypesContract(t *testing.T) {
	executiontest.EventNumberTypesContract(t, newContractManager)
}

func TestMemoryEventsByDedupeKeysContract(t *testing.T) {
	executiontest.EventsByDedupeKeysContract(t, newContractManager)
}

func TestMemoryStatePatchContract(t *testing.T) {
	executiontest.StatePatchContract(t, newContractManager)
}

func TestMemoryExecutionStateContract(t *testing.T) {
	executiontest.ExecutionStateContract(t, newContractManager)
}

func TestMemoryWorkflowTaskStartContract(t *testing.T) {
	executiontest.WorkflowTaskStartContract(t, newContractManager)
}

func TestMemoryTransactionContract(t *testing.T) {
	executiontest.TransactionContract(t, newContractManager)
}

func TestMemoryHistoryBranchContract(t *testing.T) {
	executiontest.HistoryBranchContract(t, newContractManager)
}

func TestMemoryRunTaskContract(t *testing.T) {
	executiontest.RunTaskContract(t, newContractManager)
}

func TestMemoryExternalUpdateRunContract(t *testing.T) {
	executiontest.ExternalUpdateRunContract(t, newContractManager)
}

func TestMemoryRunReadUnderLockContract(t *testing.T) {
	executiontest.RunReadUnderLockContract(t, newContractManager)
}

func TestMemoryEventTimestampContract(t *testing.T) {
	executiontest.EventTimestampContract(t, func(_ *testing.T, clk clock.Clock) execution.ExecutionManager {
		return memory.NewExecutionManager().WithClock(clk)
	})
}

func TestMemoryStickySessionContract(t *testing.T) {
	executiontest.StickySessionContract(t, newContractManager)
}

func TestMemoryBufferedEventsContract(t *testing.T) {
	executiontest.BufferedEventsContract(t, newContractManager)
}

func TestMemoryRunDiagnosticsContract(t *testing.T) {
	executiontest.RunDiagnosticsContract(t, newContractManager)
}

func TestExecutionManagerRunHeaderContract(t *testing.T) {
	t.Parallel()
	executiontest.RunHeaderContract(t, newContractManager)
}
