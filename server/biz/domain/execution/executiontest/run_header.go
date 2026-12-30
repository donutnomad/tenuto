package executiontest

import (
	"maps"
	"testing"

	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// RunHeaderContract 断言 Run 的 header 写入后原样读回，Run 的更新不改变它，没有 header 的 Run 读回空值。
func RunHeaderContract(t *testing.T, newManager func(t *testing.T) execution.ExecutionManager) {
	manager := newManager(t)
	for id, header := range map[string]map[string]string{"run-header": {"tenant": "acme", "note": "引号 \" 与换行\n"}, "run-plain": nil} {
		createRun(t, manager, execution.NewRun(execution.NewRunOptions{
			ID: id, WorkflowID: "wf-" + id, WorkflowConfigVersion: "v1", CreatedAt: contractNow, Header: header,
		}))
		UpdateRun(t, manager, id, func(run *execution.Run) error {
			return run.MarkTerminal("completed", nil)
		})
		run, err := manager.Get(id)
		if err != nil {
			t.Fatal(err)
		}
		if run.Status != "completed" || !maps.Equal(run.Header, header) {
			t.Errorf("run %s: status = %s, header = %v, want %v", id, run.Status, run.Header, header)
		}
	}
}
