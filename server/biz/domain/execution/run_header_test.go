package execution_test

import (
	"maps"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// 接续、失败重试与 reset 出的 Run 继承 header，它的 WorkflowStarted 事件与 Activity Task 带上同样的值。
func TestDerivedRunsKeepHeader(t *testing.T) {
	now := time.Now()
	header := map[string]string{"tenant": "acme"}
	base := execution.NewRun(execution.NewRunOptions{ID: "base", WorkflowID: "wf", WorkflowType: "orders", WorkflowConfigVersion: "v1", CreatedAt: now, Header: header})
	for name, run := range map[string]*execution.Run{
		"continue-as-new": execution.NewContinuedRun(base, "next", "default", "other", "v1", nil, now),
		"retry":           execution.NewRetryRun(base, "retry", now, nil),
		"reset":           execution.NewResetRun(base, "reset", base.ID, nil, now),
		"retry of retry":  execution.NewRetryRun(execution.NewRetryRun(base, "retry", now, nil), "retry-2", now, nil),
	} {
		if !maps.Equal(run.Header, header) {
			t.Errorf("%s: header = %v", name, run.Header)
		}
		if name != "reset" { // reset 出的 Run 沿用原 Run 的 WorkflowStarted 事件
			if _, _, started, err := execution.PrepareStartedRun(run, "", 0); err != nil || !maps.Equal(started.WorkflowStarted.Header, header) {
				t.Errorf("%s: WorkflowStarted = %+v, err = %v", name, started.WorkflowStarted, err)
			}
		}
		if task := execution.ActivityTaskFromState(run, &execution.ActivityState{RunID: run.ID}); !maps.Equal(task.Header, header) {
			t.Errorf("%s: activity task header = %v", name, task.Header)
		}
	}
}
