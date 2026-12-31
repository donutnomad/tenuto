package tenutotest

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/donutnomad/tenuto/sdk/client"
)

// pausedClient 只应答检查暂停 Run 用到的两个读取：经公开 API 造不出确定的 ConfigError。
type pausedClient struct{ client.Client }

func (pausedClient) ListWorkflow(context.Context, client.ListWorkflowOptions) (*client.ListWorkflowResult, error) {
	return &client.ListWorkflowResult{Executions: []client.WorkflowExecutionInfo{{WorkflowID: "order-1", RunID: "run-1"}}}, nil
}

func (pausedClient) DescribeWorkflowExecution(context.Context, string, string) (*client.WorkflowExecutionDescription, error) {
	return &client.WorkflowExecutionDescription{WorkflowID: "order-1", RunID: "run-1", WorkflowType: "order", ConfigError: "no usable program"}, nil
}

type recordingTB struct {
	testing.TB
	errors []any
}

func (r *recordingTB) Error(args ...any) { r.errors = append(r.errors, args...) }

func TestPausedRunFailsTheTest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		recorded := &recordingTB{TB: t}
		env := &Env{t: recorded, system: pausedClient{}, reported: map[string]bool{}, guard: &stallGuard{}, options: Options{MaxTime: 24 * time.Hour}}
		env.ctx, env.cancel = context.WithCancelCause(context.Background())
		stop := make(chan struct{})
		defer close(stop)
		go env.watch(stop)
		<-env.ctx.Done()
		if cause := context.Cause(env.ctx); len(recorded.errors) != 1 || !strings.Contains(cause.Error(), "order (workflow ID order-1) is paused: no usable program") {
			t.Errorf("cause = %v errors = %v", cause, recorded.errors)
		}
	})
}
