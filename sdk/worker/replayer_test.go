package worker

import (
	"testing"

	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/service/engine"
)

// TestServerRefusal：只有没解决的拒收算数。cause 用 Server 的常量，SDK 里抄的值写错时这里失败。
func TestServerRefusal(t *testing.T) {
	t.Parallel()
	failed := func(cause string) history.Event {
		return history.NewWorkflowTaskFailedEvent(history.WorkflowTaskFailedEvent{Cause: cause})
	}
	refused := failed(execution.WorkflowTaskFailedCauseBadScheduleActivityAttributes)
	completed := history.Event{WorkflowTaskCompleted: &history.WorkflowTaskCompletedEvent{}}
	for name, c := range map[string]struct {
		events []history.Event
		want   string
	}{
		"refused":                        {[]history.Event{completed, refused}, execution.WorkflowTaskFailedCauseBadScheduleActivityAttributes},
		"accepted later":                 {[]history.Event{refused, completed}, ""},
		"new events while closing":       {[]history.Event{completed, failed(execution.WorkflowTaskFailedCauseUnhandledEvents)}, ""},
		"reset":                          {[]history.Event{completed, failed(execution.WorkflowTaskFailedCauseResetWorkflow)}, ""},
		"resumed after refusal":          {[]history.Event{refused, failed(execution.WorkflowTaskFailedCauseRunResumed)}, execution.WorkflowTaskFailedCauseBadScheduleActivityAttributes},
		"nondeterminism is replay's job": {[]history.Event{completed, failed(history.WorkflowTaskFailedCauseNonDeterministic)}, ""},
		"no route":                       {[]history.Event{failed(engine.WorkflowTaskFailedCauseActivityRouteUnavailable)}, causeActivityRouteUnavailable},
	} {
		got := ""
		if refusal := serverRefusal(c.events); refusal != nil {
			got = refusal.Cause
		}
		if got != c.want {
			t.Errorf("%s: refusal = %q, want %q", name, got, c.want)
		}
	}
}
