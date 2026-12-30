package sdkgen_test

import (
	"strings"
	"testing"
)

const contextOptionsSetup = "\tctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})\n"

// 超时设置在 ctx 上时调用点不用再传选项；生成器沿 ctx 判断，确定没有设置才报错。
func TestActivityTimeoutFromContext(t *testing.T) {
	t.Parallel()
	const missing = "没有设置 StartToCloseTimeout"
	const helper = "\nfunc send(ctx workflow.Context) error {\n\treturn act.CallRun(ctx, act.In{})\n}\n"
	for _, tc := range []struct{ name, body, extra, want string }{
		{name: "assigned to ctx", body: contextOptionsSetup + "\treturn nil, act.CallRun(ctx, act.In{})\n"},
		{name: "call options without a timeout", body: contextOptionsSetup + "\treturn nil, act.CallRun(ctx, act.In{}, workflow.ActivityOptions{TaskQueue: \"q\"})\n"},
		{name: "options in a variable", body: "\tctx = workflow.WithActivityOptions(ctx, options)\n\treturn nil, act.CallRun(ctx, act.In{})\n"},
		{name: "new variable", body: "\tactx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{ScheduleToCloseTimeout: time.Minute})\n\treturn nil, act.CallRun(actx, act.In{})\n"},
		{name: "written in the call", body: "\treturn nil, act.CallRun(workflow.WithActivityOptions(ctx, options), act.In{})\n"},
		{name: "derived contexts", body: contextOptionsSetup + "\tcctx, cancel := workflow.WithCancel(ctx)\n\tdefer cancel()\n\tdctx, _ := workflow.NewDisconnectedContext(cctx)\n\treturn nil, act.CallRun(dctx, act.In{})\n"},
		{name: "layer without a timeout", body: contextOptionsSetup + "\tctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{TaskQueue: \"q\"})\n\treturn nil, act.CallRun(ctx, act.In{})\n"},
		{name: "bound call", body: contextOptionsSetup + "\tbound := act.FuncSend(ctx, \"a\", 1, nil)\n\treturn nil, bound()\n"},
		{name: "direct ExecuteActivity", body: contextOptionsSetup + "\treturn nil, workflow.ExecuteActivity(ctx, act.Run, act.In{}).Get(ctx, nil)\n"},
		{name: "workflow.Go", body: contextOptionsSetup + "\tvar err error\n\tworkflow.Go(ctx, func(ctx workflow.Context) {\n\t\terr = act.CallRun(ctx, act.In{})\n\t})\n\treturn nil, err\n"},
		{name: "helper", body: contextOptionsSetup + "\treturn nil, send(ctx)\n", extra: helper},
		{name: "handler with its own options", body: "\treturn nil, workflow.SetUpdateHandler(ctx, \"u\", func(ctx workflow.Context) error {\n\t" + contextOptionsSetup + "\t\treturn act.CallRun(ctx, act.In{})\n\t})\n"},
		{name: "handler using the outer context", body: contextOptionsSetup + "\treturn nil, workflow.SetUpdateHandler(ctx, \"u\", func(hctx workflow.Context) error {\n\t\treturn act.CallRun(ctx, act.In{})\n\t})\n"},

		{name: "handler without options", body: contextOptionsSetup + "\treturn nil, workflow.SetUpdateHandler(ctx, \"u\", func(ctx workflow.Context) error {\n\t\treturn act.CallRun(ctx, act.In{})\n\t})\n", want: missing},
		{name: "another context has them", body: "\tactx := workflow.WithActivityOptions(ctx, options)\n\t_ = actx\n\treturn nil, act.CallRun(ctx, act.In{})\n", want: missing},
		{name: "options without a timeout", body: "\tctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{TaskQueue: \"q\"})\n\treturn nil, act.CallRun(ctx, act.In{})\n", want: missing},
		{name: "workflow.Go without options", body: "\tactx := workflow.WithActivityOptions(ctx, options)\n\t_ = actx\n\tvar err error\n\tworkflow.Go(ctx, func(ctx workflow.Context) {\n\t\terr = act.CallRun(ctx, act.In{})\n\t})\n\treturn nil, err\n", want: missing},
		{name: "bound call without options", body: "\tactx := workflow.WithActivityOptions(ctx, options)\n\t_ = actx\n\tbound := act.FuncSend(ctx, \"a\", 1, nil)\n\treturn nil, bound()\n", want: missing},
		{name: "helper when no context has options", body: "\treturn nil, send(ctx)\n", extra: helper, want: missing},
		{name: "discarded result", body: "\tworkflow.WithActivityOptions(ctx, options)\n\treturn nil, act.CallRun(ctx, act.In{})\n", want: missing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			files := errorOnlyFlow(tc.body)
			files["flows/workflow.go"] += tc.extra
			_, err := generateShared(t, sharedFixture(t, files), "")
			switch {
			case tc.want == "" && err != nil:
				t.Fatal(err)
			case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "workflow.go:")):
				t.Fatalf("error = %v, want a position and %q", err, tc.want)
			}
		})
	}
}

func TestWorkflowContextRejections(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, old, new, want string }{
		{"handler waits for itself", "\treturn nil, nil\n", "\treturn nil, workflow.SetUpdateHandler(ctx, \"u\", func(ctx workflow.Context) error {\n\t\treturn workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) })\n\t})\n",
			"Update Handler 里的 workflow.AllHandlersFinished(ctx) 恒为 false"},
		{"parameter name", "Flow(ctx workflow.Context", "Flow(c workflow.Context", "的 workflow.Context 形参叫 c；把它改名为 ctx"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			files := errorOnlyFlow("\t_ = act.In{}\n\treturn nil, nil\n")
			files["flows/workflow.go"] = strings.Replace(files["flows/workflow.go"], tc.old, tc.new, 1)
			if _, err := generateShared(t, sharedFixture(t, files), ""); err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "workflow.go:") {
				t.Fatalf("error = %v, want a position and %q", err, tc.want)
			}
		})
	}
}
