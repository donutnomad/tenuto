package sdkgen_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/internal/executor/interpreter"
	"github.com/donutnomad/tenuto/program"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
)

// ctx 的来源看不出时放行：闭包的参数由调用它的地方决定，在闭包里重新赋值不改变这一点；名叫 Go 的自定义方法不是 workflow.Go。
func TestActivityTimeoutFromUnknownContext(t *testing.T) {
	t.Parallel()
	const derived = "func(ctx workflow.Context) error {\n\t\tctx, cancel := workflow.WithCancel(ctx)\n\t\tdefer cancel()\n\t\treturn act.CallRun(ctx, act.In{})\n\t}"
	const options = "workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})"
	for _, tc := range []struct{ name, body, extra string }{
		{"closure variable", "\trun := " + derived + "\n\treturn nil, run(" + options + ")\n", ""},
		{"closure variable adds a layer", "\trun := func(ctx workflow.Context) error {\n\t\tctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{TaskQueue: \"q\"})\n\t\treturn act.CallRun(ctx, act.In{})\n\t}\n\treturn nil, run(" + options + ")\n", ""},
		{"called in place", "\terr := " + derived + "(" + options + ")\n\treturn nil, err\n", ""},
		{"passed to a helper", "\treturn nil, with(ctx, " + derived + ")\n", "\nfunc with(ctx workflow.Context, fn func(workflow.Context) error) error {\n\treturn fn(" + options + ")\n}\n"},
		{"method named Go", "\tr := runner{}\n\treturn nil, r.Go(ctx, " + derived + ")\n", "\ntype runner struct{ N int }\n\nfunc (r runner) Go(ctx workflow.Context, fn func(workflow.Context) error) error {\n\treturn fn(" + options + ")\n}\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			files := errorOnlyFlow(tc.body)
			files["flows/workflow.go"] += tc.extra
			if _, err := generateShared(t, sharedFixture(t, files), ""); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// 同一个文件里另一条 Workflow 用到、或注释里写到 WithActivityOptions，不放松这一条 Workflow 的超时检查。
func TestActivityTimeoutCheckIsPerWorkflow(t *testing.T) {
	t.Parallel()
	const other = `
// @Workflow(type="t.other")
func Other(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	return nil, sendIt(ctx)
}

func sendIt(ctx workflow.Context) error {
	return act.CallRun(ctx, act.In{})
}
`
	for name, body := range map[string]string{
		"used by another workflow": contextOptionsSetup + "\treturn nil, act.CallRun(ctx, act.In{})\n",
		"named in a comment":       "\t// WithActivityOptions\n\treturn nil, act.CallRun(ctx, act.In{}, options)\n",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			files := errorOnlyFlow(body)
			files["flows/workflow.go"] += other
			if _, err := generateShared(t, sharedFixture(t, files), ""); err == nil || !strings.Contains(err.Error(), "没有设置 StartToCloseTimeout") {
				t.Fatalf("error = %v", err)
			}
		})
	}
}

// WaitGroup.Go 把自己的 ctx 传给闭包，与 workflow.Go 相同：主流程的 ctx 没有选项时，协程里的调用照样报错。
func TestActivityTimeoutInWaitGroupLane(t *testing.T) {
	t.Parallel()
	const lane = "\tctx, cancel := workflow.WithCancel(ctx)\n\tdefer cancel()\n\tother := workflow.WithActivityOptions(ctx, options)\n\t_ = other\n\twg := workflow.NewWaitGroup(ctx)\n\twg.Go(%s, func(ctx workflow.Context) {\n\t\tif err := act.CallRun(ctx, act.In{}); err != nil {\n\t\t\tpanic(err)\n\t\t}\n\t})\n\twg.Wait(ctx)\n\treturn nil, nil\n"
	if _, err := generateShared(t, sharedFixture(t, errorOnlyFlow(fmt.Sprintf(lane, "other"))), ""); err != nil {
		t.Fatal(err)
	}
	if _, err := generateShared(t, sharedFixture(t, errorOnlyFlow(fmt.Sprintf(lane, "ctx"))), ""); err == nil || !strings.Contains(err.Error(), "没有设置 StartToCloseTimeout") {
		t.Fatalf("error = %v", err)
	}
}

// Handler 启动的协程在 Handler 返回之后继续运行，在那里等 AllHandlersFinished 会等到。
func TestHandlerLaneMayWaitForHandlers(t *testing.T) {
	t.Parallel()
	const wait = "func(ctx workflow.Context) {\n\t\t\t_ = workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) })\n\t\t}"
	for name, start := range map[string]string{
		"inline":   "workflow.Go(ctx, " + wait + ")",
		"variable": "drain := " + wait + "\n\t\tworkflow.Go(ctx, drain)",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			files := errorOnlyFlow("\t_ = act.In{}\n\treturn nil, workflow.SetUpdateHandler(ctx, \"u\", func(ctx workflow.Context) error {\n\t\t" + start + "\n\t\treturn nil\n\t})\n")
			if _, err := generateShared(t, sharedFixture(t, files), ""); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// 桥的 ctx 实参与 Go 一样只求值一次，并且先于输入：Activity 桥的各种语句形态与子 Workflow 桥。
func TestBridgeContextIsEvaluatedOnce(t *testing.T) {
	t.Parallel()
	const body = `	trace := ""
	next := func(name string) workflow.Context {
		trace += name + ";"
		return workflow.WithActivityOptions(ctx, options)
	}
	build := func(name string) act.In {
		trace += "in-" + name + ";"
		return act.In{A: name}
	}
	if err := act.CallRun(next("init"), build("init")); err != nil {
		return nil, err
	}
	err := act.CallSend(next("params"), "a", 1, nil)
	if err != nil {
		return nil, err
	}
	bound := act.FuncRun(next("bound"), build("bound"))
	if err := bound(); err != nil {
		return nil, err
	}
	run := func() error { return act.CallRun(next("return"), build("return")) }
	if err := run(); err != nil {
		return nil, err
	}
	return map[string]any{"trace": trace}, nil
`
	const want = "init;in-init;params;bound;in-bound;return;in-return;"
	for _, lang := range []string{program.WLangLanguageV1, program.WLangLanguageV2} {
		t.Run(lang, func(t *testing.T) {
			t.Parallel()
			result, err := generateShared(t, sharedFixture(t, errorOnlyFlow(body)), lang)
			if err != nil {
				t.Fatal(err)
			}
			var events []historypkg.Event
			add := func(event historypkg.Event) {
				event.ID = int64(len(events) + 1)
				events = append(events, event)
			}
			add(historypkg.NewWorkflowStartedEvent(map[string]any{}, "", "", "t.flow", "", 0))
			for range 6 {
				commands, err := interpreter.NewWorkflowExecutor(result.Workflow, slices.Clone(events)).Execute()
				if err != nil {
					t.Fatal(err)
				}
				add(historypkg.Event{WorkflowTaskCompleted: &historypkg.WorkflowTaskCompletedEvent{}})
				for _, command := range commands {
					switch command.Type {
					case historypkg.CmdScheduleActivity:
						add(historypkg.NewActivityScheduledEvent(historypkg.ActivityScheduledEvent{ActivityID: command.ActivityID, ActivityType: command.ActivityType}))
						add(historypkg.NewActivityCompletedEvent(historypkg.ActivityCompletedEvent{ActivityID: command.ActivityID, ScheduledEventID: int64(len(events))}))
					case historypkg.CmdCompleteWorkflow:
						if got := fmt.Sprint(command.Output["trace"]); got != want {
							t.Fatalf("trace = %s\nwant    %s", got, want)
						}
						return
					}
				}
			}
			t.Fatal("workflow did not complete")
		})
	}
}
