package sdkgen_test

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
)

// ============================================
// 绑定参数的桥 FuncX
// ============================================
// 测试策略:
// - Happy Path (v1、v2): 作实参、赋值、立即调用、闭包与循环里、切片元素、函数返回值；同包与跨包契约（含 import 别名），@Activity 与 @RemoteActivity；解释器里核对实际调度的输入
// - Edge Case: 绑定后改 in 与 options 不影响调度；绑定结果调用两次调度两次同样的输入
// - 一致性: activities 与闭包写法相同；生成的包通过 go vet；没有 FuncX 调用时见既有用例
// - Error: 缺超时（行号）、选项展开、当值使用、写在桥调用实参里；手写同名 FuncX 时给警告且不改写
// ============================================

const funcxOps = `package ops

import "context"

type Req struct {
	ID string ` + "`json:\"id\"`" + `
}

type Resp struct {
	ID string ` + "`json:\"id\"`" + `
}

type Msg struct {
	Text string ` + "`json:\"text\"`" + `
}

// @Activity(type="ops.prepare", queue="ops")
func Prepare(ctx context.Context, in Req) (Resp, error) { return Resp{ID: in.ID}, nil }

// @RemoteActivity(type="ops.notify.v1", queue="mail")
type Notify func(ctx context.Context, in Msg) (Resp, error)
`

const funcxFlow = `package flow

import (
	"context"
	"time"

	"IMPORTBASE/ops"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type LocalIn struct {
	ID string ` + "`json:\"id\"`" + `
}

type LocalOut struct {
	ID string ` + "`json:\"id\"`" + `
}

type In struct {
	Msg ops.Msg ` + "`json:\"msg\"`" + `
}

// @Activity(type="flow.local")
func Local(ctx context.Context, in LocalIn) (LocalOut, error) { return LocalOut{ID: in.ID}, nil }

func run(f func() (ops.Resp, error)) (ops.Resp, error) { return f() }

func pick(ctx workflow.Context, id string) func() (ops.Resp, error) {
	return ops.FuncPrepare(ctx, ops.Req{ID: id}, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
}

// @Workflow(type="flow")
func Flow(ctx workflow.Context, in In) (ops.Resp, error) {
	options := workflow.ActivityOptions{StartToCloseTimeout: time.Minute, TaskQueue: "first"}
	req := ops.Req{ID: "bound"}
	bound := ops.FuncPrepare(ctx, req, options)
	req.ID = "changed"
	options.TaskQueue = "second"
	if _, err := bound(); err != nil {
		return ops.Resp{}, err
	}
	if _, err := bound(); err != nil {
		return ops.Resp{}, err
	}
	if _, err := run(ops.FuncPrepare(ctx, ops.Req{ID: "arg"}, options)); err != nil {
		return ops.Resp{}, err
	}
	if _, err := ops.FuncPrepare(ctx, req, options)(); err != nil {
		return ops.Resp{}, err
	}
	for i := 0; i < 2; i++ {
		var next func() (ops.Resp, error)
		next = ops.FuncPrepare(ctx, ops.Req{ID: "loop"}, options)
		if _, err := next(); err != nil {
			return ops.Resp{}, err
		}
	}
	nested := func() error {
		_, err := run(ops.FuncPrepare(
			ctx,
			ops.Req{ID: "closure"},
			options,
		))
		return err
	}
	if err := nested(); err != nil {
		return ops.Resp{}, err
	}
	if _, err := FuncLocal(ctx, LocalIn{ID: "local"}, options)(); err != nil {
		return ops.Resp{}, err
	}
	list := []func() (ops.Resp, error){pick(ctx, "returned")}
	for _, f := range list {
		if _, err := f(); err != nil {
			return ops.Resp{}, err
		}
	}
	return run(ops.FuncNotify(ctx, in.Msg, options))
}
`

func funcxFixture(t *testing.T, flow string) string {
	t.Helper()
	dir, _ := setupBridgeFixture(t, map[string]string{
		"ops/ops.go":   funcxOps,
		"flow/flow.go": flow,
	})
	return filepath.Join(dir, "flow")
}

func funcxGenerate(t *testing.T, dir, lang string) (sdkgen.Plan, sdkgen.PackageResult, error) {
	t.Helper()
	plan, err := sdkgen.Scan(dir)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	for _, bridge := range plan.Bridges {
		if err := os.WriteFile(bridge.Path, bridge.Content, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	plan.Lang = lang
	result, err := sdkgen.Generate(plan)
	return plan, result, err
}

// scheduledActivities 在解释器里跑完 Workflow，每个 Activity 以空输出完成，按调度顺序返回 "type queue input"。
func scheduledActivities(t *testing.T, result sdkgen.PackageResult, input map[string]any) []string {
	t.Helper()
	events := []historypkg.Event{historypkg.NewWorkflowStartedEvent(input, "", "", "flow", "", 0)}
	events[0].ID = 1
	add := func(event historypkg.Event) int64 {
		event.ID = int64(len(events) + 1)
		events = append(events, event)
		return event.ID
	}
	var scheduled []string
	for range 30 {
		commands := executeChildFixture(t, result.Workflow, events)
		add(historypkg.Event{WorkflowTaskCompleted: &historypkg.WorkflowTaskCompletedEvent{}})
		for _, command := range commands {
			if command.Type == historypkg.CmdCompleteWorkflow {
				return scheduled
			}
			if command.Type != historypkg.CmdScheduleActivity {
				t.Fatalf("unexpected command %+v", command)
			}
			scheduled = append(scheduled, fmt.Sprintf("%s %s %v", command.ActivityType, command.TaskQueue, command.Input))
			id := add(historypkg.Event{ActivityScheduled: &historypkg.ActivityScheduledEvent{
				ActivityID: command.ActivityID, ActivityType: command.ActivityType, TaskQueue: command.TaskQueue, Input: command.Input}})
			add(historypkg.Event{ActivityCompleted: &historypkg.ActivityCompletedEvent{
				ActivityID: command.ActivityID, ScheduledEventID: id, ActivityType: command.ActivityType, Output: map[string]any{"id": "x"}}})
		}
	}
	t.Fatalf("workflow did not complete: %v", scheduled)
	return nil
}

func TestFuncBridge(t *testing.T) {
	t.Parallel()
	for _, lang := range []string{"wflang/v1", "wflang/v2"} {
		t.Run(lang, func(t *testing.T) {
			dir := funcxFixture(t, funcxFlow)
			plan, result, err := funcxGenerate(t, dir, lang)
			if err != nil {
				t.Fatalf("Generate: %v", err)
			}
			if len(plan.Warnings) != 0 {
				t.Fatalf("warnings = %q", plan.Warnings)
			}
			got := scheduledActivities(t, result, map[string]any{"msg": map[string]any{"text": "hi"}})
			want := []string{
				"ops.prepare first map[id:bound]",
				"ops.prepare first map[id:bound]",
				"ops.prepare second map[id:arg]",
				"ops.prepare second map[id:changed]",
				"ops.prepare second map[id:loop]",
				"ops.prepare second map[id:loop]",
				"ops.prepare second map[id:closure]",
				"flow.local second map[id:local]",
				"ops.prepare  map[id:returned]",
				"ops.notify.v1 second map[text:hi]",
			}
			// 返回函数的 helper 没有设置 TaskQueue，用注解的队列。
			want[8] = "ops.prepare ops map[id:returned]"
			if !slices.Equal(got, want) {
				t.Fatalf("scheduled:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
			if out, err := vetPackage(dir); err != nil {
				t.Fatalf("go vet: %v\n%s", err, out)
			}

			// 闭包写法得到同样的 activities 表。
			closures := strings.NewReplacer(
				`ops.FuncPrepare(ctx, ops.Req{ID: id}, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})`,
				`func() (ops.Resp, error) { return ops.CallPrepare(ctx, ops.Req{ID: id}, workflow.ActivityOptions{StartToCloseTimeout: time.Minute}) }`,
				`ops.FuncPrepare(ctx, req, options)()`, `func() (ops.Resp, error) { return ops.CallPrepare(ctx, req, options) }()`,
				`ops.FuncPrepare(ctx, req, options)`, `func() (ops.Resp, error) { return ops.CallPrepare(ctx, req, options) }`,
				`ops.FuncPrepare(ctx, ops.Req{ID: "arg"}, options)`, `func() (ops.Resp, error) { return ops.CallPrepare(ctx, ops.Req{ID: "arg"}, options) }`,
				`ops.FuncPrepare(ctx, ops.Req{ID: "loop"}, options)`, `func() (ops.Resp, error) { return ops.CallPrepare(ctx, ops.Req{ID: "loop"}, options) }`,
				"ops.FuncPrepare(\n\t\t\tctx,\n\t\t\tops.Req{ID: \"closure\"},\n\t\t\toptions,\n\t\t)", `func() (ops.Resp, error) { return ops.CallPrepare(ctx, ops.Req{ID: "closure"}, options) }`,
				`FuncLocal(ctx, LocalIn{ID: "local"}, options)`, `func() (LocalOut, error) { return CallLocal(ctx, LocalIn{ID: "local"}, options) }`,
				`ops.FuncNotify(ctx, in.Msg, options)`, `func() (ops.Resp, error) { return ops.CallNotify(ctx, in.Msg, options) }`,
			).Replace(funcxFlow)
			if strings.Contains(closures, ".Func") || strings.Contains(closures, "FuncLocal") {
				t.Fatalf("闭包写法替换不完整\n%s", closures)
			}
			_, closureResult, err := funcxGenerate(t, funcxFixture(t, closures), lang)
			if err != nil {
				t.Fatalf("Generate closures: %v", err)
			}
			if len(result.Workflow.Activities) != 3 || !maps.Equal(result.Workflow.Activities, closureResult.Workflow.Activities) {
				t.Fatalf("activities = %+v\nclosure form = %+v", result.Workflow.Activities, closureResult.Workflow.Activities)
			}
		})
	}
}

func TestFuncBridgeRejections(t *testing.T) {
	t.Parallel()
	cases := []struct{ name, old, new, want string }{
		{"缺超时", `run(ops.FuncPrepare(ctx, ops.Req{ID: "arg"}, options))`, `run(ops.FuncPrepare(ctx, ops.Req{ID: "arg"}))`, "ops.FuncPrepare(ctx, ops.Req{ID: \"arg\"}) 没有设置 StartToCloseTimeout"},
		{"选项展开", `run(ops.FuncPrepare(ctx, ops.Req{ID: "arg"}, options))`, `run(ops.FuncPrepare(ctx, ops.Req{ID: "arg"}, []workflow.ActivityOptions{options}...))`, "不支持用 ... 展开选项"},
		{"跨包当值使用", `bound := ops.FuncPrepare(ctx, req, options)`, "value := ops.FuncPrepare\n\tbound := value(ctx, req, options)", "函数 ops.FuncPrepare 不能作为值使用"},
		{"同包当值使用", `bound := ops.FuncPrepare(ctx, req, options)`, "value := FuncLocal\n\t_ = value\n\tbound := ops.FuncPrepare(ctx, req, options)", "本包函数 FuncLocal 不能作为值使用"},
		{"写在桥实参里", `return run(ops.FuncNotify(ctx, in.Msg, options))`, `return ops.CallPrepare(ctx, ops.Req{ID: fmt(ops.FuncPrepare(ctx, req, options))}, options)`, "不能写在 ops.CallPrepare 的实参里"},
		{"实参里嵌桥调用", `run(ops.FuncPrepare(ctx, ops.Req{ID: "arg"}, options))`, `run(ops.FuncPrepare(ctx, first(ops.CallPrepare(ctx, req, options)), options))`, "只能用作"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			flow := strings.Replace(funcxFlow, tc.old, tc.new, 1) +
				"\nfunc fmt(f func() (ops.Resp, error)) string { return \"\" }\n\nfunc first(r ops.Resp, err error) ops.Req { return ops.Req{ID: r.ID} }\n"
			line := 1 + strings.Count(flow[:strings.Index(flow, tc.new)], "\n")
			_, _, err := funcxGenerate(t, funcxFixture(t, flow), "wflang/v1")
			if err == nil {
				t.Fatal("want generation error")
			}
			for _, want := range []string{fmt.Sprintf("flow.go:%d", line), tc.want} {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error %q does not contain %q", err, want)
				}
			}
		})
	}
}

// 包里手写的 FuncX：不生成这个桥、给出警告，对它的调用按普通 Go 函数处理。
func TestFuncBridgeSkippedWhenNameAlreadyDeclared(t *testing.T) {
	t.Parallel()
	dir, _ := setupBridgeFixture(t, map[string]string{
		"own/flow.go": `package own

import (
	"context"
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type In struct {
	ID string ` + "`json:\"id\"`" + `
}

// @Activity(type="own.pay")
func Pay(ctx context.Context, in In) (In, error) { return in, nil }

// FuncPay is the user's own helper.
func FuncPay(id string) func() string { return func() string { return id } }

// @Workflow(type="own")
func Own(ctx workflow.Context, in In) (In, error) {
	return CallPay(ctx, In{ID: FuncPay(in.ID)()}, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
}
`,
	})
	pkg := filepath.Join(dir, "own")
	plan, result, err := funcxGenerate(t, pkg, "wflang/v1")
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if len(plan.Warnings) != 2 && len(plan.Warnings) != 1 {
		t.Fatalf("warnings = %q", plan.Warnings)
	}
	if !strings.Contains(strings.Join(plan.Warnings, "\n"), "不生成桥 FuncPay") {
		t.Fatalf("warnings = %q, want one naming FuncPay", plan.Warnings)
	}
	bridge, err := os.ReadFile(filepath.Join(pkg, "zz_own_contract_gen.go"))
	if err != nil || strings.Contains(string(bridge), "func FuncPay") {
		t.Fatalf("bridge must not redeclare FuncPay: %v\n%s", err, bridge)
	}
	if got := scheduledActivities(t, result, map[string]any{"id": "a"}); !slices.Equal(got, []string{"own.pay  map[id:a]"}) {
		t.Fatalf("scheduled = %q", got)
	}
	if out, err := vetPackage(pkg); err != nil {
		t.Fatalf("go vet: %v\n%s", err, out)
	}
}

// 跨包桥经 import 别名书写：改写出的调用与类型都按别名解析。这里只核对生成结果：别名与包名不同的契约包类型在
// 解释器里尚未登记，CallX 同样如此。
func TestFuncBridgeImportAlias(t *testing.T) {
	t.Parallel()
	dir := funcxFixture(t, `package flow

import (
	"time"

	o "IMPORTBASE/ops"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type In struct {
	Req o.Req
}

// @Workflow(type="flow")
func Flow(ctx workflow.Context, in In) (o.Resp, error) {
	bound := o.FuncPrepare(ctx, in.Req, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
	return bound()
}
`)
	for _, lang := range []string{"wflang/v1", "wflang/v2"} {
		_, result, err := funcxGenerate(t, dir, lang)
		if err != nil {
			t.Fatalf("%s: %v", lang, err)
		}
		if ref, ok := result.Workflow.Activities["o.Prepare"]; !ok || ref.Type != "ops.prepare" || ref.TaskQueue != "ops" {
			t.Fatalf("%s: activities = %+v", lang, result.Workflow.Activities)
		}
	}
}

// FuncX 的实参里再写 FuncX：两处各自展开，内层先调度。
func TestFuncBridgeNested(t *testing.T) {
	t.Parallel()
	dir := funcxFixture(t, `package flow

import (
	"time"

	"IMPORTBASE/ops"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type In struct {
	ID string
}

func run(f func() (ops.Resp, error)) (ops.Resp, error) { return f() }

func next(f func() (ops.Resp, error)) ops.Req {
	out, _ := f()
	return ops.Req{ID: out.ID}
}

// @Workflow(type="flow")
func Flow(ctx workflow.Context, in In) (ops.Resp, error) {
	o := workflow.ActivityOptions{StartToCloseTimeout: time.Minute}
	return run(ops.FuncPrepare(ctx, next(ops.FuncPrepare(ctx, ops.Req{ID: "inner"}, o)), o))
}
`)
	for _, lang := range []string{"wflang/v1", "wflang/v2"} {
		_, result, err := funcxGenerate(t, dir, lang)
		if err != nil {
			t.Fatalf("%s: %v", lang, err)
		}
		got := scheduledActivities(t, result, map[string]any{})
		if !slices.Equal(got, []string{"ops.prepare ops map[id:inner]", "ops.prepare ops map[id:x]"}) {
			t.Fatalf("%s: scheduled = %q", lang, got)
		}
	}
}
