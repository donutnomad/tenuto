package sdkgen_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/internal/executor/interpreter"
	"github.com/donutnomad/tenuto/program"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
)

// ============================================
// Workflow 调用同一模块里其他包的函数
// ============================================
// 测试策略:
// - Happy Path: 同一段流程写成同包函数与共用函数，同样的 History 得到同样的命令序列
// - Happy Path: 闭包参数、Update/Signal/Timer、Activity 桥、子 Workflow 桥、未导出函数与常量、A 包调 B 包、递归、
//   同名包、同一契约包的不同别名、别名与参数同名
// - Error Cases: 每种拒绝写法报原文件 file:line，不出现内存文件名与改名后的函数名
// - Edge Case: 重复生成结果相同；WatchFiles 含共用源文件；带 go.mod 的子目录不算本模块

var sharedCommon = map[string]string{
	"contract/contract.go": `package contract

import "context"

type In struct {
	Note string ` + "`json:\"note\"`" + `
}

type Out struct {
	Note string ` + "`json:\"note\"`" + `
}

// @RemoteActivity(type="t.approve",queue="q")
type ApproveContract func(context.Context, In) (Out, error)

// @RemoteActivity(type="t.notify",queue="q")
type NotifyContract func(context.Context, In) (Out, error)
`,
	"child/workflow.go": `package child

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

// @Workflow(type="t.echo")
func Echo(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	return in, nil
}
`,
	"x/util/util.go": `package util

const mark = "x:"

func Label(s string) string { return mark + s }
`,
	"y/util/util.go": `package util

func Label(s string) string { return "y:" + s }
`,
}

// sharedBody 是流程本身：同一份文本放进 Workflow 包或共用包。
const sharedBody = `
type Status string

const approved Status = "approved"

const (
	first = iota
	second
)

const (
	limit  = 3
	below  = -1
	prefix = "p:"
	ratio  = 2.0
	wait   = 2 * time.Second
)

const Event = "go"

type Output struct {
	Result string ` + "`json:\"result\"`" + `
	Total  int    ` + "`json:\"total\"`" + `
}

func sum(n int) int {
	if n <= 0 {
		return 0
	}
	return n + sum(n-1)
}

func Run(ctx workflow.Context, approve func(string) (contract.Out, error)) (Output, error) {
	seen := 0
	if err := workflow.SetUpdateHandler(ctx, "poke", func(ctx workflow.Context) (Output, error) {
		seen++
		return Output{Result: string(approved), Total: seen + second - first}, nil
	}); err != nil {
		return Output{}, err
	}
	if err := workflow.WaitSignal(ctx, Event).Get(ctx, nil); err != nil {
		return Output{}, err
	}
	if err := workflow.Sleep(ctx, wait); err != nil {
		return Output{}, err
	}
	out, err := approve(xutil.Label(prefix))
	if err != nil {
		return Output{}, err
	}
	note, err := contract.CallNotify(ctx, contract.In{Note: yutil.Label(out.Note)}, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
	if err != nil {
		return Output{}, err
	}
	echoed, err := child.ExecuteEchoChild(ctx, map[string]any{"k": note.Note})
	if err != nil {
		return Output{}, err
	}
	k, _ := echoed["k"].(string)
	half := 1.0 / ratio
	if half > 0.25 {
		k += "!"
	}
	return Output{Result: k, Total: sum(limit) + below}, nil
}
`

const sharedBodyImports = `
import (
	"time"

	"IMPORTBASE/child"
	"IMPORTBASE/contract"
	xutil "IMPORTBASE/x/util"
	yutil "IMPORTBASE/y/util"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)
`

func sharedEntry(extraImport, qualifier string) string {
	return `package flows

import (
	"time"

	"IMPORTBASE/contract"
` + extraImport + `	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// @Workflow(type="t.flow")
func Flow(ctx workflow.Context, in map[string]any) (` + qualifier + `Output, error) {
	options := workflow.ActivityOptions{StartToCloseTimeout: time.Second}
	return ` + qualifier + `Run(ctx, func(note string) (contract.Out, error) {
		return contract.CallApprove(ctx, contract.In{Note: note}, options)
	})
}
`
}

func sharedFixture(t *testing.T, files map[string]string) string {
	t.Helper()
	all := map[string]string{}
	for name, content := range sharedCommon {
		all[name] = content
	}
	for name, content := range files {
		all[name] = content
	}
	dir, _ := setupBridgeFixture(t, all)
	return dir
}

func generateShared(t *testing.T, dir, lang string) (sdkgen.PackageResult, error) {
	t.Helper()
	// 子 Workflow 包自己的桥文件由它的生成写出。
	if _, err := scanWriteGenerate(t, filepath.Join(dir, "child")); err != nil {
		t.Fatalf("generate child: %v", err)
	}
	plan, err := sdkgen.Scan(filepath.Join(dir, "flows"))
	if err != nil {
		return sdkgen.PackageResult{}, err
	}
	for _, bridge := range plan.Bridges {
		if err := os.WriteFile(bridge.Path, bridge.Content, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	plan.Lang = lang
	return sdkgen.Generate(plan)
}

// driveShared 逐个任务执行到结束，返回命令序列。
func driveShared(t *testing.T, wf *program.WorkflowConfig) []string {
	t.Helper()
	var events []historypkg.Event
	add := func(event historypkg.Event) {
		event.ID = int64(len(events) + 1)
		events = append(events, event)
	}
	add(historypkg.NewWorkflowStartedEvent(map[string]any{}, "", "", "t.flow", "", 0))
	deliveries := []historypkg.Event{
		{WorkflowUpdateAccepted: &historypkg.WorkflowUpdateAcceptedEvent{Name: "poke", UpdateID: "u1", Args: &historypkg.Payloads{}}},
		historypkg.NewWorkflowSignaledEvent("go", map[string]any{}),
	}
	var trace []string
	for range 20 {
		commands, err := interpreter.NewWorkflowExecutor(wf, events).Execute()
		if err != nil {
			t.Fatal(err)
		}
		add(historypkg.Event{WorkflowTaskCompleted: &historypkg.WorkflowTaskCompletedEvent{}})
		waiting := true
		for _, c := range commands {
			input, _ := json.Marshal(c.Input)
			output, _ := json.Marshal(c.Output)
			line := fmt.Sprintf("%s %s %s %s %s %s %s", c.Type, c.ActivityType, c.WorkflowType, input, output, c.Delay, c.Error)
			switch c.Type {
			case historypkg.CmdCompleteWorkflow, historypkg.CmdFailWorkflow:
				return append(trace, line)
			case historypkg.CmdCompleteWorkflowUpdate:
				outcome, _ := json.Marshal(c.UpdateOutcome)
				line += string(outcome)
				add(historypkg.NewWorkflowUpdateCompletedOutcomeEvent("poke", c.UpdateID, *c.UpdateOutcome))
			case historypkg.CmdScheduleActivity:
				waiting = false
				add(historypkg.NewActivityScheduledEvent(historypkg.ActivityScheduledEvent{ActivityID: c.ActivityID, ActivityType: c.ActivityType}))
				add(historypkg.Event{ActivityCompleted: &historypkg.ActivityCompletedEvent{ActivityID: c.ActivityID, ScheduledEventID: int64(len(events)), ActivityType: c.ActivityType, Output: map[string]any{"note": c.ActivityType + "-done"}}})
			case historypkg.CmdScheduleTimer:
				waiting = false
				add(historypkg.NewTimerScheduledEvent(c.TimerID, nil, c.Delay.Milliseconds()))
				add(historypkg.NewTimerFiredEvent(c.TimerID, int64(len(events))))
			case historypkg.CmdStartChildWorkflow:
				waiting = false
				add(historypkg.NewChildWorkflowStartedEvent(c.WorkflowType, c.ChildID, "run", "", c.Input))
				add(historypkg.NewChildWorkflowCompletedEvent(c.ChildID, "run", int64(len(events)), c.Input))
			default:
				t.Fatalf("unexpected command %+v", c)
			}
			trace = append(trace, line)
		}
		if waiting {
			if len(deliveries) == 0 {
				t.Fatalf("workflow is stuck: %v", trace)
			}
			add(deliveries[0])
			deliveries = deliveries[1:]
		}
	}
	t.Fatalf("workflow did not finish: %v", trace)
	return nil
}

func TestSharedFunctionsBehaveLikeSamePackageFunctions(t *testing.T) {
	t.Parallel()
	for _, lang := range []string{program.WLangLanguageV1, program.WLangLanguageV2} {
		t.Run(lang, func(t *testing.T) {
			same := sharedFixture(t, map[string]string{
				"flows/workflow.go": sharedEntry("", ""),
				"flows/steps.go":    "package flows\n" + sharedBodyImports + sharedBody,
			})
			// 入口文件不导入 lib 以外的东西时，契约包与子 Workflow 包从共用文件的 import 里找到。
			shared := sharedFixture(t, map[string]string{
				"flows/workflow.go": sharedEntry("\t\"IMPORTBASE/lib\"\n", "lib."),
				"lib/steps.go":      "package lib\n" + sharedBodyImports + sharedBody,
			})
			before, err := generateShared(t, same, lang)
			if err != nil {
				t.Fatalf("same package: %v", err)
			}
			after, err := generateShared(t, shared, lang)
			if err != nil {
				t.Fatalf("shared: %v", err)
			}
			want, got := driveShared(t, before.Workflow), driveShared(t, after.Workflow)
			if !slices.Equal(want, got) {
				t.Fatalf("commands differ\nsame:\n%s\nshared:\n%s", strings.Join(want, "\n"), strings.Join(got, "\n"))
			}
			if !strings.Contains(got[len(got)-1], `"total":5`) {
				t.Fatalf("result = %s", got[len(got)-1])
			}
			again, err := generateShared(t, shared, lang)
			if err != nil {
				t.Fatal(err)
			}
			if string(mustMarshal(t, again.Workflow)) != string(mustMarshal(t, after.Workflow)) {
				t.Fatal("generating twice gives different workflows")
			}
			if _, err := vetPackage(filepath.Join(shared, "flows")); err != nil {
				t.Fatalf("vet: %v", err)
			}
		})
	}
}

// 同一契约包在各文件里别名不同、别名与参数同名、两个包同名、A 包调 B 包、同包其他文件的函数调用共用函数、入口文件
// 不导入契约包。
func TestSharedFunctionsAliasesAndNesting(t *testing.T) {
	t.Parallel()
	files := map[string]string{
		"flows/workflow.go": `package flows

import (
	"time"

	"IMPORTBASE/contract"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// @Workflow(type="t.flow")
func Flow(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	// 入口以 contract 导入契约包，共用函数有同名参数：所有文件改用 contract2。
	first, err := contract.CallNotify(ctx, contract.In{Note: "entry"}, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
	if err != nil {
		return nil, err
	}
	out, err := wrap(ctx)
	out["first"] = first.Note
	return out, err
}
`,
		"flows/wrap.go": `package flows

import (
	"IMPORTBASE/lib"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

func wrap(ctx workflow.Context) (map[string]any, error) {
	a, err := lib.One(ctx, "one")
	if err != nil {
		return nil, err
	}
	b, err := lib.Two(ctx)
	return map[string]any{"a": a, "b": b}, err
}
`,
		"lib/one.go": `package lib

import (
	"time"

	c "IMPORTBASE/contract"
	"IMPORTBASE/x/util"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

func One(ctx workflow.Context, contract string) (string, error) {
	out, err := c.CallNotify(ctx, c.In{Note: util.Label(contract)}, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
	return out.Note, err
}
`,
		"lib/two.go": `package lib

import (
	"time"

	"IMPORTBASE/contract"
	"IMPORTBASE/deeper"
	"IMPORTBASE/y/util"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

func Two(ctx workflow.Context) (string, error) {
	out, err := contract.CallNotify(ctx, contract.In{Note: util.Label(deeper.Join("a", "b"))}, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
	return out.Note, err
}
`,
		"deeper/deeper.go": `package deeper

import "strings"

type Sep string

const sep Sep = "+"

func Join(a, b string) string { return strings.Join([]string{a, b}, string(sep)) }
`,
	}
	dir := sharedFixture(t, files)
	result, err := generateShared(t, dir, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Workflow.Activities) != 1 {
		t.Fatalf("activities = %+v", result.Workflow.Activities)
	}
	trace := driveShared(t, result.Workflow)
	joined := strings.Join(trace, "\n")
	for _, want := range []string{`{"note":"entry"}`, `{"note":"x:one"}`, `{"note":"y:a+b"}`, `"first":"t.notify-done"`} {
		if !strings.Contains(joined, want) {
			t.Fatalf("trace lacks %s\n%s", want, joined)
		}
	}
	plan, err := sdkgen.Scan(filepath.Join(dir, "flows"))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"lib/one.go", "lib/two.go", "deeper/deeper.go", "x/util/util.go", "y/util/util.go"} {
		if !slices.ContainsFunc(plan.WatchFiles, func(file string) bool { return strings.HasSuffix(file, "/"+name) }) {
			t.Fatalf("WatchFiles %v lacks %s", plan.WatchFiles, name)
		}
	}
}

// 带自己 go.mod 的子目录属于另一个模块。
func TestSharedScanStopsAtNestedModule(t *testing.T) {
	t.Parallel()
	dir := sharedFixture(t, map[string]string{
		"flows/workflow.go": `package flows

import (
	"IMPORTBASE/nested"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// @Workflow(type="t.flow")
func Flow(ctx workflow.Context, in map[string]any) (int, error) {
	return nested.One(), nil
}
`,
		"nested/nested.go": "package nested\n\nfunc One() int { return 1 }\n",
		"nested/go.mod":    "module example.com/nested\n",
	})
	plan, err := sdkgen.Scan(filepath.Join(dir, "flows"))
	if err != nil {
		t.Fatal(err)
	}
	if slices.ContainsFunc(plan.WatchFiles, func(file string) bool { return strings.HasSuffix(file, "nested.go") }) {
		t.Fatalf("WatchFiles = %v", plan.WatchFiles)
	}
}

func TestSharedFunctionRejections(t *testing.T) {
	t.Parallel()
	const lib = `package lib

import (
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

var Limit = 3

var hidden = 4

func Double(n int) int { return n * 2 }

type Money struct{ N int }

func (m Money) Twice() int { return m.N * 2 }

func (m Money) once() int { return m.N }

type secret struct{ n int }

type Box struct{ n int }

func Id[T any](v T) T { return v }

func Sum(xs ...int) int { return len(xs) }

var _ = workflow.Now
var _ = time.Second

`
	cases := []struct {
		name string
		// entry 是入口函数体；body 是共用函数 Do 的函数体（非空时入口调用它）。
		entry, body string
		want        []string
	}{
		{"variable in entry", "return lib.Limit, nil", "", []string{"flows/workflow.go:11", "其他包的变量 lib.Limit", "常量"}},
		{"variable in shared", "", "return Limit, nil", []string{"lib.go:33", "其他包的变量 lib.Limit"}},
		{"unexported variable", "", "return hidden, nil", []string{"lib.go:33", "其他包的变量 lib.hidden"}},
		{"func value in entry", "f := lib.Double; return f(1), nil", "", []string{"flows/workflow.go:11", "lib.Double 不能作为值使用", "闭包"}},
		{"func value in shared", "", "f := Double; return f(1), nil", []string{"lib.go:33", "lib.Double 不能作为值使用"}},
		{"method in entry", "m := lib.Money{N: 1}; return m.Twice(), nil", "", []string{"flows/workflow.go:11", "方法 Twice", "普通函数"}},
		{"method in shared", "", "m := Money{N: 1}; return m.Twice(), nil", []string{"lib.go:33", "方法 Twice"}},
		{"unexported method", "", "m := Money{N: 1}; return m.once(), nil", []string{"lib.go:33", "方法 once"}},
		{"unexported type", "", "s := secret{}; _ = s; return 0, nil", []string{"lib.go:33", "未导出的类型 secret"}},
		{"unexported field", "", "b := Box{n: 1}; _ = b; return 0, nil", []string{"lib.go:33", "未导出的字段 n"}},
		{"workflow call", "out, err := child.Echo(ctx, in); _ = out; return 0, err", "", []string{"flows/workflow.go:11", "child.Echo", "ExecuteXxxChild"}},
		{"generic", "return lib.Id(1), nil", "", []string{"lib.go:", "generic function lib.Id"}},
		{"variadic", "return lib.Sum(1, 2), nil", "", []string{"lib.go:", "variadic function lib.Sum"}},
		{"time.Now", "", "_ = time.Now(); return 0, nil", []string{"lib.go:33", "time.Now", "workflow.Now"}},
		{"name in diagnostic", "", "var a [2]int; return a[0], nil", []string{"lib.go:33", "定长数组"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			entry, libSource := tc.entry, lib
			if tc.body != "" {
				entry = "return lib.Do(ctx)"
				libSource += "func Do(ctx workflow.Context) (int, error) {\n\t" + tc.body + "\n}\n"
			}
			dir := sharedFixture(t, map[string]string{
				"lib/lib.go": libSource,
				"flows/workflow.go": `package flows

import (
	"IMPORTBASE/child"
	"IMPORTBASE/lib"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// @Workflow(type="t.flow")
func Flow(ctx workflow.Context, in map[string]any) (int, error) {
	` + entry + `
}

var (
	_ = child.Echo
	_ = lib.Limit
)
`,
			})
			_, err := generateShared(t, dir, "")
			if err == nil {
				t.Fatal("want generation error")
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error %q does not contain %q", err, want)
				}
			}
			if strings.Contains(err.Error(), "tenuto_shared_") || strings.Contains(err.Error(), "tenutoShared_") {
				t.Fatalf("error leaks generated names: %q", err)
			}
		})
	}
}

// 不带跨包调用：契约包只有同包另一个文件导入时，它的桥调用照样重写。
func TestContractImportedOnlyByHelperFile(t *testing.T) {
	t.Parallel()
	dir := sharedFixture(t, map[string]string{
		"flows/workflow.go": `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

// @Workflow(type="t.flow")
func Flow(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	return step(ctx)
}
`,
		"flows/step.go": `package flows

import (
	"time"

	"IMPORTBASE/contract"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

func step(ctx workflow.Context) (map[string]any, error) {
	out, err := contract.CallNotify(ctx, contract.In{Note: "n"}, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
	return map[string]any{"note": out.Note}, err
}
`,
	})
	result, err := generateShared(t, dir, "")
	if err != nil {
		t.Fatal(err)
	}
	if trace := driveShared(t, result.Workflow); !strings.Contains(strings.Join(trace, "\n"), "t.notify") {
		t.Fatalf("trace = %v", trace)
	}
}

// 共用包里直接写自己的子 Workflow 桥、调用自己的 @Activity 实现，以及共用源文件里本来就有的类型错误。
func TestSharedPackageOwnBridgesAndSourceErrors(t *testing.T) {
	t.Parallel()
	files := func(lib string) map[string]string {
		return map[string]string{
			"flows/workflow.go": `package flows

import (
	"IMPORTBASE/lib"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// @Workflow(type="t.flow")
func Flow(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	return lib.Do(ctx)
}
`,
			"lib/lib.go": lib,
			"lib/sub.go": `package lib

import (
	"context"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type In struct {
	V string ` + "`json:\"v\"`" + `
}

// @Workflow(type="t.sub")
func Sub(ctx workflow.Context, in In) (In, error) { return in, nil }

// @Activity(type="t.local",queue="q")
func Local(ctx context.Context, in In) (In, error) { return in, nil }
`,
		}
	}
	const header = `package lib

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

func Do(ctx workflow.Context) (map[string]any, error) {
`
	dir := sharedFixture(t, files(header+`	out, err := ExecuteSubChild(ctx, In{V: "c"})
	return map[string]any{"v": out.V}, err
}
`))
	if _, err := scanWriteGenerate(t, filepath.Join(dir, "lib")); err != nil {
		t.Fatalf("generate lib: %v", err)
	}
	result, err := generateShared(t, dir, "")
	if err != nil {
		t.Fatal(err)
	}
	if trace := driveShared(t, result.Workflow); !strings.Contains(strings.Join(trace, "\n"), "t.sub") {
		t.Fatalf("trace = %v", trace)
	}
	for body, want := range map[string]string{
		"	out, err := Local(nil, In{})\n	return map[string]any{\"v\": out.V}, err\n}\n": "直接调用了 @Activity 实现",
		"	var unused int\n	return nil, nil\n}\n":                                        "lib/lib.go:6:6: declared and not used",
	} {
		dir := sharedFixture(t, files(header+body))
		if _, err := scanWriteGenerate(t, filepath.Join(dir, "lib")); err != nil && !strings.Contains(body, "unused") && !strings.Contains(err.Error(), "Local") {
			t.Fatalf("generate lib: %v", err)
		}
		_, err := generateShared(t, dir, "")
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("err = %v, want %s", err, want)
		}
	}
}

// 契约类型按值使用（var、结构体字面量、Activity 输入输出）时，程序里的类型名与类型表一致：别名导入、同名包的同名
// 类型、别名让给同名参数。
func TestAliasedContractTypesExecute(t *testing.T) {
	t.Parallel()
	const api = `package api

import "context"

type In struct {
	Note string ` + "`json:\"note\"`" + `
}

type Out struct {
	Note string ` + "`json:\"note\"`" + `
}

// @RemoteActivity(type="t.NAME",queue="q")
type CallContract func(context.Context, In) (Out, error)
`
	step := func(name, alias, params string) string {
		return `
func ` + name + `(ctx workflow.Context` + params + `) (string, error) {
	in := ` + alias + `.In{Note: "` + name + `"}
	var out ` + alias + `.Out
	out, err := ` + alias + `.CallNotify(ctx, in, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
	return out.Note, err
}
`
	}
	file := func(pkg, imports, body string) string {
		return "package " + pkg + "\n\nimport (\n\t\"time\"\n\n" + imports + "\tworkflow \"github.com/donutnomad/tenuto/sdk/workflow\"\n)\n" + body
	}
	entry := func(imports, body string) string {
		return file("flows", imports, `
var _ = time.Second

// @Workflow(type="t.flow")
func Flow(ctx workflow.Context, in map[string]any) (map[string]any, error) {
`+body+`}
`)
	}
	const contractAlias = "\tc \"IMPORTBASE/contract\"\n"
	cases := []struct {
		name  string
		files map[string]string
		want  []string
	}{
		{"alias without shared function", map[string]string{
			"flows/workflow.go": entry(contractAlias, `	a, err := own(ctx)
	return map[string]any{"a": a}, err
`) + step("own", "c", ""),
		}, []string{`"a":"t.notify-done"`}},
		{"alias with shared function", map[string]string{
			"flows/workflow.go": entry(contractAlias+"\t\"IMPORTBASE/lib\"\n", `	a, err := own(ctx)
	if err != nil {
		return nil, err
	}
	b, err := lib.Shared(ctx)
	return map[string]any{"a": a, "b": b}, err
`) + step("own", "c", ""),
			"lib/lib.go": file("lib", "\t\"IMPORTBASE/contract\"\n", step("Shared", "contract", "")),
		}, []string{`"a":"t.notify-done"`, `"b":"t.notify-done"`, `{"note":"Shared"}`}},
		{"same package and type names", map[string]string{
			"a/api/api.go": strings.NewReplacer("NAME", "a", "CallContract", "AContract").Replace(api),
			"b/api/api.go": strings.NewReplacer("NAME", "b", "CallContract", "BContract").Replace(api),
			"flows/workflow.go": entry("\t\"IMPORTBASE/lib\"\n", `	a, err := lib.A(ctx)
	if err != nil {
		return nil, err
	}
	b, err := lib.B(ctx)
	return map[string]any{"a": a, "b": b}, err
`),
			"lib/a.go": file("lib", "\t\"IMPORTBASE/a/api\"\n", strings.Replace(step("A", "api", ""), "CallNotify", "CallA", 1)),
			"lib/b.go": file("lib", "\t\"IMPORTBASE/b/api\"\n", strings.Replace(step("B", "api", ""), "CallNotify", "CallB", 1)),
		}, []string{`ScheduleActivity t.a  {"note":"A"}`, `ScheduleActivity t.b  {"note":"B"}`, `"a":"t.a-done"`, `"b":"t.b-done"`}},
		{"alias equals parameter name", map[string]string{
			"flows/workflow.go": entry("\t\"IMPORTBASE/contract\"\n\t\"IMPORTBASE/lib\"\n", `	a, err := own(ctx)
	if err != nil {
		return nil, err
	}
	b, err := lib.Shared(ctx, "p")
	return map[string]any{"a": a, "b": b}, err
`) + step("own", "contract", ""),
			"lib/lib.go": file("lib", contractAlias, step("Shared", "c", ", contract string")),
		}, []string{`"a":"t.notify-done"`, `"b":"t.notify-done"`}},
	}
	for _, tc := range cases {
		for _, lang := range []string{program.WLangLanguageV1, program.WLangLanguageV2} {
			t.Run(tc.name+"/"+lang, func(t *testing.T) {
				result, err := generateShared(t, sharedFixture(t, tc.files), lang)
				if err != nil {
					t.Fatal(err)
				}
				trace := strings.Join(driveShared(t, result.Workflow), "\n")
				for _, want := range tc.want {
					if !strings.Contains(trace, want) {
						t.Fatalf("trace lacks %s\n%s", want, trace)
					}
				}
			})
		}
	}
}

// 别名只改变类型名，Activity 引用的 wire 指纹不变。
func TestContractAliasKeepsWireFingerprints(t *testing.T) {
	t.Parallel()
	refs := func(alias string) map[string]program.ActivityRef {
		dir := sharedFixture(t, map[string]string{"flows/workflow.go": `package flows

import (
	"time"

	` + alias + ` "IMPORTBASE/contract"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// @Workflow(type="t.flow")
func Flow(ctx workflow.Context, in map[string]any) (` + alias + `.Out, error) {
	return ` + alias + `.CallNotify(ctx, ` + alias + `.In{}, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
}
`})
		result, err := generateShared(t, dir, "")
		if err != nil {
			t.Fatal(err)
		}
		return result.Workflow.Activities
	}
	plain, aliased := refs("contract"), refs("c")
	want := plain["contract.NotifyContractActivity"]
	got := aliased["c.NotifyContractActivity"]
	if want.Input == "" || got.Input != want.Input || got.Output != want.Output {
		t.Fatalf("plain = %+v, aliased = %+v", plain, aliased)
	}
}

// executeShared 用 v1 与 v2 各生成并执行一次 files，trace 要含 want；返回最后一次的生成结果。
func executeShared(t *testing.T, files map[string]string, want ...string) {
	t.Helper()
	executeSharedResult(t, files, func(*testing.T, string, sdkgen.PackageResult) {}, want...)
}

func executeSharedResult(t *testing.T, files map[string]string, check func(*testing.T, string, sdkgen.PackageResult), want ...string) {
	t.Helper()
	for _, lang := range []string{program.WLangLanguageV1, program.WLangLanguageV2} {
		t.Run(lang, func(t *testing.T) {
			dir := sharedFixture(t, files)
			result, err := generateShared(t, dir, lang)
			if err != nil {
				t.Fatal(err)
			}
			trace := strings.Join(driveShared(t, result.Workflow), "\n")
			for _, expected := range want {
				if !strings.Contains(trace, expected) {
					t.Fatalf("trace lacks %s\n%s", expected, trace)
				}
			}
			check(t, dir, result)
		})
	}
}

// flowFile 拼出一个导入 time 与 sdk/workflow 的源文件，imports 是其余的 import 行。
func flowFile(pkg, imports, body string) string {
	return "package " + pkg + "\n\nimport (\n\t\"time\"\n\n" + imports + "\tworkflow \"github.com/donutnomad/tenuto/sdk/workflow\"\n)\n\nvar _ = time.Second\n" + body
}

func flowEntry(imports, body string) string {
	return flowFile("flows", imports, "\n// @Workflow(type=\"t.flow\")\nfunc Flow(ctx workflow.Context, in map[string]any) (map[string]any, error) {\n"+body+"}\n")
}

// 其他包变量上的方法值作 Activity marker：写在 Workflow 包、另一个共用包或变量所在的包里，都是同一个符号。
func TestMethodValueMarkerOnForeignVariable(t *testing.T) {
	t.Parallel()
	const svc = `package svc

import "context"

type In struct {
	Note string ` + "`json:\"note\"`" + `
}

type Out struct {
	Note string ` + "`json:\"note\"`" + `
}

type Service struct{}

func (*Service) Do(context.Context, In) (Out, error) { return Out{}, nil }

var Svc = &Service{}
`
	call := func(name, prefix string) string {
		return `
func ` + name + `(ctx workflow.Context) (string, error) {
	var out ` + prefix + `Out
	err := workflow.ExecuteActivity(ctx, ` + prefix + `Svc.Do, ` + prefix + `In{Note: "` + name + `"}, workflow.ActivityOptions{StartToCloseTimeout: time.Second}).Get(ctx, &out)
	return out.Note, err
}
`
	}
	const svcImport = "\t\"IMPORTBASE/svc\"\n"
	for _, tc := range []struct {
		name, entry, fn string
		files           map[string]string
	}{
		{"workflow package", "", "Call", map[string]string{"flows/step.go": flowFile("flows", svcImport, call("Call", "svc."))}},
		{"shared package", "\t\"IMPORTBASE/lib\"\n", "lib.Call", map[string]string{"lib/lib.go": flowFile("lib", svcImport, call("Call", "svc."))}},
		{"variable's package", svcImport, "svc.Call", map[string]string{"svc/call.go": flowFile("svc", "", call("Call", ""))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := map[string]string{
				"svc/svc.go":        svc,
				"flows/workflow.go": flowEntry(tc.entry, "\ta, err := "+tc.fn+"(ctx)\n\treturn map[string]any{\"a\": a}, err\n"),
			}
			for name, content := range tc.files {
				files[name] = content
			}
			executeSharedResult(t, files, func(t *testing.T, _ string, result sdkgen.PackageResult) {
				if ref := result.Workflow.Activities["svc.Svc.Do"]; ref.Type != "svc.Svc.Do" || len(result.Workflow.Activities) != 1 {
					t.Fatalf("activities = %+v", result.Workflow.Activities)
				}
			}, `ScheduleActivity svc.Svc.Do  {"note":"Call"}`, `"a":"svc.Svc.Do-done"`)
		})
	}
}

// 没有跨包调用时，同包其他文件的别名与入口文件或包名不一致，仍能执行。
func TestSamePackageFileAliases(t *testing.T) {
	t.Parallel()
	step := func(name, alias, call string) string {
		return `
func ` + name + `(ctx workflow.Context) (string, error) {
	var out ` + alias + `.Out
	out, err := ` + alias + `.` + call + `(ctx, ` + alias + `.In{Note: "` + name + `"}, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
	return out.Note, err
}
`
	}
	both := "\ta, err := one(ctx)\n\tif err != nil {\n\t\treturn nil, err\n\t}\n\tb, err := two(ctx)\n\treturn map[string]any{\"a\": a, \"b\": b}, err\n"
	single := "\ta, err := one(ctx)\n\treturn map[string]any{\"a\": a}, err\n"
	const aliased = "\tc \"IMPORTBASE/contract\"\n"
	const plain = "\t\"IMPORTBASE/contract\"\n"
	t.Run("only helper file, aliased", func(t *testing.T) {
		executeShared(t, map[string]string{
			"flows/workflow.go": flowEntry("", single),
			"flows/one.go":      flowFile("flows", aliased, step("one", "c", "CallNotify")),
		}, `"a":"t.notify-done"`)
	})
	t.Run("entry aliased, helper not", func(t *testing.T) {
		executeShared(t, map[string]string{
			"flows/workflow.go": flowEntry(aliased, "\tvar _ c.Out\n"+single),
			"flows/one.go":      flowFile("flows", plain, step("one", "contract", "CallNotify")),
		}, `"a":"t.notify-done"`)
	})
	t.Run("sdk alias in entry", func(t *testing.T) {
		executeShared(t, map[string]string{
			"flows/workflow.go": strings.NewReplacer("\tworkflow \"", "\twf \"", "workflow.Context", "wf.Context").Replace(flowEntry("", single)),
			"flows/one.go":      flowFile("flows", aliased, step("one", "c", "CallNotify")),
		}, `"a":"t.notify-done"`)
	})
	t.Run("same names in helper files", func(t *testing.T) {
		api := func(kind, name string) string {
			return "package api\n\nimport \"context\"\n\ntype In struct {\n\tNote string `json:\"note\"`\n}\n\ntype Out struct {\n\tNote string `json:\"note\"`\n}\n\n// @RemoteActivity(type=\"t." + kind + "\",queue=\"q\")\ntype " + name + " func(context.Context, In) (Out, error)\n"
		}
		executeShared(t, map[string]string{
			"a/api/api.go":      api("a", "AContract"),
			"b/api/api.go":      api("b", "BContract"),
			"flows/workflow.go": flowEntry("", both),
			"flows/one.go":      flowFile("flows", "\t\"IMPORTBASE/a/api\"\n", step("one", "api", "CallA")),
			"flows/two.go":      flowFile("flows", "\t\"IMPORTBASE/b/api\"\n", step("two", "api", "CallB")),
		}, `"a":"t.a-done"`, `"b":"t.b-done"`)
	})
}

// 两个契约包与本包各有一个同名的 @Activity 函数。
func TestSameMarkerNameInSeveralPackages(t *testing.T) {
	t.Parallel()
	activity := func(pkg, kind string) string {
		return "package " + pkg + "\n\nimport \"context\"\n\ntype " + strings.ToUpper(kind) + "In struct {\n\tNote string `json:\"note\"`\n}\n\n// @Activity(type=\"" + kind + ".reject\",queue=\"q\")\nfunc Reject(_ context.Context, in " + strings.ToUpper(kind) + "In) (" + strings.ToUpper(kind) + "In, error) { return in, nil }\n"
	}
	call := `
func all(ctx workflow.Context) (map[string]any, error) {
	options := workflow.ActivityOptions{StartToCloseTimeout: time.Second}
	a, err := own.CallReject(ctx, own.AIn{}, options)
	if err != nil {
		return nil, err
	}
	b, err := approvalflow.CallReject(ctx, approvalflow.BIn{}, options)
	if err != nil {
		return nil, err
	}
	c, err := CallReject(ctx, CIn{}, options)
	return map[string]any{"a": a.Note, "b": b.Note, "c": c.Note}, err
}
`
	imports := "\t\"IMPORTBASE/own\"\n\t\"IMPORTBASE/approvalflow\"\n"
	executeSharedResult(t, map[string]string{
		"own/own.go":           activity("own", "a"),
		"approvalflow/flow.go": activity("approvalflow", "b"),
		"flows/local.go":       activity("flows", "c"),
		"flows/workflow.go":    flowEntry("", "\treturn all(ctx)\n"),
		"flows/all.go":         flowFile("flows", imports, call),
	}, func(t *testing.T, _ string, result sdkgen.PackageResult) {
		refs := result.Workflow.Activities
		if refs["own.Reject"].Type != "a.reject" || refs["approvalflow.Reject"].Type != "b.reject" || refs["flows.Reject"].Type != "c.reject" {
			t.Fatalf("activities = %+v", refs)
		}
	}, `"a":"a.reject-done"`, `"b":"b.reject-done"`, `"c":"c.reject-done"`)
}

// Activity 的输入输出可以用第三个包的类型。
func TestActivityTypesFromThirdPackage(t *testing.T) {
	t.Parallel()
	executeSharedResult(t, map[string]string{
		"flow/flow.go": `package flow

type Item struct {
	Note string ` + "`json:\"note\"`" + `
}

type Prepared struct {
	Note  string ` + "`json:\"note\"`" + `
	Items []Item ` + "`json:\"items\"`" + `
}
`,
		"acts/acts.go": `package acts

import (
	"context"
	"time"

	f "IMPORTBASE/flow"
)

type Input struct {
	Wait time.Duration ` + "`json:\"wait\"`" + `
}

// @Activity(type="t.prepare",queue="q")
func Prepare(context.Context, Input) (f.Prepared, error) { return f.Prepared{}, nil }

// @RemoteActivity(type="t.save",queue="q")
type SaveContract func(context.Context, f.Item) (f.Prepared, error)
`,
		"flows/workflow.go": flowEntry("\t\"IMPORTBASE/acts\"\n\t\"IMPORTBASE/flow\"\n", `	options := workflow.ActivityOptions{StartToCloseTimeout: time.Second}
	var prepared flow.Prepared
	prepared, err := acts.CallPrepare(ctx, acts.Input{Wait: time.Second}, options)
	if err != nil {
		return nil, err
	}
	saved, err := acts.CallSave(ctx, flow.Item{Note: prepared.Note}, options)
	return map[string]any{"a": saved.Note}, err
`),
	}, func(t *testing.T, dir string, result sdkgen.PackageResult) {
		for symbol, ref := range result.Workflow.Activities {
			if ref.Input == "" || ref.Output == "" {
				t.Fatalf("%s has no wire fingerprint: %+v", symbol, ref)
			}
		}
		if out, err := vetPackage(filepath.Join(dir, "acts")); err != nil {
			t.Fatalf("contract package does not compile: %v\n%s", err, out)
		}
	}, `ScheduleActivity t.save  {"note":"t.prepare-done"}`, `"a":"t.save-done"`)
}

// 一个包两条 Workflow 各自调用不同的共用函数、导入两个同名的包：加入第二条不改变第一条的程序。
func TestSharedSiblingWorkflowDoesNotChangeProgram(t *testing.T) {
	t.Parallel()
	lib := func(path, name string) string {
		return flowFile("lib", "\t\"IMPORTBASE/"+path+"/util\"\n", "\nfunc "+name+"(ctx workflow.Context) (map[string]any, error) {\n\treturn map[string]any{\"v\": util.Label(\""+name+"\")}, nil\n}\n")
	}
	entry := func(name, kind, call string) string {
		return flowFile("flows", "\t\"IMPORTBASE/lib\"\n", "\n// @Workflow(type=\""+kind+"\")\nfunc "+name+"(ctx workflow.Context, in map[string]any) (map[string]any, error) {\n\treturn lib."+call+"(ctx)\n}\n")
	}
	files := map[string]string{
		"lib/x.go":          lib("x", "X"),
		"lib/y.go":          lib("y", "Y"),
		"flows/workflow.go": entry("Flow", "t.flow", "Y"),
	}
	dir := sharedFixture(t, files)
	alone, err := generateShared(t, dir, "")
	if err != nil {
		t.Fatal(err)
	}
	files["flows/second.go"] = entry("Second", "t.second", "X")
	both, err := generateShared(t, sharedFixture(t, files), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(both.Workflows) != 2 {
		t.Fatalf("workflows = %+v", both.Workflows)
	}
	// 两次生成在不同的临时目录，import path 不同。
	normalize := func(wf *program.WorkflowConfig) string {
		return regexp.MustCompile(`tmp[-_]childbridge[-_]\d+`).ReplaceAllString(string(mustMarshal(t, wf.Program.Program)), "tmp")
	}
	for _, generated := range both.Workflows {
		if generated.Workflow.Type == "t.flow" {
			if normalize(generated.Workflow) != normalize(alone.Workflow) {
				t.Fatalf("program changed\n%s\n%s", normalize(alone.Workflow), normalize(generated.Workflow))
			}
			return
		}
	}
	t.Fatal("t.flow missing")
}

// wlang 把名为 Context 的类型当作 context：Activity 的输入输出用它时生成失败并说明原因。
func TestActivityTypeNamedContextError(t *testing.T) {
	t.Parallel()
	dir := sharedFixture(t, map[string]string{
		"flow/flow.go": "package flow\n\ntype Context struct {\n\tNote string\n}\n",
		"acts/acts.go": "package acts\n\nimport (\n\t\"context\"\n\n\t\"IMPORTBASE/flow\"\n)\n\ntype Input struct{ Note string }\n\n// @Activity(type=\"t.prepare\",queue=\"q\")\nfunc Prepare(context.Context, Input) (flow.Context, error) { return flow.Context{}, nil }\n",
		"flows/workflow.go": flowEntry("\t\"IMPORTBASE/acts\"\n\t\"IMPORTBASE/flow\"\n", `	var out flow.Context
	out, err := acts.CallPrepare(ctx, acts.Input{}, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
	return map[string]any{"a": out.Note}, err
`),
	})
	if _, err := generateShared(t, dir, ""); err == nil || !strings.Contains(err.Error(), "名为 Context 的类型 flow.Context") {
		t.Fatalf("err = %v", err)
	}
}

// Workflow 包与它用到的包同名（都叫 flows），两边有同名的 Activity 与类型：各自调度自己的 Activity，类型按值使用。
func TestPackageNamedLikeWorkflowPackage(t *testing.T) {
	t.Parallel()
	contract := func(kind string) string {
		return "package flows\n\nimport \"context\"\n\ntype In struct {\n\tNote string `json:\"note\"`\n}\n\ntype Out struct {\n\tNote string `json:\"note\"`\n}\n\n// @RemoteActivity(type=\"" + kind + ".reject\",queue=\"q\")\ntype RejectContract func(context.Context, In) (Out, error)\n"
	}
	call := func(name, prefix string) string {
		return `
func ` + name + `(ctx workflow.Context) (string, error) {
	in := ` + prefix + `In{Note: "` + name + `"}
	var out ` + prefix + `Out
	out, err := ` + prefix + `CallReject(ctx, in, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
	return out.Note, err
}
`
	}
	body := func(theirs string) string {
		return `	a, err := mine(ctx)
	if err != nil {
		return nil, err
	}
	b, err := ` + theirs + `(ctx)
	return map[string]any{"a": a, "b": b}, err
`
	}
	for _, tc := range []struct {
		name  string
		files map[string]string
	}{
		{"direct import", map[string]string{
			"flows/workflow.go": flowEntry("\t\"IMPORTBASE/domain/flows\"\n", body("theirs")) + call("mine", "") + call("theirs", "flows."),
		}},
		{"aliased import", map[string]string{
			"flows/workflow.go": flowEntry("\tdomain \"IMPORTBASE/domain/flows\"\n", body("theirs")) + call("mine", "") + call("theirs", "domain."),
		}},
		{"import in a helper file", map[string]string{
			"flows/workflow.go": flowEntry("", body("theirs")) + call("mine", ""),
			"flows/helper.go":   flowFile("flows", "\t\"IMPORTBASE/domain/flows\"\n", call("theirs", "flows.")),
		}},
		{"shared function", map[string]string{
			"flows/workflow.go": flowEntry("\t\"IMPORTBASE/lib\"\n", body("lib.Theirs")) + call("mine", ""),
			"lib/lib.go":        flowFile("lib", "\t\"IMPORTBASE/domain/flows\"\n", call("Theirs", "flows.")),
		}},
		{"shared function of that package", map[string]string{
			"flows/workflow.go":    flowEntry("\t\"IMPORTBASE/domain/flows\"\n", body("flows.Theirs")) + call("mine", ""),
			"domain/flows/call.go": flowFile("flows", "", call("Theirs", "")),
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := map[string]string{"flows/contract.go": contract("mine"), "domain/flows/contract.go": contract("domain")}
			for name, content := range tc.files {
				files[name] = content
			}
			executeSharedResult(t, files, func(t *testing.T, _ string, result sdkgen.PackageResult) {
				if len(result.Workflow.Activities) != 2 {
					t.Fatalf("activities = %+v", result.Workflow.Activities)
				}
			}, `"a":"mine.reject-done"`, `ScheduleActivity domain.reject  {"note"`, `"b":"domain.reject-done"`)
		})
	}

	t.Run("type known only by inference", func(t *testing.T) {
		executeSharedResult(t, map[string]string{
			"flows/workflow.go":        flowEntry("\t\"IMPORTBASE/domain/flows\"\n", "\tmine := Out{Total: 7}\n\ta, err := flows.CallReject(ctx, flows.In{}, workflow.ActivityOptions{StartToCloseTimeout: time.Second})\n\treturn map[string]any{\"a\": a.Note, \"n\": mine.Total}, err\n") + "\ntype Out struct {\n\tTotal int32 `json:\"total\"`\n}\n",
			"domain/flows/contract.go": contract("domain"),
		}, func(*testing.T, string, sdkgen.PackageResult) {}, `"a":"domain.reject-done"`, `"n":7`)
	})

	t.Run("no conflict keeps the names", func(t *testing.T) {
		executeSharedResult(t, map[string]string{
			"flows/workflow.go":        flowEntry("\t\"IMPORTBASE/domain/flows\"\n", "\ta, err := theirs(ctx)\n\treturn map[string]any{\"a\": a}, err\n") + call("theirs", "flows."),
			"domain/flows/contract.go": contract("domain"),
		}, func(t *testing.T, _ string, result sdkgen.PackageResult) {
			if _, ok := result.Workflow.Activities["flows.RejectContractActivity"]; !ok {
				t.Fatalf("activities = %+v", result.Workflow.Activities)
			}
		}, `"a":"domain.reject-done"`)
	})
}

// `pkg.` 与函数名分在两行的调用能执行，后面的报错行号不变。
func TestSharedCallAcrossLines(t *testing.T) {
	t.Parallel()
	entry := func(tail string) string {
		return flowEntry("\t\"IMPORTBASE/lib\"\n", `	a := lib.
		Join("x",
			lib.
				Same("y"))
`+tail+`	return map[string]any{"a": a}, nil
`)
	}
	const lib = `package lib

import "IMPORTBASE/x/util"

func Join(a, b string) string {
	return util.
		Mark(a + b)
}

func Same(a string) string { return a }
`
	util := map[string]string{"x/util/util.go": "package util\n\nfunc Mark(s string) string { return \"m\" + s }\n", "lib/lib.go": lib}
	files := map[string]string{"flows/workflow.go": entry("")}
	for name, content := range util {
		files[name] = content
	}
	executeSharedResult(t, files, func(*testing.T, string, sdkgen.PackageResult) {}, `"a":"mxy"`)

	files["flows/workflow.go"] = entry("\t_ = time.Now()\n")
	line := strings.Count(files["flows/workflow.go"][:strings.Index(files["flows/workflow.go"], "time.Now()")], "\n") + 1
	if _, err := generateShared(t, sharedFixture(t, files), ""); err == nil || !strings.Contains(err.Error(), fmt.Sprintf("workflow.go:%d", line)) {
		t.Fatalf("err = %v, want line %d", err, line)
	}
}
