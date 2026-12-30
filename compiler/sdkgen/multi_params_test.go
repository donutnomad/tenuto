package sdkgen_test

import (
	"bytes"
	"context"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/artifact"
	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/compiler/sdkgen/testdata/multiparams/flows"
	"github.com/donutnomad/tenuto/compiler/sdkgen/testdata/multiparams/svc"
	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/worker"
	"github.com/donutnomad/tenuto/server/app/assembly"
	"github.com/donutnomad/tenuto/server/biz/domain/dispatch"
	"github.com/donutnomad/tenuto/server/http/runtimehttp"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// ============================================
// @Activity 的任意个参数与只返回 error
// ============================================
// 测试策略:
// - Happy Path: testdata/multiparams 里提交的生成文件与当前生成器逐字节一致；v1、v2 执行各种调用写法，Activity 输入是
//   以参数名为字段的 JSON；内存 Server 与真实 Worker 执行函数、方法与 remote 契约，Worker 重启后重放完成
// - Edge Case: 单个参数按实际类型决定输入形态；nil、无类型常量与具名字符串类型；参数名与包名、err 相同；
//   原先返回空结构体的声明与只返回 error 的登记相互匹配
// - Error Cases: 每种不支持的参数与丢弃 error 的写法都报 file:line

func multiParamsDir(t *testing.T, name string) string {
	t.Helper()
	dir, err := filepath.Abs(filepath.Join("testdata", "multiparams", name))
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

// generateMultiParams 生成提交在仓库里的 flows 包，不写任何文件。
func generateMultiParams(t *testing.T, lang string) sdkgen.PackageResult {
	t.Helper()
	plan, err := sdkgen.Scan(multiParamsDir(t, "flows"))
	if err != nil {
		t.Fatal(err)
	}
	plan.Lang = lang
	result, err := sdkgen.Generate(plan)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func TestMultiParamGeneratedFilesAreCurrent(t *testing.T) {
	t.Parallel()
	first, second := generateMultiParams(t, ""), generateMultiParams(t, "")
	if !bytes.Equal(mustMarshal(t, first.Workflow), mustMarshal(t, second.Workflow)) {
		t.Fatal("generating twice gives different workflows")
	}
	committed, err := artifact.LoadFile(filepath.Join(first.Dir, "wl.gz"))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := mustMarshal(t, first.Workflow.Program), mustMarshal(t, committed[0].Workflow.Program); !bytes.Equal(got, want) {
		t.Errorf("wl.gz is stale:\n%s\n%s", got, want)
	}
	files := []sdkgen.GeneratedFile{first.Embedded}
	for _, bridge := range first.Bridges {
		if bridge.Path != first.Embedded.Path {
			files = append(files, bridge)
		}
	}
	var service string
	for _, file := range files {
		onDisk, err := os.ReadFile(file.Path)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(onDisk, file.Content) {
			t.Errorf("%s is stale:\n%s", file.Path, file.Content)
		}
		if strings.Contains(file.Path, "svc") {
			service = string(file.Content)
		}
	}
	for _, want := range []string{
		`// ======================== CompleteUpdate: (*UseCase).CompleteUpdate ========================

type CompleteUpdateArgs struct {
	Cmd      UpdateCmd ` + "`json:\"cmd\"`" + `
	Approved bool      ` + "`json:\"approved\"`" + `
}

var _ func(*UseCase, context.Context, UpdateCmd, bool) error = (*UseCase).CompleteUpdate

func CallCompleteUpdate(ctx workflow.Context, cmd UpdateCmd, approved bool, opts ...workflow.ActivityOptions) error {
	return workflow.ExecuteActivity(ctx, "multi.complete-update", CompleteUpdateArgs{Cmd: cmd, Approved: approved}, opts...).Get(ctx, nil)
}

func FuncCompleteUpdate(ctx workflow.Context, cmd UpdateCmd, approved bool, opts ...workflow.ActivityOptions) func() error {
	return func() error { return CallCompleteUpdate(ctx, cmd, approved, opts...) }
}
`,
		`func(ctx context.Context, in CompleteUpdateArgs) (struct{}, error) {
		return struct{}{}, receiver.CompleteUpdate(ctx, in.Cmd, in.Approved)
	}`,
		// 参数名与导入的包、局部变量相同时只改签名里的名字。
		`func CallClash(ctx workflow.Context, kinds2 kinds.ID, err2 string, out2 int64, opts2 []string, workflow2 bool, opts ...workflow.ActivityOptions) (Out, error) {`,
		"Kinds    kinds.ID `json:\"kinds\"`",
		`func CallSave(ctx workflow.Context, in UpdateCmd, opts ...workflow.ActivityOptions) error {`,
		"type PingArgs struct{}\n",
	} {
		if !strings.Contains(service, want) {
			t.Errorf("svc bridges lack\n%s\n---\n%s", want, service)
		}
	}
	for _, ref := range first.Workflow.Activities {
		errorOnly := slices.Contains([]string{"multi.complete-update", "multi.save", "multi.ping", "multi.notify"}, ref.Type)
		if ref.Input == "" || errorOnly != (ref.Output == "") {
			t.Errorf("contract of %s = %+v", ref.Type, ref)
		}
	}
}

func TestMultiParamActivityInputs(t *testing.T) {
	t.Parallel()
	for _, lang := range []string{program.WLangLanguageV1, program.WLangLanguageV2} {
		t.Run(lang, func(t *testing.T) {
			trace := strings.Join(driveShared(t, generateMultiParams(t, lang).Workflow), "\n")
			for _, want := range []string{
				`multi.complete-update  {"approved":true,"cmd":{"note":"a"}}`,
				`multi.ping  {}`,
				`multi.save  {"note":"s"}`,
				`multi.revert  {"businessID":"biz","cause":"why","id":9}`,
				`multi.load  {"id":"id-1"}`,
				`multi.revert  {"businessID":"bound","cause":"later","id":7}`,
				`multi.save  {"note":"f"}`,
				`multi.clash  {"err":"e","kinds":"k","opts":["o"],"out":3,"workflow":true}`,
				`multi.join  {"left":"l","right":"r"}`,
				`multi.complete-update  {"approved":false,"cmd":{"note":"b"}}`,
			} {
				if !strings.Contains(trace, want) {
					t.Errorf("trace lacks %s\n%s", want, trace)
				}
			}
		})
	}
}

func TestMultiParamEndToEnd(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	server := assembly.NewServer(assembly.Options{Stores: assembly.Stores{Executions: memory.NewExecutionManager()}, WorkflowQueue: memory.NewTaskQueue(16), ActivityRouter: memory.NewActivityQueueRouter(16)})
	serverCtx, stopServer := context.WithCancel(context.Background())
	httpServer := httptest.NewUnstartedServer(runtimehttp.NewRuntimeHTTPHandler(server))
	httpServer.Config.BaseContext = func(net.Listener) context.Context { return serverCtx }
	httpServer.Start()
	t.Cleanup(func() {
		stopServer()
		httpServer.Close()
		server.Stop()
	})
	c, err := client.Dial(client.Options{HostPort: httpServer.URL})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)

	useCase := &svc.UseCase{}
	registry := activity.NewRegistry()
	for _, err := range []error{
		flows.RegisterActivities(registry),
		svc.RegisterActivities(registry),
		svc.RegisterUseCaseActivities(registry, useCase),
		// remote 契约的实现用生成的 Args 结构体登记。
		activity.RegisterActivityOnQueue(registry, "multi", "multi.notify", func(_ context.Context, in svc.NotifyArgs) (struct{}, error) {
			useCase.Record("notify %s %v", in.Kind, in.Tags)
			return struct{}{}, nil
		}),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	startWorker := func() *worker.Worker {
		w, err := worker.New(c, worker.Options{Workflows: []registration.Definition{flows.WorkflowDefinition()}, Activities: registry, BuildID: "multi"})
		if err != nil {
			t.Fatal(err)
		}
		w.Start(ctx)
		t.Cleanup(w.Stop)
		if err := w.WaitReady(ctx); err != nil {
			t.Fatal(err)
		}
		return w
	}
	first := startWorker()
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "multi"}, flows.FlowWorkflow.Type(), map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	// 等 Workflow 停在 Signal 上再换 Worker：新 Worker 从 History 重放前面的全部调用。
	for joined := false; !joined; time.Sleep(20 * time.Millisecond) {
		completed := 0
		events := c.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID())
		for events.HasNext() {
			event, err := events.Next()
			if err != nil {
				t.Fatal(err)
			}
			if event.EventType() == historypkg.EventActivityCompleted {
				completed++
			}
			if event.EventType() == historypkg.EventWorkflowTaskCompleted {
				joined = completed == 13
			}
		}
		if ctx.Err() != nil {
			t.Fatalf("workflow did not reach the signal: %d activities, %v", completed, useCase.Calls())
		}
	}
	first.Stop()
	startWorker()
	if err := c.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "go", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	var out flows.Output
	if err := run.Get(ctx, &out); err != nil {
		t.Fatal(err)
	}
	want := []string{"biz/9/why", "load id-1", "bound/7/later", "k e 3 [o] true", "l+r"}
	if !slices.Equal(out.Notes, want) || !strings.Contains(out.Failed, "not approved: b") {
		t.Fatalf("output = %+v", out)
	}
	wantCalls := []string{"complete a true", "save s", "notify mail []", "save f", "notify sms [x y]", "complete b false"}
	if got := useCase.Calls(); !slices.Equal(got, wantCalls) {
		t.Fatalf("calls = %q", got)
	}
}

// 多参数的 Activity 也可以直接写 ExecuteActivity：输入是生成的 Args，函数用符号、方法用 type。
func TestDirectExecuteWithArgs(t *testing.T) {
	t.Parallel()
	executeShared(t, map[string]string{
		"act/act.go": `package act

import "context"

type Service struct{}

// @Activity(type="act.send")
func Send(_ context.Context, name string, count int64) error { return nil }

// @Activity(type="act.close")
func (Service) Close(_ context.Context, reason string) error { return nil }
`,
		"flows/workflow.go": flowEntry("\t\"IMPORTBASE/act\"\n", `	options := workflow.ActivityOptions{StartToCloseTimeout: time.Second}
	if err := workflow.ExecuteActivity(ctx, act.Send, act.SendArgs{Name: "x", Count: 2}, options).Get(ctx, nil); err != nil {
		return nil, err
	}
	closed := workflow.ExecuteActivity(ctx, "act.close", act.CloseArgs{Reason: "done"}, options)
	return nil, closed.Get(ctx, nil)
`),
	}, `act.send  {"count":2,"name":"x"}`, `act.close  {"reason":"done"}`)
}

// Go 的 int 在线上是 int64：wflang/v2 的程序保留 int 类型，两个级别声明的契约都与 Worker 的登记相同。
func TestIntActivityTypes(t *testing.T) {
	t.Parallel()
	type countArgs struct {
		N int `json:"n"`
	}
	type item struct {
		Count int   `json:"count"`
		Sizes []int `json:"sizes"`
	}
	want := map[string]protocol.ActivityContract{}
	for _, contractOf := range []func() (protocol.ActivityContract, error){
		func() (protocol.ActivityContract, error) {
			return activity.ContractOf[countArgs, struct{}]("act.count")
		},
		func() (protocol.ActivityContract, error) { return activity.ContractOf[item, item]("act.item") },
	} {
		contract, err := contractOf()
		if err != nil {
			t.Fatal(err)
		}
		want[contract.Type] = contract
	}
	files := map[string]string{
		"act/act.go": `package act

import "context"

type Item struct {
	Count int   ` + "`json:\"count\"`" + `
	Sizes []int ` + "`json:\"sizes\"`" + `
}

// @Activity(type="act.count")
func Count(_ context.Context, n int) error { return nil }

// @Activity(type="act.item")
func Resize(_ context.Context, in Item) (Item, error) { return in, nil }
`,
		"flows/workflow.go": flowEntry("\t\"IMPORTBASE/act\"\n", `	options := workflow.ActivityOptions{StartToCloseTimeout: time.Second}
	if err := act.CallCount(ctx, 3, options); err != nil {
		return nil, err
	}
	_, err := act.CallItem(ctx, act.Item{Count: 4, Sizes: []int{5}}, options)
	return nil, err
`),
	}
	executeShared(t, files, `act.count  {"n":3}`, `act.item  {"count":4,"sizes":[5]}`)
	for _, lang := range []string{program.WLangLanguageV1, program.WLangLanguageV2} {
		result, err := generateShared(t, sharedFixture(t, files), lang)
		if err != nil {
			t.Fatalf("%s: %v", lang, err)
		}
		for activityType, declared := range dispatch.DeclaredActivityContracts(result.Workflow) {
			if mismatched := protocol.CompareActivityContracts(declared, []protocol.ActivityContract{want[activityType]}); len(mismatched) != 0 || declared.Input != want[activityType].Input {
				t.Errorf("%s %s: declared %+v, worker %+v", lang, activityType, declared, want[activityType])
			}
		}
	}
}

// 原先返回空结构体 Done 的声明与只返回 error 的登记、只返回 error 的声明与旧的登记都匹配：两边线上都是 {}。
func TestErrorOnlyMatchesEmptyStructContract(t *testing.T) {
	t.Parallel()
	const svcPath = "github.com/donutnomad/tenuto/compiler/sdkgen/testdata/multiparams/svc"
	dir := sharedFixture(t, map[string]string{
		"old/old.go": `package old

import (
	"context"

	"` + svcPath + `"
)

type Done struct{}

// @Activity(type="multi.save")
func Save(_ context.Context, in svc.UpdateCmd) (Done, error) { return Done{}, nil }
`,
		"flows/workflow.go": flowEntry("\t\"IMPORTBASE/old\"\n\t\""+svcPath+"\"\n", `	_, err := old.CallSave(ctx, svc.UpdateCmd{}, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
	return nil, err
`),
	})
	old, err := generateShared(t, dir, "")
	if err != nil {
		t.Fatal(err)
	}
	contracts := func(wf *program.WorkflowConfig) protocol.ActivityContract {
		return dispatch.DeclaredActivityContracts(wf)["multi.save"]
	}
	registry := activity.NewRegistry()
	if err := svc.RegisterUseCaseActivities(registry, &svc.UseCase{}); err != nil {
		t.Fatal(err)
	}
	if mismatched := protocol.CompareActivityContracts(contracts(old.Workflow), registry.Contracts()[1:]); len(mismatched) != 0 {
		t.Errorf("old declaration against new worker: %+v", mismatched)
	}
	previous, err := activity.ContractOf[svc.UpdateCmd, struct{}]("multi.save")
	if err != nil {
		t.Fatal(err)
	}
	declared := contracts(generateMultiParams(t, "").Workflow)
	if declared.Input == "" || declared.Output != "" {
		t.Fatalf("declared = %+v", declared)
	}
	if mismatched := protocol.CompareActivityContracts(declared, []protocol.ActivityContract{previous}); len(mismatched) != 0 {
		t.Errorf("new declaration against old worker: %+v", mismatched)
	}
}

const paramKinds = `package kinds

type ID string

type Item struct {
	Name string ` + "`json:\"name\"`" + `
}

type AliasItem = Item

type NamedItem Item

type Chained = NamedItem

type Map = map[string]any

type NamedMap map[string]any

type Ref = *Item

type Context struct{ A string }
`

// 唯一参数按实际类型决定输入形态：struct 与 map[string]any 原样作输入，其他类型放进 Args。
func TestSingleParamShape(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		param string
		args  bool
	}{
		{"in Local", false},
		{"_ Local", false},
		{"in Renamed", false},
		{"in Aliased", false},
		{"in kinds.Item", false},
		{"in kinds.AliasItem", false},
		{"in kinds.NamedItem", false},
		{"in kinds.Chained", false},
		{"in kinds.Map", false},
		{"in map[string]any", false},
		{"in map[string]interface{}", false},
		{"id kinds.ID", true},
		{"m kinds.NamedMap", true},
		{"name string", true},
		{"d time.Duration", true},
		{"names []string", true},
		{"counts map[string]int", true},
		{"value any", true},
		{"status Status", true},
	} {
		t.Run(tc.param, func(t *testing.T) {
			dir := sharedFixture(t, map[string]string{
				"kinds/kinds.go": paramKinds,
				"act/act.go": `package act

import (
	"context"
	"time"

	"IMPORTBASE/kinds"
)

var _ time.Duration
var _ kinds.ID

type Local struct{ A string }
type Renamed Local
type Aliased = kinds.Item
type Status string

// @Activity(type="act.run")
func Run(_ context.Context, ` + tc.param + `) error { return nil }
`,
			})
			plan, err := sdkgen.Scan(filepath.Join(dir, "act"))
			if err != nil {
				t.Fatal(err)
			}
			source := string(plan.Bridges[0].Content)
			if got := strings.Contains(source, "type RunArgs struct"); got != tc.args {
				t.Fatalf("Args = %v, want %v\n%s", got, tc.args, source)
			}
			if err := os.WriteFile(plan.Bridges[0].Path, plan.Bridges[0].Content, 0o644); err != nil {
				t.Fatal(err)
			}
			if out, err := vetPackage(filepath.Join(dir, "act")); err != nil {
				t.Fatalf("%s\n%s", out, source)
			}
		})
	}
}

func TestMultiParamRejections(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, declaration, want string }{
		{"unnamed", "func Run(context.Context, string, int) error { return nil }", "有没有名字或名为 _ 的参数"},
		{"blank", "func Run(_ context.Context, a string, _ int) error { return nil }", "有没有名字或名为 _ 的参数"},
		{"unnamed scalar", "func Run(context.Context, string) error { return nil }", "有没有名字或名为 _ 的参数"},
		{"variadic", "func Run(_ context.Context, names ...string) error { return nil }", "参数 names 是可变参数；改成切片类型 []T"},
		{"pointer", "func Run(_ context.Context, in *Local) error { return nil }", "参数 in 是指针类型 *Local；改成值类型"},
		{"pointer among others", "func Run(_ context.Context, a int, b *int) error { return nil }", "参数 b 是指针类型 *int；改成值类型"},
		{"pointer alias", "func Run(_ context.Context, in kinds.Ref) error { return nil }", "参数 in 是指针类型 kinds.Ref；改成值类型"},
		{"case only", "func Run(_ context.Context, id, iD string) error { return nil }", "参数名 id 与 iD 只差大小写"},
		{"same field", "func Run(_ context.Context, id, Id string) error { return nil }", "参数名 id 与 Id 只差大小写"},
		{"not exportable", "func Run(_ context.Context, a, _b string) error { return nil }", "参数名 _b 首字母不能大写"},
		{"args declared", "type RunArgs struct{}\n\n// @Activity(type=\"act.run\")\nfunc Run(_ context.Context, a, b string) error { return nil }", "生成的结构体 RunArgs 与"},
		{"no context", "func Run() error { return nil }", "第一个参数必须是 context.Context，实际没有参数"},
		{"no error", "func Run(_ context.Context) Local { return Local{} }", "最后一个返回值必须是 error"},
		{"no result", "func Run(_ context.Context) {}", "必须返回 error 或 (out, error)，实际 0 个返回值"},
		{"context type", "func Run(_ context.Context, a kinds.Context, b int) error { return nil }", "名为 Context 的类型"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			declaration := tc.declaration
			if !strings.Contains(declaration, "@Activity") {
				declaration = "// @Activity(type=\"act.run\")\n" + declaration
			}
			files := map[string]string{
				"kinds/kinds.go": paramKinds,
				"act/act.go":     "package act\n\nimport (\n\t\"context\"\n\n\t\"IMPORTBASE/kinds\"\n)\n\nvar _ kinds.ID\n\ntype Local struct{ A string }\n\n" + declaration + "\n",
			}
			if tc.name == "context type" {
				// 类型描述符在 Workflow 的生成里检查。
				files["flows/workflow.go"] = flowEntry("\t\"IMPORTBASE/act\"\n\t\"IMPORTBASE/kinds\"\n", `	err := act.CallRun(ctx, kinds.Context{}, 1, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
	return nil, err
`)
			}
			dir := sharedFixture(t, files)
			var err error
			if tc.name == "context type" {
				_, err = generateShared(t, dir, "")
			} else {
				_, err = sdkgen.Scan(filepath.Join(dir, "act"))
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "act.go:") {
				t.Fatalf("error = %v, want %q with position", err, tc.want)
			}
		})
	}
}

const errorOnlyService = `package act

import "context"

type In struct{ A string }

type Name string

// @Activity(type="act.run")
func Run(_ context.Context, in In) error { return nil }

// @Activity(type="act.send")
func Send(_ context.Context, name Name, count int64, tags []string) error { return nil }
`

// errorOnlyFlow 是一条调用只返回 error 的桥的 Workflow，body 之前声明了 options。
func errorOnlyFlow(body string) map[string]string {
	return map[string]string{
		"act/act.go":        errorOnlyService,
		"flows/workflow.go": flowEntry("\t\"IMPORTBASE/act\"\n", "\toptions := workflow.ActivityOptions{StartToCloseTimeout: time.Second}\n\t_ = options\n"+body),
	}
}

// 参数类型的包没有导入、无类型常量、nil、跨行的实参与只返回 error 的各种写法。
func TestErrorOnlyCallForms(t *testing.T) {
	t.Parallel()
	files := errorOnlyFlow(`	var err error
	if err = act.CallRun(ctx, act.In{A: "if"}, options); err != nil {
		return nil, err
	}
	for err := act.CallSend(ctx, "for", 1, nil, options); err != nil; {
		return nil, err
	}
	bound := act.FuncSend(ctx,
		"bound",
		2,
		nil,
		options,
	)
	if err := bound(); err != nil {
		return nil, err
	}
	only := act.FuncSend(ctx, "no-options", 3, []string{"t"}, options)
	err = only()
	if err != nil {
		return nil, err
	}
	workflow.Go(ctx, func(ctx workflow.Context) {
		err = act.CallSend(ctx, "closure", 4,
			nil,
			options)
	})
	return map[string]any{}, act.CallSend(ctx, "return", 5, []string{}, options)
`)
	files["flows/helper.go"] = flowFile("flows", "\t\"IMPORTBASE/act\"\n", `
func last(ctx workflow.Context, options workflow.ActivityOptions) error {
	return act.CallRun(ctx, act.In{A: "last"}, options)
}
`)
	files["flows/workflow.go"] = strings.Replace(files["flows/workflow.go"], "\tvar err error\n", "\tif err := last(ctx, options); err != nil {\n\t\treturn nil, err\n\t}\n\tvar err error\n", 1)
	executeShared(t, files, `{"A":"last"}`, `{"A":"if"}`, `{"count":1,"name":"for"`, `{"count":2,"name":"bound"`,
		`{"count":3,"name":"no-options","tags":["t"]}`, `{"count":4,"name":"closure"`, `{"count":5,"name":"return","tags":[]}`)
}

func TestErrorOnlyCallRejections(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, body, want string }{
		{"statement", "\tact.CallRun(ctx, act.In{}, options)\n", "返回值被丢弃；必须写成 `err := ...` 或 `return ...`"},
		{"blank", "\t_ = act.CallRun(ctx, act.In{}, options)\n", "的错误被丢弃；必须接收 err"},
		{"condition", "\tif act.CallRun(ctx, act.In{}, options) != nil {\n\t}\n", "只能用作 `err := ...`、`err = ...` 或 `return ...` 的完整右值"},
		{"declaration", "\tvar err error = act.CallRun(ctx, act.In{}, options)\n\t_ = err\n", "只能用作 `err := ..."},
		{"argument", "\terr := errorOf(act.CallRun(ctx, act.In{}, options))\n\t_ = err\n", "只能用作 `err := ..."},
		{"two arguments missing", "\terr := act.CallSend(ctx, \"a\")\n\t_ = err\n", "至少需要 4 个参数 (ctx, name, count, tags)"},
		{"bound missing", "\tf := act.FuncSend(ctx, \"a\", 1)\n\t_ = f\n", "至少需要 4 个参数 (ctx, name, count, tags)"},
		{"no timeout", "\terr := act.CallSend(ctx, \"a\", 1, nil)\n\t_ = err\n", "没有设置 StartToCloseTimeout"},
		{"no timeout option", "\terr := act.CallSend(ctx, \"a\", 1, nil, workflow.ActivityOptions{})\n\t_ = err\n", "没有设置 StartToCloseTimeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := errorOnlyFlow(tc.body + "\treturn nil, nil\n")
			files["flows/errors.go"] = "package flows\n\nfunc errorOf(err error) error { return err }\n"
			// 参数个数不对的源码过不了类型检查，直接看改写的诊断。
			_, err := generateShared(t, sharedFixture(t, files), "")
			if err == nil {
				t.Fatal("generation succeeded")
			}
			if !strings.Contains(err.Error(), "workflow.go:") {
				t.Errorf("error lacks position: %v", err)
			}
			if !strings.Contains(err.Error(), tc.want) && !strings.Contains(err.Error(), "not enough arguments") {
				t.Errorf("error %q lacks %q", err, tc.want)
			}
		})
	}
}
