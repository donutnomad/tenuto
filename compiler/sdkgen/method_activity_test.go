package sdkgen_test

import (
	"encoding/json"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
)

// ============================================
// 结构体方法上的 @Activity
// ============================================
// 测试策略:
// - Happy Path: 指针与值接收者、未导出结构体、带与不带 queue、同包与跨包调用；直接写 type（字面量、常量、共用函数里）
//   与桥得到同样的队列和契约；生成的登记函数在真实 Go 程序里执行到传入的实例
// - Edge Case: 方法与结构体改名后 产物逐字节不变
// - Error Cases: Workflow 里用到方法（调用、当值、作 ExecuteActivity 的参数、经嵌入提升）、泛型接收者、生成的名字
//   与已有声明同名，都报 file:line

const methodService = `package svc

import "context"

type In struct {
	Note string ` + "`json:\"note\"`" + `
}

type Out struct {
	Note string ` + "`json:\"note\"`" + `
}

type Service struct{ Prefix string }

// @Activity(type="svc.pointer",queue="q")
func (s *Service) Pointer(_ context.Context, in In) (Out, error) {
	return Out{Note: s.Prefix + in.Note}, nil
}

// @Activity(type="svc.value")
func (s Service) Value(_ context.Context, in In) (Out, error) {
	return Out{Note: in.Note + s.Prefix}, nil
}

type gateway struct{ calls int }

func NewGateway() *gateway { return &gateway{} }

// @Activity(type="svc.hidden",queue="q")
func (g *gateway) hidden(_ context.Context, in In) (Out, error) {
	g.calls++
	return Out{Note: in.Note}, nil
}

type Plain struct{ Mark string }

// @Activity(type="svc.plain")
func (p Plain) Do(_ context.Context, in In) (Out, error) { return Out{Note: p.Mark}, nil }

// @Activity(type="svc.func",queue="q")
func Func(_ context.Context, in In) (Out, error) { return Out{Note: in.Note}, nil }

type Wrapper struct{ *Service }

var Default = &Service{}
`

const methodFlow = `
type Local struct{ Suffix string }

// @Activity(type="flows.local",queue="q")
func (l *Local) Finish(_ context.Context, in svc.In) (svc.Out, error) {
	return svc.Out{Note: in.Note + l.Suffix}, nil
}

// @Workflow(type="t.flow")
func Flow(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	options := workflow.ActivityOptions{StartToCloseTimeout: time.Second}
	a, err := svc.CallPointer(ctx, svc.In{Note: "a"}, options)
	if err != nil {
		return nil, err
	}
	b, err := svc.CallHidden(ctx, svc.In{Note: a.Note}, options)
	if err != nil {
		return nil, err
	}
	step := svc.FuncValue(ctx, svc.In{Note: b.Note}, options)
	c, err := step()
	if err != nil {
		return nil, err
	}
	d, err := CallLocal(ctx, svc.In{Note: c.Note}, options)
	return map[string]any{"note": d.Note}, err
}
`

func methodFiles(service, flow string) map[string]string {
	return map[string]string{
		"svc/svc.go":    service,
		"flows/flow.go": flowFile("flows", "\t\"context\"\n\n\t\"IMPORTBASE/svc\"\n", "\nvar _ context.Context\n"+flow),
	}
}

func TestMethodActivities(t *testing.T) {
	t.Parallel()
	executeSharedResult(t, methodFiles(methodService, methodFlow), func(t *testing.T, dir string, result sdkgen.PackageResult) {
		checkMethodRefs(t, result, map[string]string{"svc.pointer": "q", "svc.value": "", "svc.hidden": "q", "flows.local": "q"})
		for _, bridge := range result.Bridges {
			if strings.Contains(string(bridge.Content), "Marker") {
				t.Errorf("%s has a marker function:\n%s", bridge.Path, bridge.Content)
			}
		}
	}, "svc.pointer", "svc.hidden", "svc.value", "flows.local")
}

// checkMethodRefs 核对 activities 以 type 为 key，队列取自注解，并带输入输出契约；queues 是 type → 队列。
func checkMethodRefs(t *testing.T, result sdkgen.PackageResult, queues map[string]string) {
	t.Helper()
	if len(result.Workflow.Activities) != len(queues) {
		t.Errorf("activities = %v, want %v", result.Workflow.Activities, queues)
	}
	for name, queue := range queues {
		ref := result.Workflow.Activities[name]
		if ref.Type != name || ref.Symbol != name || ref.TaskQueue != queue || ref.Input == "" || ref.Output == "" {
			t.Errorf("activity %s = %+v, want queue %q and both contracts", name, ref, queue)
		}
	}
}

// 直接写 type 的 ExecuteActivity 与桥一样带上注解的队列和契约；几个 Activity 可以先发起再等待。
func TestMethodActivityByType(t *testing.T) {
	t.Parallel()
	files := methodFiles(methodService+`
const HiddenType = "svc.hidden"
`, `
const valueType = "svc.value"

// @Workflow(type="t.flow")
func Flow(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	options := workflow.ActivityOptions{StartToCloseTimeout: time.Second}
	first := workflow.ExecuteActivity(ctx, "svc.pointer", svc.In{Note: "a"}, options)
	second := workflow.ExecuteActivity(ctx, valueType, svc.In{Note: "b"}, options)
	third := workflow.ExecuteActivity(ctx, svc.HiddenType, svc.In{Note: "c"}, options)
	var a, b, c svc.Out
	if err := first.Get(ctx, &a); err != nil {
		return nil, err
	}
	if err := second.Get(ctx, &b); err != nil {
		return nil, err
	}
	if err := third.Get(ctx, &c); err != nil {
		return nil, err
	}
	d, err := shared.Run(ctx, svc.In{Note: a.Note + b.Note + c.Note})
	return map[string]any{"note": d.Note}, err
}
`)
	files["flows/flow.go"] = strings.Replace(files["flows/flow.go"], "\t\"IMPORTBASE/svc\"\n", "\t\"IMPORTBASE/shared\"\n\t\"IMPORTBASE/svc\"\n", 1)
	files["shared/shared.go"] = flowFile("shared", "\t\"IMPORTBASE/store\"\n\t\"IMPORTBASE/svc\"\n", `
func Run(ctx workflow.Context, in svc.In) (svc.Out, error) {
	var out svc.Out
	err := workflow.ExecuteActivity(ctx, store.SaveType, in, workflow.ActivityOptions{StartToCloseTimeout: time.Second}).Get(ctx, &out)
	return out, err
}
`)
	files["store/store.go"] = `package store

import (
	"context"

	"IMPORTBASE/svc"
)

const SaveType = "store.save"

type Store struct{}

// @Activity(type="store.save",queue="s")
func (*Store) Save(_ context.Context, in svc.In) (svc.Out, error) { return svc.Out{Note: in.Note}, nil }
`
	executeSharedResult(t, files, func(t *testing.T, dir string, result sdkgen.PackageResult) {
		checkMethodRefs(t, result, map[string]string{"svc.pointer": "q", "svc.value": "", "svc.hidden": "q", "store.save": "s"})
	}, "svc.pointer", "svc.value", "svc.hidden", "store.save")
}

// 两个包的方法声明同一个 type 时，桥与直接写的 type 都只认被桥调用的那一个。
func TestMethodActivityTypeInTwoPackages(t *testing.T) {
	t.Parallel()
	files := methodFiles(methodService, `
// @Workflow(type="t.flow")
func Flow(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	options := workflow.ActivityOptions{StartToCloseTimeout: time.Second}
	a, err := svc.CallPointer(ctx, svc.In{Note: "a"}, options)
	if err != nil {
		return nil, err
	}
	var b svc.Out
	err = workflow.ExecuteActivity(ctx, "svc.pointer", another.In{Note: a.Note}, options).Get(ctx, &b)
	return map[string]any{"note": b.Note}, err
}
`)
	files["flows/flow.go"] = strings.Replace(files["flows/flow.go"], "\t\"IMPORTBASE/svc\"\n", "\t\"IMPORTBASE/another\"\n\t\"IMPORTBASE/svc\"\n", 1)
	files["another/another.go"] = strings.NewReplacer("package svc", "package another", `queue="q"`, `queue="other"`).Replace(methodService)
	executeSharedResult(t, files, func(t *testing.T, dir string, result sdkgen.PackageResult) {
		checkMethodRefs(t, result, map[string]string{"svc.pointer": "q"})
	}, "svc.pointer")
}

// 生成的登记函数由真实 Go 程序调用：每个 type 执行到传入实例的方法，RegisterActivities 只登记普通函数。
func TestRegisterMethodActivitiesRunsOnInstance(t *testing.T) {
	t.Parallel()
	dir := sharedFixture(t, methodFiles(methodService, methodFlow))
	if _, err := generateShared(t, dir, ""); err != nil {
		t.Fatal(err)
	}
	moduleRoot, modulePath := moduleRootAndPath(t)
	relative := filepath.ToSlash(mustRel(t, moduleRoot, dir))
	source := strings.ReplaceAll(`package main

import (
	"context"
	"encoding/json"
	"os"

	"IMPORTBASE/flows"
	"IMPORTBASE/svc"
	"github.com/donutnomad/tenuto/sdk/activity"
)

func main() {
	registry, functions := activity.NewRegistry(), activity.NewRegistry()
	service := &svc.Service{Prefix: "<"}
	for _, err := range []error{
		svc.RegisterActivities(functions),
		svc.RegisterServiceActivities(registry, service),
		svc.RegisterGatewayActivities(registry, svc.NewGateway()),
		svc.RegisterPlainActivities(registry, svc.Plain{Mark: "mark"}),
		flows.RegisterLocalActivities(registry, &flows.Local{Suffix: ">"}),
	} {
		if err != nil {
			panic(err)
		}
	}
	service.Prefix = "["
	out := map[string]any{"functions": functions.Types(), "again": svc.RegisterServiceActivities(registry, service) != nil}
	for _, name := range registry.Types() {
		fn, err := registry.Get(name)
		if err != nil {
			panic(err)
		}
		result, err := fn(context.Background(), map[string]any{"note": "n"})
		if err != nil {
			panic(err)
		}
		out[name] = []any{registry.QueueOf(name), result}
	}
	_ = json.NewEncoder(os.Stdout).Encode(out)
}
`, "IMPORTBASE", modulePath+"/"+relative)
	if err := os.MkdirAll(filepath.Join(dir, "main"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "main", "main.go"), []byte(source), 0o644); err != nil {
		t.Fatal(err)
	}
	command := exec.Command("go", "run", "./"+relative+"/main")
	command.Dir = moduleRoot
	var stderr strings.Builder
	command.Stderr = &stderr
	output, err := command.Output()
	if err != nil {
		t.Fatalf("%v\n%s", err, stderr.String())
	}
	// Value 是值接收者：登记时复制实例，之后改 Prefix 不影响它；Pointer 读到修改后的值。
	// json.Encoder 把 < 与 > 写成 \u003c、\u003e，这里先换回来。
	want := `{"again":true,"flows.local":["q",{"note":"n>"}],"functions":["svc.func"],"svc.hidden":["q",{"note":"n"}],` +
		`"svc.plain":["",{"note":"mark"}],"svc.pointer":["q",{"note":"[n"}],"svc.value":["",{"note":"n<"}]}`
	if got := strings.NewReplacer(`\u003c`, "<", `\u003e`, ">").Replace(strings.TrimSpace(string(output))); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// 程序里只有 type：方法与结构体改名不改变 Workflow 程序。
func TestRenamedMethodKeepsProgram(t *testing.T) {
	t.Parallel()
	dir := sharedFixture(t, methodFiles(methodService, methodFlow))
	moduleRoot, modulePath := moduleRootAndPath(t)
	importBase := modulePath + "/" + filepath.ToSlash(mustRel(t, moduleRoot, dir))
	generate := func(service, flow string) string {
		for name, content := range methodFiles(service, flow) {
			content = strings.ReplaceAll(content, "IMPORTBASE", importBase)
			if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		result, err := generateShared(t, dir, "")
		if err != nil {
			t.Fatal(err)
		}
		content, err := json.Marshal(result.Workflow)
		if err != nil {
			t.Fatal(err)
		}
		return string(content)
	}
	renamed := strings.NewReplacer("Service", "Backend", ") Pointer(", ") Send(", ") hidden(", ") push(", "gateway", "remote")
	if before, after := generate(methodService, methodFlow), generate(renamed.Replace(methodService), strings.ReplaceAll(methodFlow, "Local)", "Worker)")+"\ntype Worker = Local\n"); before != after {
		i := 0
		for i < min(len(before), len(after)) && before[i] == after[i] {
			i++
		}
		t.Fatalf("program changed at %d\n%.300s\n%.300s", i, before[max(0, i-100):], after[max(0, i-100):])
	}
}

func TestMethodActivityMisuse(t *testing.T) {
	t.Parallel()
	use := func(body string) string {
		return methodFlow[:strings.Index(methodFlow, "\ta, err :=")] + body + "\n}\n"
	}
	const execute = "\tvar out svc.Out\n\terr := workflow.ExecuteActivity(ctx, %, svc.In{}, options).Get(ctx, &out)\n\treturn nil, err"
	for _, tc := range []struct {
		name, service, flow string
		want                []string
	}{
		{"own method called", "", use("\t_ = options\n\tl := Local{}\n\t_, err := l.Finish(nil, svc.In{})\n\treturn nil, err"), []string{"flow.go:28:", "方法 Local.Finish 是 @Activity", "用生成的桥 CallLocal 调度"}},
		{"own method as marker", "", use("\tl := &Local{}\n" + strings.ReplaceAll(execute, "%", "l.Finish")), []string{"flow.go:28:", "用生成的桥 CallLocal 调度"}},
		{"nil receiver as marker", "", use("\tvar s *svc.Service\n" + strings.ReplaceAll(execute, "%", "s.Pointer")), []string{"flow.go:28:", "方法 Service.Pointer 是 @Activity", "用生成的桥 svc.CallPointer 调度"}},
		{"variable method as marker", "", use(strings.ReplaceAll(execute, "%", "svc.Default.Pointer")), []string{"flow.go:27:", "用生成的桥 svc.CallPointer 调度"}},
		{"method expression as marker", "", use(strings.ReplaceAll(execute, "%", "(*Local).Finish")), []string{"flow.go:27:", "用生成的桥 CallLocal 调度"}},
		{"foreign method called", "", use("\t_ = options\n\ts := svc.Service{}\n\t_, err := s.Value(nil, svc.In{})\n\treturn nil, err"), []string{"flow.go:28:", "用生成的桥 svc.CallValue 调度"}},
		{"promoted method called", "", use("\t_ = options\n\t_, err := svc.Wrapper{}.Pointer(nil, svc.In{})\n\treturn nil, err"), []string{"flow.go:27:", "用生成的桥 svc.CallPointer 调度"}},
		{"method value", "", use("\t_ = options\n\tl := &Local{}\n\tf := l.Finish\n\t_ = f\n\treturn nil, nil"), []string{"flow.go:28:", "用生成的桥 CallLocal 调度"}},
		{"generic receiver", methodService + "\ntype Box[T any] struct{}\n\n// @Activity(type=\"svc.box\")\nfunc (b *Box[T]) Do(_ context.Context, in In) (Out, error) { return Out{}, nil }\n", methodFlow, []string{"svc.go:", "接收者必须是本包的非泛型类型"}},
		{"register name taken", methodService + "\nfunc RegisterServiceActivities() {}\n", methodFlow, []string{"svc.go:", "RegisterServiceActivities", "同名"}},
		{"types differ in first letter", methodService + "\ntype Gateway struct{}\n\n// @Activity(type=\"svc.gate\")\nfunc (g *Gateway) Gate(_ context.Context, in In) (Out, error) { return Out{}, nil }\n", methodFlow, []string{"svc.go:", "登记函数都叫 RegisterGatewayActivities"}},
		{"bad signature", strings.Replace(methodService, "Pointer(_ context.Context, in In)", "Pointer(in In)", 1), methodFlow, []string{"svc.go:", "第一个参数必须是 context.Context"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := methodFiles(methodService, tc.flow)
			if tc.service != "" {
				maps.Copy(files, map[string]string{"svc/svc.go": tc.service})
			}
			_, err := generateShared(t, sharedFixture(t, files), "")
			if err == nil {
				t.Fatal("generation succeeded")
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q lacks %q", err, want)
				}
			}
		})
	}
}
