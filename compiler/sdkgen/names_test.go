package sdkgen_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/internal/executor/interpreter"
	"github.com/donutnomad/tenuto/program"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
)

const namesTypes = `
type Plain struct {
	N int ` + "`json:\"n\"`" + `
}

type Status string

type Tags []string

type Attrs map[string]Plain

type Context struct {
	N int ` + "`json:\"n\"`" + `
}

type Holder struct {
	C Context ` + "`json:\"c\"`" + `
}

type Shower interface{ Show() string }

type Fn func(int) int

func apply(f Fn) int { return f(1) }

func optional(ctx workflow.Context, f func() error) bool { return f == nil }

func useWaitGroup(wg workflow.WaitGroup) int { return 1 }
`

// 程序里用到的变量、符号与类型在生成时都要能解析：放过一个，Run 执行到那里报 E_SYMBOL 或 E_TYPE，一直停在 running。
func TestUnresolvableNamesAreRejected(t *testing.T) {
	for _, tc := range []struct{ name, body, want string }{
		{"Context variable", "var c Context; _ = c", "名为 Context 的类型 flows.Context"},
		{"Context literal", "c := Context{N: 1}; _ = c.N", "名为 Context 的类型 flows.Context"},
		{"Context pointer", "var c *Context; _ = c == nil", "名为 Context 的类型 flows.Context"},
		{"Context slice", "c := make([]Context, 1); _ = len(c)", "名为 Context 的类型 flows.Context"},
		{"Context map", "c := map[string]Context{}; _ = len(c)", "名为 Context 的类型 flows.Context"},
		{"Context parameter", "f := func(c Context) int { return 1 }; _ = f", "名为 Context 的类型 Context"},
		{"function type variable", "var f Fn; _ = f == nil", "没有类型 flows.Fn 的描述"},
		{"function type parameter", "g := func(f Fn) int { return f(1) }; _ = g(func(n int) int { return n })", "没有类型 Fn 的描述"},
		{"function type helper parameter", "_ = apply(func(n int) int { return n })", "没有类型 Fn 的描述"},
		{"function type slice", "fs := []Fn{}; fs = append(fs, func(n int) int { return n }); _ = len(fs)", "没有类型 flows.Fn 的描述"},
		{"nil function type slice", "var fs []Fn; fs = append(fs, func(n int) int { return n }); _ = len(fs)", "没有类型 flows.Fn 的描述"},
		{"uintptr", "var u uintptr; _ = u", "没有类型 flows.uintptr 的描述"},
		{"complex", "var c complex128; _ = c", "没有类型 flows.complex128 的描述"},
		{"time map", "m := map[string]time.Time{}; _ = len(m)", "不能创建 map<string,time.Time>"},
		{"nil time map", "var m map[string]time.Time; _ = len(m)", "不能创建 map<string,time.Time>"},
		{"time map parameter", "f := func(m map[string]time.Time) int { return len(m) }; _ = f(nil)", "不能创建 map<string,time.Time>"},
		{"future map", "m := map[string]workflow.SignalFuture{}; _ = len(m)", "不能创建 map<string,workflow.SignalFuture>"},
		{"options map", "m := map[string]workflow.RetryPolicy{}; _ = len(m)", "不能创建 map<string,workflow.RetryPolicy>"},
		{"bool key", "m := make(map[bool]int); _ = len(m)", "map key type \"boolean\" not allowed"},
		{"float key", "m := map[float64]int{}; _ = len(m)", "map key type \"float64\" not allowed"},
		{"any key", "m := map[any]int{}; _ = len(m)", "map key type \"any\" not allowed"},
		{"slice pointer", "var p *[]int; _ = p == nil", "不能声明这个指针变量（*array<int>）"},
		{"map pointer", "var p *map[string]int; _ = p == nil", "不能声明这个指针变量（*map<string,int>）"},
		{"time pointer", "var p *time.Time; _ = p == nil", "不能声明这个指针变量（*time.Time）"},
		{"any pointer", "var p *any; _ = p == nil", "不能声明这个指针变量（*any）"},
		{"new time", "p := new(time.Time); _ = p.Unix()", "不能用 new(time.Time)"},
		{"WaitGroup variable", "var w workflow.WaitGroup; _ = w", "不能先声明再赋值 workflow.WaitGroup"},
		{"WaitGroup parameter", "_ = useWaitGroup(workflow.NewWaitGroup(ctx))", "workflow.WaitGroup 不能作闭包或函数的参数"},
		{"WaitGroup slice", "w := []workflow.WaitGroup{}; w = append(w, workflow.NewWaitGroup(ctx)); _ = len(w)", "workflow.WaitGroup 不能作"},
		{"Selector result", "f := func() workflow.Selector { return workflow.NewSelector(ctx) }; _ = f()", "workflow.Selector 不能作"},
		{"nil function argument", "g := func(f func(int) error) bool { return f == nil }; _ = g(nil)", "先声明 var f func(int) error"},
		{"nil function argument of a function", "_ = optional(ctx, nil)", "先声明 var f func() error"},
		{"nil function result", "g := func() (func() error, error) { return nil, nil }; f, err := g(); _, _ = f, err", "先声明 var f func() error"},
		{"nil function appended", "fs := []func(){}; fs = append(fs, nil); _ = len(fs)", "先声明 var f func()"},
		{"nil function element", "fs := []func(){func() {}}; fs[0] = nil; _ = len(fs)", "先声明 var f func()"},
		{"receive into a nil function", "ch := workflow.NewBufferedChannel(ctx, 1); ch.Send(ctx, func() int { return 3 }); var f func() int; ch.Receive(ctx, &f); _ = f()", "函数变量 f 没有初始值"},
		{"captured struct loop variable", "for p := (Plain{}); p.N < 3; p.N++ { f := func() int { return p.N }; _ = f }", "原地修改的结构体循环变量 p"},
		{"deferred struct loop variable", "for p := (Plain{}); p.N < 3; p.N++ { defer func() { _ = p.N }() }", "原地修改的结构体循环变量 p"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			source := flowEntry("", "\t"+tc.body+"\n\treturn in, nil\n") + namesTypes
			line := strings.Count(source[:strings.Index(source, tc.body)], "\n") + 1
			// 报在声明处的错误指向声明所在的行。
			for name, helper := range map[string]string{"function type helper parameter": "func apply(", "WaitGroup parameter": "func useWaitGroup("} {
				if tc.name == name {
					line = strings.Count(source[:strings.Index(source, helper)], "\n") + 1
				}
			}
			_, err := generateNames(source, program.WLangLanguageV2)
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), fmt.Sprintf("workflow.go:%d:", line)) {
				t.Fatalf("err = %v, want line %d and %q", err, line, tc.want)
			}
		})
	}
}

// 点导入的变量、函数值与类型在程序里没有对应的名字；共用函数里的错误报原文件的行号。
func TestUnresolvableNamesFromOtherPackages(t *testing.T) {
	const imports = "\t\"IMPORTBASE/flow\"\n"
	const dot = "\t. \"IMPORTBASE/flow\"\n"
	for _, tc := range []struct{ name, imports, body, want string }{
		{"dot-imported variable", dot, "return map[string]any{\"a\": Limit}, nil", "workflow.go:14:29: Workflow 程序里没有 Limit"},
		{"write to dot-imported variable", dot, "Limit = 1; return in, nil", "workflow.go:14:2: Workflow 程序里没有 Limit"},
		{"dot-imported function value", dot, "f := Double; return map[string]any{\"a\": f(1)}, nil", "workflow.go:14:7: Workflow 程序里没有 flow.Double"},
		{"dot-imported type", dot, "p := Plain{N: 1}; return map[string]any{\"a\": p.N}, nil", "workflow.go:14:7: Workflow 程序里没有类型 flows.Plain 的描述"},
		{"renamed import of a function type", "\tf2 \"IMPORTBASE/flow\"\n", "var f f2.Fn; return map[string]any{\"a\": f == nil}, nil", "workflow.go:14:11: Workflow 程序里没有类型 f2.Fn 的描述"},
		{"Context in a shared function", imports, "return map[string]any{\"a\": flow.Make()}, nil", "flow.go:LINE: Workflow 里不能用名为 Context 的类型 flow.Context"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			source := "package flow\n" + namesLib
			want := tc.want
			if at := strings.Index(source, "c := Context{"); strings.Contains(want, "LINE") {
				want = strings.Replace(want, "LINE", fmt.Sprint(strings.Count(source[:at], "\n")+1), 1)
			}
			dir := sharedFixture(t, map[string]string{"flow/flow.go": source, "flows/workflow.go": flowEntry(tc.imports, "\t"+tc.body+"\n")})
			if _, err := generateShared(t, dir, ""); err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("err = %v, want %q", err, want)
			}
		})
	}
}

const namesLib = `
type Plain struct {
	N int ` + "`json:\"n\"`" + `
}

type Context struct {
	N int ` + "`json:\"n\"`" + `
}

type Fn func(int) int

var Limit = 3

func Double(n int) int { return n * 2 }

func Make() int {
	c := Context{N: 1}
	return c.N
}
`

// 能运行的写法照常生成并得到与 Go 相同的结果。
func TestResolvableNamesRun(t *testing.T) {
	const body = `	var h Holder
	h.C.N = 1
	copied := h.C
	statuses := map[Status][]Plain{"x": {{N: 1}}}
	var status Status
	tags, attrs := Tags{"x"}, Attrs{"k": {N: 5}}
	attr := attrs["k"]
	plains := make([]Plain, 2)
	pointers := map[string]*Plain{"p": nil}
	fresh := Plain{N: 4}
	add := func(p Plain, q *Plain) int { return p.N + q.N }
	empty := func(p *int, q *[]int, r *workflow.RetryPolicy) *Plain { return nil }
	callbacks := map[string]func() int{}
	callbacks["one"] = func() int { return 1 }
	var shower Shower
	showers := []Shower{shower}
	var skipped func() error
	optionals := []any{optional(ctx, skipped), optional(ctx, func() error { return nil })}
	var reads []func() int
	for p := (Plain{}); p.N < 3; p.N++ {
		current := p
		reads = append(reads, func() int { return current.N })
	}
	for _, p := range []Plain{{N: 7}, {N: 8}} {
		reads = append(reads, func() int { return p.N })
	}
	for i := 0; i < 2; i++ {
		reads = append(reads, func() int { return i })
	}
	captured := []any{}
	for _, read := range reads {
		captured = append(captured, read())
	}
	called := 0
	for p := (Plain{}); p.N < 3; p.N++ {
		func() { called = called*10 + p.N }()
		var recorded int
		if err := workflow.SideEffect(ctx, func(ctx workflow.Context) any { return p.N }).Get(ctx, &recorded); err != nil {
			return nil, err
		}
		called = called*10 + recorded
	}
	var at time.Time
	times := make([]time.Time, 2)
	signals := make([]workflow.SignalFuture, 0, 2)
	signals = append(signals, workflow.WaitSignal(ctx, "x"))
	policies := make([]workflow.RetryPolicy, 1)
	var waitGroup workflow.ActivityFuture
	_ = waitGroup
	failures := map[string]error{}
	failure := failures["none"]
	values := map[string][]any{"v": {1, "x"}}
	var bytes []byte
	bytes = append(bytes, 1)
	small := map[int32]uint8{1: 2}
	return map[string]any{
		"structs":  []any{copied.N, len(statuses), string(status), len(tags), attr.N, len(plains), len(pointers), fresh.N},
		"funcs":    []any{add(attr, &fresh), len(callbacks), len(showers), empty(nil, nil, nil) == nil},
		"optional": optionals,
		"captured": captured,
		"called":   called,
		"times":    []any{at.Unix() < 0, len(times)},
		"sdk":      []any{len(signals), len(policies), failure == nil},
		"builtins": []any{len(values), len(bytes), len(small)},
	}, nil
`
	const want = `{"builtins":[1,1,1],"called":1122,"captured":[0,1,2,7,8,0,1],"funcs":[9,1,1,true],"optional":[true,false],"sdk":[1,1,true],"structs":[1,1,"",1,5,2,1,4],"times":[true,2]}`
	source := flowEntry("", body) + namesTypes
	for _, lang := range []string{program.WLangLanguageV1, program.WLangLanguageV2} {
		if got := runNames(t, source, lang); got != want {
			t.Errorf("%s: got %s, want %s", lang, got, want)
		}
	}
}

// 内置数值类型与自带 JSON 编码的类型放进容器照常生成。
func TestNumericContainersRun(t *testing.T) {
	const body = `	amounts := []decimal.Decimal{decimal.NewFromInt(1), decimal.Zero}
	zeros := make([]decimal.Decimal, 1)
	byName := map[string]decimal.Decimal{}
	missing := byName["x"]
	var none *decimal.Decimal
	numbers := []*big.Int{big.NewInt(2)}
	return map[string]any{"a": []any{len(amounts), zeros[0].String(), missing.String(), none == nil, numbers[0].String()}}, nil
`
	dir := sharedFixture(t, map[string]string{"flows/workflow.go": flowEntry("\t\"math/big\"\n\t\"github.com/shopspring/decimal\"\n", body)})
	for _, lang := range []string{program.WLangLanguageV1, program.WLangLanguageV2} {
		result, err := generateShared(t, dir, lang)
		if err != nil {
			t.Fatalf("%s: %v", lang, err)
		}
		if trace := strings.Join(driveShared(t, result.Workflow), "\n"); !strings.Contains(trace, `{"a":[2,"0","0",true,"2"]}`) {
			t.Errorf("%s: %s", lang, trace)
		}
	}
}

// time.Duration 在程序里是 int64 纳秒，出现在切片、map、make、new 与函数类型里也一样，不受 time 包的导入名和其余代码
// 影响。局部变量可以叫 time。
func TestDurationContainersRun(t *testing.T) {
	const body = `
type config struct {
	Duration int ` + "`json:\"duration\"`" + `
}

// @Workflow(type="t.flow")
func Flow(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	delays := []tm.Duration{tm.Second, 2 * tm.Second}
	delays = append(delays, tm.Minute)
	made := make([]tm.Duration, 1, 4)
	made[0] = tm.Hour
	byName := map[string]tm.Duration{"a": tm.Second}
	nested := make([]map[string]tm.Duration, 1)
	groups := map[string][][]tm.Duration{"g": {delays}}
	var none map[string]tm.Duration
	var pointer *tm.Duration
	pick := func(d []tm.Duration, i int) (tm.Duration, []tm.Duration) { return d[i], d }
	same := []func(tm.Duration) tm.Duration{func(d tm.Duration) tm.Duration { return d }}
	first, all := pick(delays, 0)
	time := config{Duration: 7}
	if err := workflow.Sleep(ctx, same[0](first)); err != nil {
		return nil, err
	}
	for _, delay := range all {
		if delay == byName["a"] {
			made = append(made, delay)
		}
	}
	var absent *int
	return map[string]any{"a": []any{len(delays), int(made[0] / tm.Second), len(made), len(nested), len(groups["g"]), len(none), pointer == nil, time.Duration, absent == pointerOf()}}, nil
}

func pointerOf() *int { return nil }
`
	source := "package flows\n\nimport (\n\ttm \"time\"\n\n\tworkflow \"github.com/donutnomad/tenuto/sdk/workflow\"\n)\n" + body
	// v1 的运行时造不出指向基础类型的指针变量，见 TestBasicPointerVariables。
	v1 := strings.NewReplacer("\tvar pointer *tm.Duration\n", "", "\tvar absent *int\n", "", "pointer == nil", "true", "absent == pointerOf()", "true").Replace(source)
	for lang, src := range map[string]string{program.WLangLanguageV1: v1, program.WLangLanguageV2: source} {
		result, err := generateNames(src, lang)
		if err != nil {
			t.Fatalf("%s: %v", lang, err)
		}
		if trace := strings.Join(driveShared(t, result.Workflow), "\n"); !strings.Contains(trace, `{"a":[3,3600,2,1,1,0,true,7,true]}`) {
			t.Errorf("%s: %s", lang, trace)
		}
	}
}

// 源码写错（SDK 的函数没有类型参数）时，检查 SDK 调用的规则不能崩溃。
func TestTypeArgumentsOnSDKCallDoNotCrash(t *testing.T) {
	source := flowEntry("", "\terr := workflow.SetQueryHandler[int](ctx, \"n\", func() (int, error) { return 1, nil })\n\treturn in, err\n")
	_, _ = generateNames(source, program.WLangLanguageV2)
}

// 不带目录生成时没有内置数值类型的绑定：decimal 的函数在 Worker 上找不到，Run 停住。
func TestUnboundPackageIsRejected(t *testing.T) {
	source := flowEntry("\t\"github.com/shopspring/decimal\"\n", "\td := decimal.NewFromInt(3)\n\treturn map[string]any{\"a\": d}, nil\n")
	if _, err := generateNames(source, program.WLangLanguageV2); err == nil || !strings.Contains(err.Error(), "workflow.go:14:7: Workflow 程序里没有包 decimal") {
		t.Fatalf("err = %v", err)
	}
}

// 时长放进 any 后按 int64 断言，与其他具名基础类型相同（docs/develop/go-subset.md 的 GD-2），不取决于程序里有没有登记别的类型。
func TestDurationAssertions(t *testing.T) {
	const body = `	var one, many any = time.Second, []time.Duration{time.Second}
	d, ok := one.(time.Duration)
	list, listed := many.([]time.Duration)
	kinds := []any{}
	for _, v := range []any{one, "x"} {
		switch v.(type) {
		case time.Duration:
			kinds = append(kinds, "duration")
		default:
			kinds = append(kinds, "other")
		}
	}
	if err := workflow.Sleep(ctx, 0*one.(time.Duration)); err != nil {
		return nil, err
	}
	return map[string]any{"a": []any{ok, int64(d / time.Millisecond), listed, len(list)}, "kinds": kinds}, nil
`
	for name, types := range map[string]string{"alone": "", "with a struct": "\ntype config struct{ Delay time.Duration }\n\nfunc delay() time.Duration { return config{Delay: 1}.Delay }\n"} {
		for _, lang := range []string{program.WLangLanguageV1, program.WLangLanguageV2} {
			if got, want := runNames(t, flowEntry("", body)+types, lang), `{"a":[true,1000,true,1],"kinds":["duration","other"]}`; got != want {
				t.Errorf("%s %s: got %s, want %s", name, lang, got, want)
			}
		}
	}
}

// SideEffect 与 Channel 可以传时间。
func TestTimeThroughSideEffectAndChannel(t *testing.T) {
	const body = `	now := workflow.Now(ctx).Add(90 * time.Second)
	var recorded, received time.Time
	if err := workflow.SideEffect(ctx, func(ctx workflow.Context) any { return now }).Get(ctx, &recorded); err != nil {
		return nil, err
	}
	ch := workflow.NewBufferedChannel(ctx, 1)
	ch.Send(ctx, now)
	ch.Receive(ctx, &received)
	return map[string]any{"a": []any{recorded.Equal(now), received.Equal(now), recorded.Sub(workflow.Now(ctx)) == 90*time.Second}}, nil
`
	for _, lang := range []string{program.WLangLanguageV1, program.WLangLanguageV2} {
		if got, want := runNames(t, flowEntry("", body), lang), `{"a":[true,true,true]}`; got != want {
			t.Errorf("%s: got %s, want %s", lang, got, want)
		}
	}
}

// 指向基础类型的指针变量：wflang/v1 的运行时造不出它，生成期拒绝；wflang/v2 与 Go 一致。
func TestBasicPointerVariables(t *testing.T) {
	for _, typeName := range []string{"int", "bool", "string", "float64"} {
		source := flowEntry("", "\tvar p, q *"+typeName+"\n\treturn map[string]any{\"r\": []any{p == nil, p == q}}, nil\n")
		_, err := generateNames(source, program.WLangLanguageV1)
		if err == nil || !strings.Contains(err.Error(), "不能声明这个指针变量") || !strings.Contains(err.Error(), "workflow.go:13:") {
			t.Errorf("*%s in v1: err = %v, want a refusal at line 13", typeName, err)
		}
		if got := runNames(t, source, program.WLangLanguageV2); got != `{"r":[true,true]}` {
			t.Errorf("*%s in v2: got %s", typeName, got)
		}
	}
}

func generateNames(source, lang string) (sdkgen.Result, error) {
	return sdkgen.GenerateFromSource([]byte(source), sdkgen.Options{WorkflowType: "t.flow", FuncName: "Flow", Filename: "workflow.go", Lang: lang})
}

// runNames 生成 source 并执行第一个 Workflow Task，返回结果的 JSON。
func runNames(t *testing.T, source, lang string) string {
	t.Helper()
	result, err := generateNames(source, lang)
	if err != nil {
		t.Fatalf("%s: %v", lang, err)
	}
	started := historypkg.NewWorkflowStartedEvent(map[string]any{}, "", "", "t.flow", "", 0)
	started.ID = 1
	commands, err := interpreter.NewWorkflowExecutor(result.Workflow, []historypkg.Event{started}).Execute()
	if err != nil {
		t.Fatalf("%s: %v", lang, err)
	}
	output, err := json.Marshal(commands[len(commands)-1].Output)
	if err != nil {
		t.Fatal(err)
	}
	return string(output)
}
