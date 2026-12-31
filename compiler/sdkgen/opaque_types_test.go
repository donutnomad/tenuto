package sdkgen_test

import (
	"encoding/json"
	"regexp"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/internal/executor/interpreter"
	"github.com/donutnomad/tenuto/program"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
)

// ============================================
// 自带编码的类型、有方法的接口与内置数值类型
// ============================================
// 测试策略:
// - Happy Path: 没赋值的值按规则编码：声明了零值的写零值，接口元素写 null，结构体字段省略
// - Error Cases: 读不透明值的内部、名单外的内置方法、改接收者的写法、整个作结果或 Activity 输出，生成时报
//   file:line；没赋值又没有零值的元素运行时报出位置

var opaqueKinds = map[string]string{"kinds/kinds.go": `package kinds

import (
	"encoding/json"

	"github.com/shopspring/decimal"
)

// Bump 是跨包搬动、读内置类型包级变量的函数。
func Bump(d decimal.Decimal) decimal.Decimal { return d.Add(decimal.Zero).Add(decimal.NewFromInt(1)) }

type Amount struct {
	Units int
}

func (a Amount) MarshalJSON() ([]byte, error) { return json.Marshal(a.Units) }

func (a Amount) Double() Amount { return Amount{Units: a.Units * 2} }

type Level int

const High Level = 3

func (l Level) MarshalText() ([]byte, error) { return []byte("high"), nil }

type Namer interface{ Name() string }

type Failure struct{ Code int }

func (f Failure) Error() string { return "failure" }

func (f Failure) MarshalJSON() ([]byte, error) { return []byte("1"), nil }

type Holder struct {
	Amount Amount
	Namer  Namer
	Ptr    *Amount
}
`}

// opaqueFlow 生成一个以 kinds、decimal 与 math/big 写成的 Workflow。
func opaqueFlow(t *testing.T, lang, result, body string) (sdkgen.PackageResult, error) {
	t.Helper()
	files := map[string]string{"flows/flow.go": flowFile("flows",
		"\t\"IMPORTBASE/kinds\"\n\t\"math/big\"\n\t\"github.com/shopspring/decimal\"\n",
		"\nvar (\n\t_ kinds.Holder\n\t_ big.Int\n\t_ decimal.Decimal\n)\n\n// @Workflow(type=\"t.flow\")\nfunc Flow(ctx workflow.Context, in map[string]any) ("+result+", error) {\n"+body+"}\n")}
	for name, content := range opaqueKinds {
		files[name] = content
	}
	return generateShared(t, sharedFixture(t, files), lang)
}

func TestOpaqueRefusals(t *testing.T) {
	t.Parallel()
	const object = "map[string]any"
	for _, tc := range []struct{ name, result, body, want string }{
		{"field", object, "var a kinds.Amount\nreturn map[string]any{\"n\": a.Units}, nil\n", "do it in an activity"},
		{"method", object, "var a kinds.Amount\nreturn map[string]any{\"n\": a.Double()}, nil\n", "Workflow 读不到它的内容|do it in an activity"},
		{"interface method", object, "var n kinds.Namer\nreturn map[string]any{\"n\": n.Name()}, nil\n", "在 Activity 里调用"},
		{"literal", object, "a := kinds.Amount{Units: 1}\nreturn map[string]any{\"n\": a}, nil\n", "composite literal of kinds.Amount"},
		{"constant", object, "l := kinds.High\nreturn map[string]any{\"n\": l}, nil\n", "a constant of kinds.Level"},
		{"comparison", object, "var a, b kinds.Amount\nreturn map[string]any{\"n\": a == b}, nil\n", "comparison of kinds.Amount"},
		{"map key", object, "m := map[kinds.Level]int{}\nreturn map[string]any{\"n\": len(m)}, nil\n", "map key"},
		{"decimal Div", object, "var a decimal.Decimal\nreturn map[string]any{\"n\": a.Div(a)}, nil\n", "method Div of decimal.Decimal is not available"},
		{"decimal function", object, "return map[string]any{\"n\": decimal.NewFromFloat(1.5)}, nil\n", "decimal.NewFromFloat is not available"},
		{"big.Int receiver", object, "a := big.NewInt(1)\na.Add(a, a)\nreturn map[string]any{\"n\": a}, nil\n", "new\\(big.Int\\)"},
		{"error type", object, "var err error = kinds.Failure{Code: 1}\nreturn map[string]any{\"n\": err}, nil\n", "error 类型 Failure 自带 JSON 或文本编码"},
		{"workflow result text codec", "kinds.Level", "var l kinds.Level\nreturn l, nil\n", "结果类型 kinds.Level .*包进 struct"},
		{"workflow result big.Int", "*big.Int", "return big.NewInt(1), nil\n", "结果类型 \\*big.Int .*包进 struct"},
		{"workflow result decimal", "decimal.Decimal", "return decimal.Zero, nil\n", "结果类型 decimal.Decimal .*包进 struct"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			for _, lang := range []string{program.WLangLanguageV1, program.WLangLanguageV2} {
				_, err := opaqueFlow(t, lang, tc.result, tc.body)
				if err == nil || !regexp.MustCompile(`flow\.go:\d+.*(`+tc.want+`)`).MatchString(err.Error()) {
					t.Errorf("%s error = %v, want file:line and %q", lang, err, tc.want)
				}
			}
		})
	}
}

// 类型错误的 Activity 契约在生成时拒绝；单个内置类型参数包进 Args。
func TestOpaqueActivityShapes(t *testing.T) {
	t.Parallel()
	contract := func(signature string) map[string]string {
		return map[string]string{"act/act.go": `package act

import (
	"context"
	"math/big"

	"github.com/shopspring/decimal"
)

var _ big.Int

var _ decimal.Decimal

// @Activity(type="act.run",queue="q")
func Run` + signature + `
`}
	}
	for _, signature := range []string{
		"(context.Context) (decimal.Decimal, error) { return decimal.Zero, nil }",
		"(context.Context) (*big.Int, error) { return nil, nil }",
		"(context.Context) (big.Int, error) { return big.Int{}, nil }",
		"(context.Context) (Level, error) { return 0, nil }\n\ntype Level int\n\nfunc (Level) MarshalText() ([]byte, error) { return nil, nil }",
	} {
		dir := sharedFixture(t, contract(signature))
		if _, err := sdkgen.Scan(dir + "/act"); err == nil || !strings.Contains(err.Error(), "自带 JSON 或文本编码") {
			t.Errorf("%s: error = %v", signature, err)
		}
	}
	for _, signature := range []string{
		"(_ context.Context, amount decimal.Decimal) error { return nil }",
		"(_ context.Context, day Date) error { return nil }\n\ntype Date struct{ time.Time }",
	} {
		source := contract(signature)
		if strings.Contains(signature, "time.Time") {
			source["act/act.go"] = strings.Replace(source["act/act.go"], `"math/big"`, "\"math/big\"\n\t\"time\"", 1)
		}
		plan, err := sdkgen.Scan(sharedFixture(t, source) + "/act")
		if err != nil {
			t.Fatal(err)
		}
		if len(plan.Bridges) != 1 || !strings.Contains(string(plan.Bridges[0].Content), "type RunArgs struct") {
			t.Errorf("%s: bridges = %s", signature, plan.Bridges[0].Content)
		}
	}
}

// Workflow 里建不出结构体 error 的值；这个类型经结构体字段登记进类型表时建得出来，照常接受。
func TestErrorStructValues(t *testing.T) {
	t.Parallel()
	const declarations = "\ntype E struct{ Code int }\n\nfunc (E) Error() string { return \"e\" }\n\ntype H struct{ E E }\n"
	generate := func(lang, body string) (sdkgen.PackageResult, error) {
		files := map[string]string{"flows/flow.go": flowFile("flows", "", declarations+"\n// @Workflow(type=\"t.flow\")\nfunc Flow(ctx workflow.Context, in map[string]any) (map[string]any, error) {\n"+body+"}\n")}
		return generateShared(t, sharedFixture(t, files), lang)
	}
	for _, lang := range []string{program.WLangLanguageV1, program.WLangLanguageV2} {
		for _, body := range []string{
			"return nil, E{Code: 1}\n",
			"var err error = E{}\nreturn map[string]any{\"n\": err != nil}, nil\n",
			"e := E{Code: 2}\nreturn map[string]any{\"n\": e.Code}, nil\n",
			"var e E\nreturn nil, e\n",
			"var e *E\nreturn map[string]any{\"n\": e == nil}, nil\n",
			"var es map[string]*E\nreturn map[string]any{\"n\": len(es)}, nil\n",
			"es := make([]E, 1)\nreturn map[string]any{\"n\": len(es)}, nil\n",
			"return map[string]any{\"n\": []E{{Code: 1}}}, nil\n",
		} {
			_, err := generate(lang, body)
			if err == nil || !regexp.MustCompile(`flow\.go:\d+.*error 类型 E，Workflow 里建不出它的值`).MatchString(err.Error()) {
				t.Errorf("%s %q: error = %v", lang, body, err)
			}
		}
		for body, want := range map[string]string{
			"h := H{E: E{Code: 3}}\nreturn map[string]any{\"n\": h}, nil\n":            `{"n":{"E":{"Code":3}}}`,
			"var es []E\nreturn map[string]any{\"n\": len(es)}, nil\n":                 `{"n":0}`,
			"es := []E{}\nreturn map[string]any{\"n\": len(es)}, nil\n":                `{"n":0}`,
			"var h H\nh.E = E{Code: 4}\nreturn map[string]any{\"n\": h.E.Code}, nil\n": `{"n":4}`,
		} {
			result, err := generate(lang, body)
			if err != nil {
				t.Errorf("%s %q: %v", lang, body, err)
				continue
			}
			commands, err := runOnce(t, result)
			if err != nil {
				t.Errorf("%s %q: %v", lang, body, err)
			} else if got := exactCommandOutput(t, commands); got != want {
				t.Errorf("%s %q: output = %s, want %s", lang, body, got, want)
			}
		}
	}
}

// runOnce 执行第一个 Workflow Task。
func runOnce(t *testing.T, result sdkgen.PackageResult) ([]historypkg.Command, error) {
	t.Helper()
	events := []historypkg.Event{historypkg.NewWorkflowStartedEvent(map[string]any{}, "", "", "t.flow", "", 0)}
	events[0].ID = 1
	return interpreter.NewWorkflowExecutor(result.Workflow, events).Execute()
}

func TestOpaqueUnsetValues(t *testing.T) {
	t.Parallel()
	for _, lang := range []string{program.WLangLanguageV1, program.WLangLanguageV2} {
		result, err := opaqueFlow(t, lang, "map[string]any", `var d decimal.Decimal
var n big.Int
var p *big.Int
var namer kinds.Namer
var holder kinds.Holder
return map[string]any{"bumped": kinds.Bump(d), "zero": decimal.Zero, "d": d, "n": n, "p": p, "namer": namer, "holder": holder, "list": []any{d, namer, p}, "namers": []kinds.Namer{namer, nil}}, nil
`)
		if err != nil {
			t.Fatalf("%s: %v", lang, err)
		}
		commands, err := runOnce(t, result)
		if err != nil {
			t.Fatalf("%s: %v", lang, err)
		}
		want := `{"bumped":"1","d":"0","holder":{"Ptr":null},"list":["0",null,null],"n":0,"namer":null,"namers":[null,null],"p":null,"zero":"0"}`
		if got := exactCommandOutput(t, commands); got != want {
			t.Errorf("%s output = %s\nwant %s", lang, got, want)
		}
		for name, body := range map[string]string{
			"slice": "var a kinds.Amount\nreturn map[string]any{\"list\": []kinds.Amount{a}}, nil\n",
			"any":   "var a kinds.Amount\nreturn map[string]any{\"list\": []any{a}}, nil\n",
			"map":   "var a kinds.Amount\nreturn map[string]any{\"by\": map[string]kinds.Amount{\"k\": a}}, nil\n",
		} {
			result, err := opaqueFlow(t, lang, "map[string]any", body)
			if err != nil {
				t.Fatalf("%s %s: %v", lang, name, err)
			}
			if _, err := runOnce(t, result); err == nil || !strings.Contains(err.Error(), "never set") {
				t.Errorf("%s %s: error = %v, want the unset element", lang, name, err)
			}
		}
	}
}

// exactCommandOutput 是唯一一条完成命令的输出。
func exactCommandOutput(t *testing.T, commands []historypkg.Command) string {
	t.Helper()
	if len(commands) != 1 || commands[0].Type != historypkg.CmdCompleteWorkflow {
		t.Fatalf("commands = %+v", commands)
	}
	raw, err := json.Marshal(commands[0].Output)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}
