package sdkgen_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
)

const declaredMoney = `package money

import (
	"encoding/json"
	"errors"
)

type Amount struct{ units int64 }

func (a Amount) MarshalJSON() ([]byte, error)     { return json.Marshal(a.units) }
func (a *Amount) UnmarshalJSON(data []byte) error { return json.Unmarshal(data, &a.units) }
func (a Amount) Add(b Amount) Amount              { return Amount{a.units + b.units} }
func (a Amount) Positive() (bool, error)          { return a.units > 0, nil }
func (a Amount) Hidden() int64                    { return a.units }
func (a Amount) In(r Rate) Amount                 { return Amount{a.units * r.N()} }

type Rate struct{ n int64 }

func (r Rate) MarshalText() ([]byte, error)  { return []byte("1"), nil }
func (r *Rate) UnmarshalText([]byte) error   { r.n = 1; return nil }
func (r Rate) N() int64                      { return r.n }
func NewRate() Rate                          { return Rate{1} }

type Name string

type Code = uint8

// Mix 的参数用到写法不同、类型相同的几种拼法：两侧渲染的签名要一致。
func (a Amount) Mix(first byte, second rune, third Code, name Name) (int32, error) {
	return int32(first) + int32(third) + second, nil
}

var ErrMismatch = errors.New("mismatch")

func FromCents(n int64) Amount { return Amount{n} }

func Twice(a Amount) Amount { return a.Add(a) }

func Fee(n int) int { return n * 2 }

type Line struct{ Amount Amount }

func (l Line) Total() Amount { return l.Amount.Add(FromCents(int64(Fee(1)))) }

// Price 的 Positive 与编码方法都由嵌入的 Amount 提升而来。
type Price struct{ Amount }

func NewPrice() Price { return Price{Amount{1}} }
`

const declaredTypes = `package types

import "IMPORTBASE/money"

// @WorkflowType(methods="Add, Positive, In, Mix", funcs="FromCents")
type Amount = money.Amount

// @WorkflowType(methods="N", funcs="NewRate")
type Rate = money.Rate

// @WorkflowType(methods="Positive", funcs="NewPrice")
type Price = money.Price
`

func generateDeclared(t *testing.T, dir string, typeDirs ...string) (sdkgen.PackageResult, error) {
	t.Helper()
	declared, err := sdkgen.LoadTypes(typeDirs)
	if err != nil {
		return sdkgen.PackageResult{}, err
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
	plan.Lang, plan.Types = "wflang/v2", declared
	return sdkgen.Generate(plan)
}

// 声明类型在本模块里时，它所在包的函数与方法原本会被搬进 Workflow 包；声明过的交给宿主，没声明的照旧搬动。
func TestDeclaredTypesInModule(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct{ body, host, refused, listed string }{
		"method":             {body: "var a money.Amount\nreturn map[string]any{\"n\": a.Add(a)}, nil\n", host: "Add"},
		"func":               {body: "return map[string]any{\"n\": money.FromCents(2)}, nil\n", host: "FromCents"},
		"helper":             {body: "var a money.Amount\nreturn map[string]any{\"n\": money.Twice(a)}, nil\n", host: "Add"},
		"method and func":    {body: "l := money.Line{}\nreturn map[string]any{\"n\": l.Total()}, nil\n", host: "FromCents"},
		"two types":          {body: "return map[string]any{\"n\": money.FromCents(1).In(money.NewRate())}, nil\n", host: "NewRate"},
		"multiple results":   {body: "ok, err := money.FromCents(1).Positive()\nreturn map[string]any{\"n\": ok}, err\n", host: "Positive"},
		"signature spelling": {body: "n, err := money.FromCents(1).Mix(1, 'a', 2, money.Name(\"x\"))\nreturn map[string]any{\"n\": n}, err\n", host: "Mix"},
		"promoted method":    {body: "ok, err := money.NewPrice().Positive()\nreturn map[string]any{\"n\": ok}, err\n", host: "Positive"},
		"unlisted promoted":  {body: "return map[string]any{\"n\": money.NewPrice().Hidden()}, nil\n", refused: "Hidden", listed: "Positive"},
		"unlisted function":  {body: "return map[string]any{\"n\": money.Fee(1)}, nil\n"},
		"unlisted method":    {body: "return map[string]any{\"n\": money.FromCents(1).Hidden()}, nil\n", refused: "Hidden", listed: "Add"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := sharedFixture(t, map[string]string{
				"money/money.go": declaredMoney,
				"types/types.go": declaredTypes,
				"flows/flow.go":  flowFile("flows", "\t\"IMPORTBASE/money\"\n", "\nvar _ money.Line\n\n// @Workflow(type=\"t.flow\")\nfunc Flow(ctx workflow.Context, in map[string]any) (map[string]any, error) {\n"+test.body+"}\n"),
			})
			result, err := generateDeclared(t, dir, filepath.Join(dir, "types"))
			if test.refused != "" {
				if err == nil || !strings.Contains(err.Error(), test.refused) || !strings.Contains(err.Error(), test.listed) {
					t.Fatalf("err = %v, want a refusal of %s that lists the bound methods", err, test.refused)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			data, err := json.Marshal(result.Workflows[0].Program)
			if err != nil {
				t.Fatal(err)
			}
			bound := strings.Join(result.Workflows[0].Program.Bound, "\n")
			if test.host != "" && !strings.Contains(bound, "money."+test.host) && !strings.Contains(bound, "money.Amount."+test.host) && !strings.Contains(bound, "money.Rate."+test.host) && !strings.Contains(bound, "money.Price."+test.host) {
				t.Fatalf("Bound does not record %q: %s", test.host, bound)
			}
			if !strings.Contains(string(data), test.host) {
				t.Fatalf("program does not call %q: %s", test.host, data)
			}
		})
	}
}

func TestWorkflowTypeAnnotationRejects(t *testing.T) {
	t.Parallel()
	const head = "package types\n\nimport \"time\"\n\nvar _ = time.Second\n\n"
	for name, test := range map[string]struct{ source, want string }{
		"on a func":       {"// @WorkflowType()\nfunc F() {}\n", "类型声明上"},
		"local alias":     {"type y int\n\n// @WorkflowType()\ntype X = y\n", "pkg.Name"},
		"generic":         {"// @WorkflowType()\ntype X[T any] struct{ v T }\n", "泛型"},
		"unknown key":     {"// @WorkflowType(method=\"A\")\ntype X = time.Duration\n", "method"},
		"with a Workflow": {"// @WorkflowType()\ntype X = time.Duration\n\n// @Activity(type=\"a\")\nfunc A(_ context.Context, n map[string]any) (map[string]any, error) { return n, nil }\n", "单独的声明包"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := sharedFixture(t, map[string]string{"types/types.go": head + test.source})
			_, err := sdkgen.Scan(filepath.Join(dir, "types"))
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("err = %v, want %q", err, test.want)
			}
		})
	}
}
