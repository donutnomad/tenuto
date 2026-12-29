package sdkgen_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/internal/executor/interpreter"
	"github.com/donutnomad/tenuto/program"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
)

// ============================================
// return &x、return &T{...}
// ============================================
// 测试策略:
// - Happy Path: 变量、字段、复合字面量，helper 与闭包里的 return；v1 与 v2 在解释器里得到与 Go 相同的结果
// - Edge Case: defer 与闭包在 return 之后的修改经指针可见；多个结果按从左到右求值；结果类型是 any
// - Error Cases: return 之外的取址、指向非结构体的指针、非空接口结果、具名结果变量
// ============================================

const returnedPointerSrc = `package flows

import (
	"strings"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type Line struct{ N int }

type Out struct {
	Result string
	Line   Line
	Tags   []string
}

func local(s string) *Out {
	out := Out{Result: s}
	defer func() { out.Line.N = 7 }()
	return &out
}

func literal(s string) *Out {
	return &Out{
		Result: strings.ToUpper(s),
		Tags:   nil,
	}
}

func field() (*Line, func()) {
	out := Out{}
	return &(out.Line), func() { out.Line.N++ }
}

func next(c *Line) int {
	c.N++
	return c.N
}

func ordered(c *Line) (int, *Line, int) { return next(c), &Line{N: next(c)}, next(c) }

func boxed() any { return &Out{Result: "boxed"} }

func maybe(n int) (*Line, error) {
	if n < 0 {
		return nil, nil
	}
	return (&Line{N: n}), nil
}

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	a := local("a")
	b := literal("b")
	tags := b.Tags
	tags = append(tags, "t")
	p, bump := field()
	bump()
	p.N += 10
	bump()
	c := Line{}
	first, second, third := ordered(&c)
	_, isPointer := boxed().(*Out)
	none, _ := maybe(-1)
	some, _ := maybe(5)
	closure := func() *Line { return &Line{N: some.N + 1} }
	six := closure()
	return map[string]any{
		"a": a.Result, "an": a.Line.N, "b": b.Result, "tags": tags, "p": p.N,
		"order": []int{first, second.N, third}, "boxed": isPointer, "none": none == nil, "six": six.N,
	}, nil
}
`

func TestReturnedPointerRunsLikeGo(t *testing.T) {
	t.Parallel()
	const want = `{"a":"a","an":7,"b":"B","boxed":true,"none":true,"order":[1,2,3],"p":12,"six":6,"tags":["t"]}`
	for _, lang := range []string{"", program.WLangLanguageV2} {
		result, err := sdkgen.GenerateFromSource([]byte(returnedPointerSrc), sdkgen.Options{WorkflowType: "ptr", FuncName: "W", Filename: "w.go", Lang: lang})
		if err != nil {
			t.Fatalf("lang %q: %v", lang, err)
		}
		events := []historypkg.Event{historypkg.NewWorkflowStartedEvent(map[string]any{}, "", "", "ptr", "", 0)}
		events[0].ID = 1
		commands, err := interpreter.NewWorkflowExecutor(result.Workflow, events).Execute()
		if err != nil || len(commands) != 1 || commands[0].Type != historypkg.CmdCompleteWorkflow {
			t.Fatalf("lang %q: %v %+v", lang, err, commands)
		}
		got, err := json.Marshal(commands[0].Output)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != want {
			t.Errorf("lang %q:\n got %s\nwant %s", lang, got, want)
		}
	}
}

func TestReturnedPointerRejections(t *testing.T) {
	t.Parallel()
	const header = `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

type Out struct{ N int }

type Box struct{ P *Out }

type Shape interface{ Area() int }

var global = Out{}

func pass(p *Out) *Out { return p }

`
	cases := []struct {
		name, decls, body string
		want              []string
	}{
		{"literal outside return", "", "p := &Out{}\n\treturn p.N, nil", []string{"w.go:16", "&Out{} 只能直接写在 return 里"}},
		{"literal argument", "", "return pass(&Out{}).N, nil", []string{"w.go:16", "&Out{} 只能直接写在 return 里"}},
		{"literal field", "", "a := Out{}\n\tb := Box{P: &a}\n\treturn b.P.N, nil", []string{"w.go:17", "&a 只能直接作为调用实参（", "直接写在 return 里"}},
		{"int variable", "func f() *int {\n\tn := 1\n\treturn &n\n}\n", "return *f(), nil", []string{"w.go:17", "&n 指向 int"}},
		{"slice literal", "func f() *[]int { return &[]int{1} }\n", "_ = f()\n\treturn 0, nil", []string{"w.go:15", "指向 []int"}},
		{"interface result", "func f() Shape {\n\tv := Out{}\n\treturn &v\n}\n", "_ = f()\n\treturn 0, nil", []string{"w.go:17", "结果类型是", "Shape"}},
		{"package variable", "func f() *Out { return &global }\n", "return f().N, nil", []string{"w.go:", "global"}},
		{"named result", "func f() (v Out, p *Out) {\n\treturn v, &v\n}\n", "_, p := f()\n\treturn p.N, nil", []string{"w.go:16", "v 是具名结果变量"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			src := header + tc.decls + "func W(ctx workflow.Context, input map[string]any) (int, error) {\n\t" + tc.body + "\n}\n"
			_, err := sdkgen.GenerateFromSource([]byte(src), sdkgen.Options{WorkflowType: "reject", FuncName: "W", Filename: "w.go"})
			if err == nil {
				t.Fatal("want generation error")
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error %q does not contain %q", err, want)
				}
			}
		})
	}
}
