package matrix

import (
	"bytes"
	"flag"
	"fmt"
	"go/format"
	"os"
	"strings"
	"testing"
)

// 表达式矩阵的源码生成器。matrix.go 由这里生成并提交：原生 Go 直接调用其中的函数，测试再把同一份源码交给生成器
// 与解释器执行（matrix_test.go）。改动生成规则后运行 go test ./internal/bizprobe/matrix -run TestMatrixSourceUpToDate -update-source。
//
// 覆盖设计 3.2「差分门禁」第 3 条的组合：值的类型 × 运算 × 值所在的位置。每个 (类型, 位置) 一个 Workflow 函数，
// 运算由输入的 Op 选择，一次执行只算一个格子：一个格子 panic 不影响其他格子。

const matrixFile = "matrix.go"

var updateSource = flag.Bool("update-source", false, "rewrite the generated matrix source")

// mType 是矩阵里的一种值。a 与 b 是该类型两个不同的值（表达式）；a 为 "nil" 表示该类型的 nil 值；json 是载荷里 a 的写法。
type mType struct {
	id         string
	goType     string
	field      string
	a, b       string
	json       string
	comparable bool
	ordered    bool
	nilable    bool
	length     bool
	other      string // 指针类型：另一个内容相同的对象所在的 MIn 字段
	convs      []mConv
}

// mConv 是生成器接受的转换：expr 里的 %s 是操作数，target 是转换结果的类型。
type mConv struct {
	name, expr, target string
}

var matrixTypes = []mType{
	{id: "int", goType: "int", field: "I", a: "3", b: "4", json: "3", comparable: true, ordered: true,
		convs: []mConv{{"int64", "int64(%s)", "int64"}, {"Prio", "Prio(%s)", "Prio"}}},
	{id: "int64", goType: "int64", field: "I64", a: "int64(3)", b: "int64(4)", json: "3", comparable: true, ordered: true,
		convs: []mConv{{"int", "int(%s)", "int"}}},
	{id: "float64", goType: "float64", field: "F", a: "3.0", b: "4.5", json: "3.0", comparable: true, ordered: true},
	{id: "string", goType: "string", field: "S", a: `"a"`, b: `"b"`, json: `"a"`, comparable: true, ordered: true,
		convs: []mConv{{"Status", "Status(%s)", "Status"}}},
	{id: "bool", goType: "bool", field: "B", a: "true", b: "false", json: "true", comparable: true},
	{id: "Status", goType: "Status", field: "St", a: `Status("a")`, b: `Status("b")`, json: `"a"`, comparable: true, ordered: true,
		convs: []mConv{{"string", "string(%s)", "string"}}},
	{id: "Prio", goType: "Prio", field: "Pr", a: "Prio(3)", b: "Prio(4)", json: "3", comparable: true, ordered: true,
		convs: []mConv{{"int", "int(%s)", "int"}}},
	{id: "Tags", goType: "Tags", field: "Tg", a: `Tags{"a"}`, json: `["a"]`, nilable: true, length: true},
	{id: "nilSlice", goType: "[]string", field: "NS", a: "nil", json: "null", nilable: true, length: true},
	{id: "emptySlice", goType: "[]string", field: "ES", a: "[]string{}", json: "[]", nilable: true, length: true},
	{id: "nilMap", goType: "map[string]int", field: "NM", a: "nil", json: "null", nilable: true, length: true},
	{id: "ptrStruct", goType: "*MItem", field: "P", a: "in.P", json: `{"Name": "x", "Qty": 1}`, comparable: true, nilable: true, other: "Q"},
	{id: "ptrInt", goType: "*int", field: "PI", a: "in.PI", json: "3", comparable: true, nilable: true, other: "QI"},
}

// matrixSamples 是装进 any 后用来比较的各类型的值（== 与 switch 的 case）。
var matrixSamples = []struct{ name, expr string }{
	{"c3", "3"}, {"ca", `"a"`}, {"int64", "int64(3)"}, {"float64", "3.0"}, {"Status", `Status("a")`}, {"Prio", "Prio(3)"}, {"bool", "true"},
}

// matrixTargets 是类型断言与 type switch 的目标类型。
var matrixTargets = []struct{ name, goType string }{
	{"int", "int"}, {"int64", "int64"}, {"float64", "float64"}, {"string", "string"}, {"bool", "bool"},
	{"Status", "Status"}, {"Prio", "Prio"}, {"Tags", "Tags"}, {"strings", "[]string"}, {"mapInt", "map[string]int"},
	{"ptrStruct", "*MItem"}, {"ptrInt", "*int"}, {"anys", "[]any"}, {"mapAny", "map[string]any"},
}

// matrixJSONValues 是 any 字段直接从载荷解码时的输入（M_json_payload）。
var matrixJSONValues = []string{"3", "3.0", `"a"`, "true", "[1]", `{"k": 1}`, "null"}

type matrixFunc struct {
	name   string
	ops    []string
	inputs []string // 只有 M_json_payload 有多组 A
	body   string
}

func matrixPayload(a string) string {
	return `{"I": 3, "I64": 3, "F": 3.0, "S": "a", "B": true, "St": "a", "Pr": 3, "Tg": ["a"], "NS": null, "ES": [], "NM": null, ` +
		`"P": {"Name": "x", "Qty": 1}, "Q": {"Name": "x", "Qty": 1}, "PI": 3, "QI": 3, "A": ` + a + `}`
}

// opWriter 收集一个函数的 switch 分支。
type opWriter struct {
	ops []string
	buf strings.Builder
}

func (w *opWriter) op(name string, lines ...string) {
	w.ops = append(w.ops, name)
	fmt.Fprintf(&w.buf, "\tcase %q:\n", name)
	for _, line := range lines {
		fmt.Fprintf(&w.buf, "\t\t%s\n", line)
	}
}

func typedFunc(typ mType, pos string) matrixFunc {
	var setup, x string
	switch pos {
	case "local":
		if typ.a == "nil" {
			setup = fmt.Sprintf("var x %s", typ.goType)
		} else {
			setup = fmt.Sprintf("var x %s = %s", typ.goType, typ.a)
		}
		x = "x"
	case "field":
		if typ.a == "nil" {
			setup = "h := MHolder{}"
		} else {
			setup = fmt.Sprintf("h := MHolder{%s: %s}", typ.field, typ.a)
		}
		x = "h." + typ.field
	case "map":
		setup = fmt.Sprintf("m := map[string]%s{\"k\": %s}", typ.goType, typ.a)
		x = `m["k"]`
	case "payload":
		x = "in." + typ.field
	}
	w := &opWriter{}
	if typ.comparable && typ.other == "" {
		w.op("eq_a", fmt.Sprintf("r = %s == %s", x, typ.a))
		w.op("eq_b", fmt.Sprintf("r = %s == %s", x, typ.b))
		w.op("ne_b", fmt.Sprintf("r = %s != %s", x, typ.b))
		w.op("switch", fmt.Sprintf("switch %s {", x), fmt.Sprintf("case %s:", typ.b), "\tr = \"b\"", fmt.Sprintf("case %s:", typ.a), "\tr = \"a\"", "default:", "\tr = \"default\"", "}")
	}
	if typ.ordered {
		w.op("lt_b", fmt.Sprintf("r = %s < %s", x, typ.b))
		w.op("gt_b", fmt.Sprintf("r = %s > %s", x, typ.b))
	}
	if typ.nilable {
		w.op("eq_nil", fmt.Sprintf("r = %s == nil", x))
		w.op("ne_nil", fmt.Sprintf("r = %s != nil", x))
	}
	if typ.length {
		w.op("len", fmt.Sprintf("r = len(%s)", x))
	}
	if typ.other != "" {
		w.op("eq_same", fmt.Sprintf("r = %s == %s", x, typ.a))
		w.op("eq_other", fmt.Sprintf("r = %s == in.%s", x, typ.other))
		w.op("deref_eq_other", fmt.Sprintf("r = *%s == *in.%s", x, typ.other))
	}
	for _, conv := range typ.convs {
		expr := fmt.Sprintf(conv.expr, x)
		if typ.length {
			w.op("conv_"+conv.name+"_len", fmt.Sprintf("r = len(%s)", expr))
			w.op("conv_"+conv.name+"_nil", fmt.Sprintf("r = %s == nil", expr))
		} else {
			w.op("conv_"+conv.name, fmt.Sprintf("r = %s", expr))
		}
		w.op("conv_"+conv.name+"_box_own", fmt.Sprintf("var c any = %s", expr), fmt.Sprintf("_, ok := c.(%s)", conv.target), "r = ok")
		w.op("conv_"+conv.name+"_box_src", fmt.Sprintf("var c any = %s", expr), fmt.Sprintf("_, ok := c.(%s)", typ.goType), "r = ok")
	}
	name := fmt.Sprintf("M_%s_%s", typ.id, pos)
	return matrixFunc{name: name, ops: w.ops, body: funcBody(name, setup, w)}
}

// boxedFunc 生成「装进 any 的值」的函数：先得到类型为 typ 的值 v，再把它装进 pos 处的 any。
func boxedFunc(typ *mType, pos string) matrixFunc {
	var setup []string
	src := "v"
	if typ == nil {
		src = "in.A"
	} else if pos == "payload" {
		src = "in." + typ.field
	} else if typ.a == "nil" {
		setup = append(setup, fmt.Sprintf("var v %s", typ.goType))
	} else {
		setup = append(setup, fmt.Sprintf("var v %s = %s", typ.goType, typ.a))
	}
	var e string
	switch pos {
	case "local", "payload":
		setup = append(setup, fmt.Sprintf("var e any = %s", src))
		e = "e"
	case "field":
		setup = append(setup, fmt.Sprintf("h := MHolder{A: %s}", src))
		e = "h.A"
	case "map":
		setup = append(setup, fmt.Sprintf("m := map[string]any{\"k\": %s}", src))
		e = `m["k"]`
	case "slice":
		setup = append(setup, fmt.Sprintf("xs := []any{%s}", src))
		e = "xs[0]"
	}
	w := &opWriter{}
	w.op("eq_nil", fmt.Sprintf("r = %s == nil", e))
	for _, s := range matrixSamples {
		w.op("eq_"+s.name, fmt.Sprintf("r = %s == %s", e, s.expr))
	}
	w.op("eq_self", fmt.Sprintf("var e2 any = %s", src), fmt.Sprintf("r = %s == e2", e))
	if typ != nil && typ.other != "" {
		w.op("eq_other", fmt.Sprintf("var e3 any = in.%s", typ.other), fmt.Sprintf("r = %s == e3", e))
	}
	sw := []string{fmt.Sprintf("switch %s {", e)}
	for _, s := range matrixSamples {
		sw = append(sw, fmt.Sprintf("case %s:", s.expr), fmt.Sprintf("\tr = %q", s.name))
	}
	sw = append(sw, "case nil:", "\tr = \"nil\"", "default:", "\tr = \"default\"", "}")
	w.op("switch", sw...)
	ts := []string{fmt.Sprintf("switch %s.(type) {", e)}
	for _, target := range matrixTargets {
		ts = append(ts, fmt.Sprintf("case %s:", target.goType), fmt.Sprintf("\tr = %q", target.name))
	}
	ts = append(ts, "case nil:", "\tr = \"nil\"", "default:", "\tr = \"default\"", "}")
	w.op("typeswitch", ts...)
	for _, target := range matrixTargets {
		w.op("ok_"+target.name, fmt.Sprintf("_, ok := %s.(%s)", e, target.goType), "r = ok")
	}
	if typ != nil {
		check := "len(o)"
		switch {
		case typ.other != "":
			check = "o == " + typ.a
		case typ.comparable:
			check = "o == " + typ.a
		}
		w.op("assert_own", fmt.Sprintf("o := %s.(%s)", e, typ.goType), "r = "+check)
	}
	name := "M_json_payload"
	if typ != nil {
		name = fmt.Sprintf("M_any_%s_%s", typ.id, pos)
	}
	return matrixFunc{name: name, ops: w.ops, body: funcBody(name, strings.Join(setup, "\n\t"), w)}
}

func funcBody(name, setup string, w *opWriter) string {
	var b strings.Builder
	fmt.Fprintf(&b, "func %s(ctx workflow.Context, in MIn) (MOut, error) {\n", name)
	if setup != "" {
		fmt.Fprintf(&b, "\t%s\n", setup)
	}
	b.WriteString("\tvar r any\n\tswitch in.Op {\n")
	b.WriteString(w.buf.String())
	b.WriteString("\t}\n\treturn MOut{R: r}, nil\n}\n")
	return b.String()
}

func matrixFuncs() []matrixFunc {
	var funcs []matrixFunc
	for _, typ := range matrixTypes {
		for _, pos := range []string{"local", "field", "map", "payload"} {
			funcs = append(funcs, typedFunc(typ, pos))
		}
	}
	for i := range matrixTypes {
		for _, pos := range []string{"local", "field", "map", "slice", "payload"} {
			funcs = append(funcs, boxedFunc(&matrixTypes[i], pos))
		}
	}
	jsonFunc := boxedFunc(nil, "local")
	jsonFunc.inputs = matrixJSONValues
	return append(funcs, jsonFunc)
}

func renderMatrixSource() []byte {
	var b bytes.Buffer
	b.WriteString(`// Code generated by internal/bizprobe/matrix/gen_test.go; DO NOT EDIT.

// Package matrix 是语言语义差分门禁的表达式矩阵：值的类型 × 运算 × 位置。每个函数是一个 Workflow，运算由输入的 Op 选择。
package matrix

import (
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type Status string

type Prio int

type Tags []string

type MItem struct {
	Name string
	Qty  int
}

type MHolder struct {
`)
	for _, typ := range matrixTypes {
		fmt.Fprintf(&b, "\t%s %s\n", typ.field, typ.goType)
	}
	b.WriteString("\tA any\n}\n\ntype MIn struct {\n\tOp string\n")
	for _, typ := range matrixTypes {
		fmt.Fprintf(&b, "\t%s %s\n", typ.field, typ.goType)
	}
	b.WriteString("\tQ *MItem\n\tQI *int\n\tA any\n}\n\ntype MOut struct {\n\tR any\n}\n\n")
	funcs := matrixFuncs()
	b.WriteString("// Func 是矩阵的一个函数：Ops 是它的全部运算，Inputs 是 A 字段的取值（为空时用 Payload 的默认值）。\ntype Func struct {\n\tName   string\n\tFn     func(workflow.Context, MIn) (MOut, error)\n\tOps    []string\n\tInputs []string\n}\n\n")
	fmt.Fprintf(&b, "// Payload 是全部函数共用的输入；%%s 处是 A 字段的 JSON。\nconst Payload = %q\n\n", matrixPayload("%s"))
	b.WriteString("var Funcs = []Func{\n")
	for _, f := range funcs {
		fmt.Fprintf(&b, "\t{Name: %q, Fn: %s, Ops: %#v", f.name, f.name, f.ops)
		if len(f.inputs) > 0 {
			fmt.Fprintf(&b, ", Inputs: %#v", f.inputs)
		}
		b.WriteString("},\n")
	}
	b.WriteString("}\n")
	for _, f := range funcs {
		b.WriteString("\n" + f.body)
	}
	formatted, err := format.Source(b.Bytes())
	if err != nil {
		panic(fmt.Sprintf("format matrix source: %v\n%s", err, b.String()))
	}
	return formatted
}

// TestMatrixSourceUpToDate：提交的 matrix/matrix.go 与生成规则一致。
func TestMatrixSourceUpToDate(t *testing.T) {
	t.Parallel()
	want := renderMatrixSource()
	if *updateSource {
		if err := os.WriteFile(matrixFile, want, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	got, err := os.ReadFile(matrixFile)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("%s 与生成规则不一致；运行 go test ./internal/bizprobe/matrix -run TestMatrixSourceUpToDate -update-source", matrixFile)
	}
}
