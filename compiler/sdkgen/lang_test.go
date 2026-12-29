package sdkgen

import (
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/program"
)

const langSource = `package flows

import (
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type Status string

type Input struct {
	N int
	S Status
	P *int
	M map[Status]int
}

func Flow(ctx workflow.Context, in Input) (int, error) {
	var a any = in.S
	var b any = "x"
	var xs []int = nil
	if a == b || in.P == nil || xs == nil {
		in.N++
	}
	switch v := in.N; a {
	case "x":
		in.N += v
	}
	f := float64(in.N)
	_ = f
	return int(time.Duration(in.N)), nil
}
`

func generateLang(t *testing.T, src, lang string) (Result, error) {
	t.Helper()
	return GenerateFromSource([]byte(src), Options{WorkflowType: "t", FuncName: "Flow", Filename: "flow.go", Lang: lang})
}

// v1 的输出保留值语义补偿与具名类型擦除，v2 全部删除。
func TestGenerateLangV2DropsValueSemanticsCompensation(t *testing.T) {
	t.Parallel()
	// float64(...) 在 v1 被生成期拒绝；其余比较与 nil 改写在 v1 生效。
	v1Source := strings.Replace(langSource, "f := float64(in.N)\n\t_ = f\n", "", 1)
	v1, err := generateLang(t, v1Source, "")
	if err != nil {
		t.Fatal(err)
	}
	v1Program := string(v1.ProgramJSON)
	for _, want := range []string{"Equal", "IsNil", "wflang/v1"} {
		if !strings.Contains(v1Program, want) {
			t.Errorf("v1 产物缺少 %q", want)
		}
	}
	if _, ok := v1.Workflow.Program.Types["flows.Status"]; ok {
		t.Error("v1 的类型表保留了 flows.Status")
	}
	if v1.Workflow.Program.Lang != program.WLangLanguageV1 {
		t.Errorf("v1 lang = %q", v1.Workflow.Program.Lang)
	}

	v2, err := generateLang(t, langSource, program.WLangLanguageV2)
	if err != nil {
		t.Fatal(err)
	}
	v2Program := string(v2.ProgramJSON)
	for _, unwanted := range []string{`"Equal"`, `"IsNil"`, `"SamePointer"`, `"TypeAssert`, "zzTag", "zzNil", `"if true"`} {
		if strings.Contains(v2Program, unwanted) {
			t.Errorf("v2 产物仍含补偿 %q", unwanted)
		}
	}
	if v2.Workflow.Program.Lang != program.WLangLanguageV2 {
		t.Errorf("v2 lang = %q", v2.Workflow.Program.Lang)
	}
	if descriptor, ok := v2.Workflow.Program.Types["flows.Status"]; !ok || descriptor.Underlying != "string" {
		t.Errorf("v2 类型表缺少具名类型 flows.Status: %#v", v2.Workflow.Program.Types)
	}
	if err := v2.Workflow.Program.ValidateArtifact(); err != nil {
		t.Errorf("v2 产物校验: %v", err)
	}
}

func TestGenerateRejectsUnknownLang(t *testing.T) {
	t.Parallel()
	if _, err := generateLang(t, langSource, "wflang/v3"); err == nil || !strings.Contains(err.Error(), "wflang/v3") {
		t.Fatalf("err = %v", err)
	}
}

// v1 拒绝的转换在 v2 由 go2wlang 的 num.convert 执行；v1 的拒绝名单冻结。
func TestGenerateConversionRejectionIsV1Only(t *testing.T) {
	t.Parallel()
	src := `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

func Flow(ctx workflow.Context, in map[string]any) (float64, error) {
	n := 3
	return float64(n), nil
}
`
	if _, err := generateLang(t, src, ""); err == nil || !strings.Contains(err.Error(), "float64") {
		t.Fatalf("v1 应拒绝 float64(n): %v", err)
	}
	v2, err := generateLang(t, src, program.WLangLanguageV2)
	if err != nil {
		t.Fatalf("v2: %v", err)
	}
	if !strings.Contains(string(v2.ProgramJSON), "num.convert") {
		t.Errorf("v2 产物没有 num.convert:\n%s", v2.ProgramJSON)
	}
}

// 取址的拒绝在 v2 查能力表：名单与表一致时仍拒绝，错误带 file:line。
func TestGenerateAddressOfRejectionUsesCapabilityTableAtV2(t *testing.T) {
	t.Parallel()
	src := `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

func Flow(ctx workflow.Context, in map[string]any) error {
	a := 1
	p := &a
	_ = p
	return nil
}
`
	for _, lang := range []string{"", program.WLangLanguageV2} {
		_, err := generateLang(t, src, lang)
		if err == nil || !strings.Contains(err.Error(), "flow.go:7") {
			t.Errorf("lang %q: err = %v", lang, err)
		}
	}
}

// v2 的类型表带上所有被引用的具名类型：字段、指针、slice、map 值里的具名类型各有描述符。
func TestGenerateV2DescriptorsIncludeReferencedNamedTypes(t *testing.T) {
	t.Parallel()
	src := `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

type Status string
type Tags []string

type Input struct {
	A *Status
	B []Status
	C map[string]Status
	D Tags
	E int
	F uint
}

func Flow(ctx workflow.Context, in Input) error { return nil }
`
	result, err := generateLang(t, src, program.WLangLanguageV2)
	if err != nil {
		t.Fatal(err)
	}
	types := result.Workflow.Program.Types
	for _, id := range []string{"flows.Status", "flows.Tags", "*flows.Status", "[]flows.Status", "map[string]flows.Status"} {
		if _, ok := types[id]; !ok {
			t.Errorf("v2 类型表缺少 %q", id)
		}
	}
	fields := map[string]string{}
	for _, field := range types["flows.Input"].Fields {
		fields[field.GoName] = field.TypeID
	}
	if fields["E"] != "int" || fields["F"] != "uint" {
		t.Errorf("int/uint 字段的类型 ID = %q/%q", fields["E"], fields["F"])
	}
}

// map[string]int 与 map[Status]int 的 descriptor ID：ID 由 go2wlang 生成。v1 的 ID 冻结（已部署 Program 的指纹含它；
// Tenuto 的 v1 生成器还把具名键擦成 string，两者共用 map[string]int64）；v2 把键写进 ID，两者各有描述符。
func TestGenerateMapDescriptorIDsAcrossLevels(t *testing.T) {
	t.Parallel()
	src := `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

type Status string

type Input struct {
	Plain map[string]int
	Named map[Status]int
}

func Flow(ctx workflow.Context, in Input) error { return nil }
`
	fieldIDs := func(lang string) (plain, named string, types map[string]program.WLangTypeDescriptor) {
		t.Helper()
		result, err := generateLang(t, src, lang)
		if err != nil {
			t.Fatal(lang, err)
		}
		for _, field := range result.Workflow.Program.Types["flows.Input"].Fields {
			switch field.GoName {
			case "Plain":
				plain = field.TypeID
			case "Named":
				named = field.TypeID
			}
		}
		return plain, named, result.Workflow.Program.Types
	}
	for _, lang := range []string{"", program.WLangLanguageV1} {
		plain, named, types := fieldIDs(lang)
		if plain != "map[string]int64" || named != "map[string]int64" {
			t.Errorf("v1(%q) 的 map descriptor ID 变了：Plain=%q Named=%q，冻结值是 map[string]int64", lang, plain, named)
		}
		if _, ok := types["map[string]int64"]; !ok {
			t.Errorf("v1(%q) 类型表缺少 map[string]int64", lang)
		}
	}
	plain, named, types := fieldIDs(program.WLangLanguageV2)
	if plain != "map[string]int" || named != "map[flows.Status]int" || plain == named {
		t.Fatalf("v2 的 map descriptor ID：Plain=%q Named=%q", plain, named)
	}
	if got := types[named]; got.Key != "flows.Status" || got.Elem != "int" {
		t.Errorf("v2 的 %s 描述符 = %#v", named, got)
	}
	if got := types[plain]; got.Key != "string" || got.Elem != "int" {
		t.Errorf("v2 的 %s 描述符 = %#v", plain, got)
	}
}
