package sdkgen_test

import (
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
)

// setupBridgeFixture 把 childbridge 夹具复制到模块内的临时目录，再写入 files（IMPORTBASE 换成临时目录的 import path）。
func setupBridgeFixture(t *testing.T, files map[string]string) (dir, importBase string) {
	t.Helper()
	dir = copyFixture(t, "childbridge")
	moduleRoot, modulePath := moduleRootAndPath(t)
	importBase = modulePath + "/" + filepath.ToSlash(mustRel(t, moduleRoot, dir))
	for name, content := range files {
		content = strings.ReplaceAll(content, "IMPORTBASE", importBase)
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir, importBase
}

func scanWriteGenerate(t *testing.T, dir string) (sdkgen.PackageResult, error) {
	t.Helper()
	plan, err := sdkgen.Scan(dir)
	if err != nil {
		return sdkgen.PackageResult{}, err
	}
	for _, bridge := range plan.Bridges {
		if err := os.WriteFile(bridge.Path, bridge.Content, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return sdkgen.Generate(plan)
}

func vetPackage(dir string) (string, error) {
	cmd := exec.Command("go", "vet", ".")
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// v1.0.0 写法的 Workflow，输入输出类型来自目录名与包名不同的包（go-dto/ 里的 package dto）：
// 生成的子 Workflow 桥按真实包名导入它，包仍能编译。
func TestBridgeImportsPackageWhoseNameDiffersFromDir(t *testing.T) {
	t.Parallel()
	dir, _ := setupBridgeFixture(t, map[string]string{
		"go-dto/dto.go": `package dto

type In struct {
	ID string ` + "`json:\"id\"`" + `
}

type Out struct {
	R string ` + "`json:\"r\"`" + `
}
`,
		"wfdto/workflow.go": `package wfdto

import (
	"IMPORTBASE/go-dto"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// @Workflow(type="wf-dto")
func WfDto(ctx workflow.Context, in dto.In) (dto.Out, error) {
	return dto.Out{R: in.ID}, nil
}
`,
	})
	pkg := filepath.Join(dir, "wfdto")
	if _, err := scanWriteGenerate(t, pkg); err != nil {
		t.Fatalf("generate: %v", err)
	}
	if out, err := vetPackage(pkg); err != nil {
		bridge, _ := os.ReadFile(filepath.Join(pkg, "zz_wfdto_contract_gen.go"))
		t.Fatalf("package no longer compiles after generation: %v\n%s\n--- bridge\n%s", err, out, bridge)
	}
}

// 包里已有与桥同名的函数（v1.2 之前的 helper）：不生成这个桥、给出警告，包仍能编译。
func TestChildBridgeSkippedWhenNameAlreadyDeclared(t *testing.T) {
	t.Parallel()
	dir, _ := setupBridgeFixture(t, map[string]string{
		"coll/workflow.go": `package coll

import (
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type In struct {
	ID string ` + "`json:\"id\"`" + `
}

type Out struct {
	R string ` + "`json:\"r\"`" + `
}

// @Workflow(type="pay")
func Pay(ctx workflow.Context, in In) (Out, error) {
	return Out{R: in.ID}, nil
}

// ExecutePayChild is the user's own pre-existing helper (v1.0.0 code).
func ExecutePayChild(ctx workflow.Context, in In) (Out, error) {
	var out Out
	err := workflow.ExecuteChildWorkflow(ctx, "pay", in).Get(ctx, &out)
	return out, err
}
`,
	})
	pkg := filepath.Join(dir, "coll")
	plan, err := sdkgen.Scan(pkg)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if len(plan.Warnings) != 1 || !strings.Contains(plan.Warnings[0], "ExecutePayChild") {
		t.Fatalf("warnings = %q, want one naming ExecutePayChild", plan.Warnings)
	}
	if _, err := scanWriteGenerate(t, pkg); err != nil {
		t.Fatalf("generate: %v", err)
	}
	if bridge, err := os.ReadFile(filepath.Join(pkg, "zz_coll_contract_gen.go")); err == nil && strings.Contains(string(bridge), "func ExecutePayChild") {
		t.Fatalf("bridge must not redeclare ExecutePayChild:\n%s", bridge)
	}
	if out, err := vetPackage(pkg); err != nil {
		t.Fatalf("package no longer compiles after generation: %v\n%s", err, out)
	}
}

// 子 Workflow 包的目录名与包名不同，调用方不写别名导入：桥调用照常改写成 ExecuteChildWorkflow。
func TestChildBridgeCallerImportsPackageWhoseNameDiffersFromDir(t *testing.T) {
	t.Parallel()
	dir, _ := setupBridgeFixture(t, map[string]string{
		"go-transfer/workflow.go": `package transfer

import (
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type In struct {
	ID string ` + "`json:\"id\"`" + `
}

type Out struct {
	R string ` + "`json:\"r\"`" + `
}

// @Workflow(type="xfer")
func Xfer(ctx workflow.Context, in In) (Out, error) {
	return Out{R: in.ID}, nil
}
`,
		"caller/workflow.go": `package caller

import (
	"IMPORTBASE/go-transfer"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type In struct {
	ID string ` + "`json:\"id\"`" + `
}

type Out struct {
	R string ` + "`json:\"r\"`" + `
}

// @Workflow(type="caller")
func Caller(ctx workflow.Context, in In) (Out, error) {
	out, err := transfer.ExecuteXferChild(ctx, transfer.In{ID: in.ID})
	if err != nil {
		return Out{}, err
	}
	return Out{R: out.R}, nil
}
`,
	})
	if _, err := scanWriteGenerate(t, filepath.Join(dir, "go-transfer")); err != nil {
		t.Fatalf("generate child: %v", err)
	}
	result, err := scanWriteGenerate(t, filepath.Join(dir, "caller"))
	if err != nil {
		t.Fatalf("generate caller: %v", err)
	}
	programJSON := string(mustMarshal(t, result.Workflow.Program))
	if !strings.Contains(programJSON, `"ExecuteChildWorkflow"`) {
		t.Fatalf("bridge call not rewritten to ExecuteChildWorkflow\n%s", programJSON)
	}
}

// 子 Workflow 的输入输出类型在没有契约的 dto 包里，调用方导入 dto 与子 Workflow 包并调用桥。
func TestChildBridgeTypesFromPlainDtoPackage(t *testing.T) {
	t.Parallel()
	dir, _ := setupBridgeFixture(t, map[string]string{
		"dto/dto.go": `package dto

type In struct {
	ID string ` + "`json:\"id\"`" + `
}

type Out struct {
	R string ` + "`json:\"r\"`" + `
}
`,
		"xfer/workflow.go": `package xfer

import (
	"IMPORTBASE/dto"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// @Workflow(type="xfer")
func Xfer(ctx workflow.Context, in dto.In) (dto.Out, error) {
	return dto.Out{R: in.ID}, nil
}
`,
		"caller/workflow.go": `package caller

import (
	"IMPORTBASE/dto"
	"IMPORTBASE/xfer"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// @Workflow(type="caller")
func Caller(ctx workflow.Context, in dto.In) (dto.Out, error) {
	out, err := xfer.ExecuteXferChild(ctx, dto.In{ID: in.ID})
	if err != nil {
		return dto.Out{}, err
	}
	return dto.Out{R: out.R}, nil
}
`,
	})
	if _, err := scanWriteGenerate(t, filepath.Join(dir, "xfer")); err != nil {
		t.Fatalf("generate child: %v", err)
	}
	if out, err := vetPackage(filepath.Join(dir, "xfer")); err != nil {
		t.Fatalf("child does not compile: %v\n%s", err, out)
	}
	result, err := scanWriteGenerate(t, filepath.Join(dir, "caller"))
	if err != nil {
		t.Fatalf("generate caller: %v", err)
	}
	if !strings.Contains(string(mustMarshal(t, result.Workflow.Program)), `"ExecuteChildWorkflow"`) {
		t.Fatal("not rewritten")
	}
}

// 包里有 @Activity，Workflow 的输入来自用户自己名为 activity 的包：桥文件给 SDK 的 activity 换一个导入名。
func TestBridgeAliasesSDKImportOnNameClash(t *testing.T) {
	t.Parallel()
	dir, _ := setupBridgeFixture(t, map[string]string{
		"activity/types.go": `package activity

type Req struct {
	ID string ` + "`json:\"id\"`" + `
}
`,
		"clash/workflow.go": `package clash

import (
	"context"
	"time"

	"IMPORTBASE/activity"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type NoteIn struct {
	ID string ` + "`json:\"id\"`" + `
}

type NoteOut struct {
	OK bool ` + "`json:\"ok\"`" + `
}

type Out struct {
	R string ` + "`json:\"r\"`" + `
}

// @Activity(type="note")
func Note(ctx context.Context, in NoteIn) (NoteOut, error) { return NoteOut{OK: true}, nil }

// @Workflow(type="clash")
func Clash(ctx workflow.Context, in activity.Req) (Out, error) {
	if _, err := CallNote(ctx, NoteIn{ID: in.ID}, workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second}); err != nil {
		return Out{}, err
	}
	return Out{R: in.ID}, nil
}
`,
	})
	pkg := filepath.Join(dir, "clash")
	if _, err := scanWriteGenerate(t, pkg); err != nil {
		t.Fatalf("generate: %v", err)
	}
	if out, err := vetPackage(pkg); err != nil {
		bridge, _ := os.ReadFile(filepath.Join(pkg, "zz_clash_contract_gen.go"))
		t.Fatalf("package no longer compiles after generation: %v\n%s\n--- bridge\n%s", err, out, bridge)
	}
}

// map 签名的子 Workflow 桥：调用方改写、执行、子 Workflow 失败时父 Workflow 失败。
func TestChildBridgeMapSignature(t *testing.T) {
	t.Parallel()
	dir, _ := setupBridgeFixture(t, map[string]string{
		"mp/workflow.go": `package mp

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

// @Workflow(type="mp")
func Mp(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	return in, nil
}
`,
		"caller/workflow.go": `package caller

import (
	"IMPORTBASE/mp"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// @Workflow(type="caller")
func Caller(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	m, err := mp.ExecuteMpChild(ctx, map[string]any{"k": "v"})
	if err != nil {
		return nil, err
	}
	return map[string]any{"m": m["k"]}, nil
}
`,
	})
	if _, err := scanWriteGenerate(t, filepath.Join(dir, "mp")); err != nil {
		t.Fatalf("generate mp: %v", err)
	}
	result, err := scanWriteGenerate(t, filepath.Join(dir, "caller"))
	if err != nil {
		t.Fatalf("generate caller: %v", err)
	}
	if out, err := vetPackage(filepath.Join(dir, "caller")); err != nil {
		t.Fatalf("caller does not compile: %v\n%s", err, out)
	}
	events := []historypkg.Event{historypkg.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0)}
	events[0].ID = 1
	commands := executeChildFixture(t, result.Workflow, events)
	if len(commands) != 1 || commands[0].WorkflowType != "mp" || commands[0].Input["k"] != "v" {
		t.Fatalf("commands = %+v", commands)
	}
	events = appendChildOutcome(appendChildStarts(events, commands), commands[0].ChildID, map[string]any{"k": "back"})
	done := executeChildFixture(t, result.Workflow, events)
	if len(done) != 1 || done[0].Output["m"] != "back" {
		t.Fatalf("done = %+v", done)
	}
	failed := appendChildOutcome(appendChildStarts(events[:1], commands), commands[0].ChildID, nil)
	if done := executeChildFixture(t, result.Workflow, failed); len(done) != 1 || done[0].Type != historypkg.CmdFailWorkflow {
		t.Fatalf("child failure should fail caller: %+v", done)
	}
	if !strings.Contains(string(mustMarshal(t, result.Workflow.Program)), `"ExecuteChildWorkflow"`) {
		t.Fatal("not rewritten")
	}
}

// 子 Workflow 的输出类型来自调用方没有导入的包：报错写出类型的原文与包路径。
func TestChildBridgeTypeFromUnimportedPackageError(t *testing.T) {
	t.Parallel()
	dir, importBase := setupBridgeFixture(t, map[string]string{
		"go-dto/dto.go": `package dto

type In struct {
	ID string ` + "`json:\"id\"`" + `
}

type Out struct {
	R string ` + "`json:\"r\"`" + `
}
`,
		"xfer/workflow.go": `package xfer

import (
	"IMPORTBASE/go-dto"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

func NewIn(id string) dto.In { return dto.In{ID: id} }

// @Workflow(type="xfer")
func Xfer(ctx workflow.Context, in dto.In) (dto.Out, error) {
	return dto.Out{R: in.ID}, nil
}
`,
		"caller/workflow.go": `package caller

import (
	"IMPORTBASE/xfer"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// @Workflow(type="caller")
func Caller(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	out, err := xfer.ExecuteXferChild(ctx, xfer.NewIn("a"))
	if err != nil {
		return nil, err
	}
	return map[string]any{"r": out.R}, nil
}
`,
	})
	if _, err := scanWriteGenerate(t, filepath.Join(dir, "xfer")); err != nil {
		t.Fatalf("generate child: %v", err)
	}
	_, err := scanWriteGenerate(t, filepath.Join(dir, "caller"))
	if err == nil || !strings.Contains(err.Error(), "类型 dto.Out 来自 "+importBase+"/go-dto") {
		t.Fatalf("err = %v, want diagnostic naming dto.Out and its package", err)
	}
}

// bridgeCase 是桥兼容性不变量的一个组合：子 Workflow 包 xfer（目录可能叫 go-xfer）声明 @Workflow，输入输出类型
// 在 xfer 自己里或在另一个包（包名可能是 dto/activity/workflow/context，目录名可能与包名不同）里；xfer 可能
// 还有一个 @Activity、可能已经有自己的 ExecuteXferChild；调用方用别名或不用别名导入这些包。
type bridgeCase struct {
	childDir   string
	typesInDto bool
	dtoName    string
	dtoDir     string
	aliasChild bool
	aliasDto   bool
	activity   bool
	collision  bool
}

func (c bridgeCase) String() string {
	return fmt.Sprintf("child=%s/dto=%v:%s/%s/aliasChild=%v/aliasDto=%v/activity=%v/collision=%v",
		c.childDir, c.typesInDto, c.dtoName, c.dtoDir, c.aliasChild, c.aliasDto, c.activity, c.collision)
}

// allBridgeCases 枚举全部组合。
func allBridgeCases() []bridgeCase {
	var cases []bridgeCase
	for _, childDir := range []string{"xfer", "go-xfer"} {
		for _, dto := range []string{"", "dto", "activity", "workflow", "context"} {
			for _, dtoMismatch := range []bool{false, true} {
				if dto == "" && dtoMismatch {
					continue
				}
				for _, aliasChild := range []bool{false, true} {
					for _, aliasDto := range []bool{false, true} {
						if dto == "" && aliasDto {
							continue
						}
						for _, activity := range []bool{false, true} {
							for _, collision := range []bool{false, true} {
								c := bridgeCase{childDir: childDir, typesInDto: dto != "", dtoName: dto, dtoDir: dto,
									aliasChild: aliasChild, aliasDto: aliasDto, activity: activity, collision: collision}
								if dtoMismatch {
									c.dtoDir = "go-" + dto + "/v2"
								}
								cases = append(cases, c)
							}
						}
					}
				}
			}
		}
	}
	return cases
}

// files 渲染这个组合的源码：子 Workflow 包、可选的类型包，以及两个调用方——caller 调用桥 ExecuteXferChild，
// callerv1 是 v1.0.0 的写法，直接调 workflow.ExecuteChildWorkflow。
func (c bridgeCase) files() map[string]string {
	files := map[string]string{}
	typeDecls := "type In struct {\n\tID string `json:\"id\"`\n}\n\ntype Out struct {\n\tR string `json:\"r\"`\n}\n"
	// 子 Workflow 包里的导入：类型包与 SDK workflow 或 std context 同名时类型包写别名。
	childWF, childDtoRef, childDtoImport := "workflow", "", ""
	if c.typesInDto {
		files[c.dtoDir+"/types.go"] = "package " + c.dtoName + "\n\n" + typeDecls
		childDtoRef = c.dtoName
		switch {
		case c.dtoName == "context" && c.activity:
			childDtoRef = "cdto"
			childDtoImport = "\tcdto \"IMPORTBASE/" + c.dtoDir + "\"\n"
		case c.dtoName == "workflow":
			// 生成器要求 SDK 以 workflow 导入（v1.0.0 起），名为 workflow 的用户包只能写别名。
			childDtoRef = "wdto"
			childDtoImport = "\twdto \"IMPORTBASE/" + c.dtoDir + "\"\n"
		default:
			childDtoImport = "\t\"IMPORTBASE/" + c.dtoDir + "\"\n"
		}
	}
	typeRef := func(ref, name string) string {
		if ref == "" {
			return name
		}
		return ref + "." + name
	}
	var child strings.Builder
	child.WriteString("package xfer\n\nimport (\n")
	if c.activity {
		child.WriteString("\t\"context\"\n")
	}
	child.WriteString(childDtoImport)
	child.WriteString("\t" + childWF + " \"github.com/donutnomad/tenuto/sdk/workflow\"\n)\n\n")
	if !c.typesInDto {
		child.WriteString(typeDecls + "\n")
	}
	in, out := typeRef(childDtoRef, "In"), typeRef(childDtoRef, "Out")
	if c.activity {
		child.WriteString("type NoteIn struct {\n\tID string `json:\"id\"`\n}\n\n")
		child.WriteString("// @Activity(type=\"xfer.note\")\nfunc Note(ctx context.Context, in NoteIn) (" + out + ", error) {\n\treturn " + out + "{R: in.ID}, nil\n}\n\n")
	}
	child.WriteString("// @Workflow(type=\"xfer\")\nfunc Xfer(ctx " + childWF + ".Context, in " + in + ") (" + out + ", error) {\n\treturn " + out + "{R: in.ID}, nil\n}\n")
	if c.collision {
		child.WriteString("\n// ExecuteXferChild 是用户自己的 helper。\nfunc ExecuteXferChild(ctx " + childWF + ".Context, in " + in + ") (" + out + ", error) {\n" +
			"\tvar out " + out + "\n\terr := " + childWF + ".ExecuteChildWorkflow(ctx, \"xfer\", in).Get(ctx, &out)\n\treturn out, err\n}\n")
	}
	files[c.childDir+"/workflow.go"] = child.String()

	// 调用方：caller 导入子 Workflow 包调用桥；callerv1 只在类型在子 Workflow 包里时导入它。名为 workflow 的
	// 类型包总写别名。
	childRef, dtoRef := "xfer", c.dtoName
	childImport := "\t\"IMPORTBASE/" + c.childDir + "\"\n"
	if c.aliasChild {
		childRef = "xf"
		childImport = "\txf \"IMPORTBASE/" + c.childDir + "\"\n"
	}
	dtoImport := ""
	if c.typesInDto {
		dtoImport = "\t\"IMPORTBASE/" + c.dtoDir + "\"\n"
		if c.aliasDto || c.dtoName == "workflow" {
			dtoRef = "d"
			dtoImport = "\td \"IMPORTBASE/" + c.dtoDir + "\"\n"
		}
	} else {
		dtoRef = childRef
	}
	header := func(pkg, imports string) string {
		return "package " + pkg + "\n\nimport (\n" + imports + "\tworkflow \"github.com/donutnomad/tenuto/sdk/workflow\"\n)\n\n" +
			"// @Workflow(type=\"" + pkg + "\")\nfunc Caller(ctx workflow.Context, in map[string]any) (map[string]any, error) {\n"
	}
	tail := "\tif err != nil {\n\t\treturn nil, err\n\t}\n\treturn map[string]any{\"r\": out.R}, nil\n}\n"
	callerIn := dtoRef + ".In{ID: \"a\"}"
	files["caller/workflow.go"] = header("caller", childImport+dtoImport) +
		"\tout, err := " + childRef + ".ExecuteXferChild(ctx, " + callerIn + ")\n" + tail
	v1Imports := dtoImport
	if !c.typesInDto {
		v1Imports = childImport
	}
	files["callerv1/workflow.go"] = header("callerv1", v1Imports) +
		"\tvar out " + dtoRef + ".Out\n\terr := workflow.ExecuteChildWorkflow(ctx, \"xfer\", " + callerIn + ").Get(ctx, &out)\n" + tail
	return files
}

// TestBridgeGenerationInvariant 验证桥生成的不变量：对任意合法的 v1.0.0 写法，生成后的代码能编译；子 Workflow
// 包已有同名声明时不生成桥并给出警告；调用桥的父 Workflow 与 v1.0.0 直接调 ExecuteChildWorkflow 的父 Workflow
// 翻译出相同的程序。组合按种子随机抽取（TENUTO_BRIDGE_SEED 复现），另加几个固定的难例；
// TENUTO_BRIDGE_ALL=1 跑全部组合。
func TestBridgeGenerationInvariant(t *testing.T) {
	seed := time.Now().UnixNano()
	if raw := os.Getenv("TENUTO_BRIDGE_SEED"); raw != "" {
		parsed, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		seed = parsed
	}
	t.Logf("TENUTO_BRIDGE_SEED=%d", seed)
	all := allBridgeCases()
	rand.New(rand.NewSource(seed)).Shuffle(len(all), func(i, j int) { all[i], all[j] = all[j], all[i] })
	cases := append([]bridgeCase{
		{childDir: "go-xfer", typesInDto: true, dtoName: "activity", dtoDir: "go-activity/v2", activity: true},
		{childDir: "go-xfer", typesInDto: true, dtoName: "workflow", dtoDir: "workflow", activity: true, collision: true},
		{childDir: "xfer", typesInDto: true, dtoName: "context", dtoDir: "go-context/v2", aliasChild: true, activity: true},
	}, all[:5]...)
	if os.Getenv("TENUTO_BRIDGE_ALL") != "" {
		cases = all
	}
	for _, c := range cases {
		t.Run(c.String(), func(t *testing.T) {
			t.Parallel()
			checkBridgeCase(t, c)
		})
	}
}

func checkBridgeCase(t *testing.T, c bridgeCase) {
	dir, _ := setupBridgeFixture(t, c.files())
	childPkg := filepath.Join(dir, filepath.FromSlash(c.childDir))
	plan, err := sdkgen.Scan(childPkg)
	if err != nil {
		t.Fatalf("scan child: %v", err)
	}
	if got := len(plan.Warnings); got != map[bool]int{false: 0, true: 1}[c.collision] {
		t.Fatalf("warnings = %q (collision=%v)", plan.Warnings, c.collision)
	}
	if _, err := scanWriteGenerate(t, childPkg); err != nil {
		t.Fatalf("generate child: %v", err)
	}
	v1, err := scanWriteGenerate(t, filepath.Join(dir, "callerv1"))
	if err != nil {
		t.Fatalf("generate v1.0.0 caller: %v", err)
	}
	packages := []string{"./" + c.childDir, "./callerv1"}
	if !c.collision {
		bridged, err := scanWriteGenerate(t, filepath.Join(dir, "caller"))
		if err != nil {
			t.Fatalf("generate bridge caller: %v", err)
		}
		want, got := string(mustMarshal(t, v1.Workflow.Program)), string(mustMarshal(t, bridged.Workflow.Program))
		if !strings.Contains(got, `"ExecuteChildWorkflow"`) || want != got {
			t.Fatalf("bridge caller program differs from v1.0.0 caller\nv1:     %s\nbridge: %s", want, got)
		}
		packages = append(packages, "./caller")
	}
	if c.typesInDto {
		packages = append(packages, "./"+c.dtoDir)
	}
	cmd := exec.Command("go", append([]string{"build"}, packages...)...)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		bridge, _ := os.ReadFile(filepath.Join(childPkg, "zz_xfer_contract_gen.go"))
		t.Fatalf("generated code does not compile: %v\n%s\n--- bridge\n%s", err, out, bridge)
	}
}
