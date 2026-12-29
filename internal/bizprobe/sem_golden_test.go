package bizprobe

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/program"
)

// Program golden：语料库每个 Workflow 函数的生成产物（WorkflowConfig）与内容版本存在 testdata/golden。生成器输出的
// 任何字节变化都会产生新的内容版本，影响已部署版本的升级判定，所以这里逐字节比较：确有意改动时运行
// go test ./internal/bizprobe -run TestProgramGolden -update-golden，并在提交说明里写明原因。跨版本重放的录制
// （sem_replay_test.go）冻结了录制时的 Program，不读 golden，更新 golden 不影响它。

const goldenDir = "testdata/golden"

var updateGolden = flag.Bool("update-golden", false, "rewrite testdata/golden from the current generator")

// diagnosticPosition 是诊断开头的 file:line:col：golden 只保留诊断消息，源码挪动行不影响它。
var diagnosticPosition = regexp.MustCompile(`(?m)^[^\s:]+\.go:\d+:\d+: `)

// corpusWorkflows 返回本包非测试源码里全部导出的 Workflow 函数名（第一个参数是 workflow.Context 的顶层函数），按名字排序。
func corpusWorkflows(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range parsed.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || !fn.Name.IsExported() || len(fn.Type.Params.List) == 0 {
				continue
			}
			if sel, ok := fn.Type.Params.List[0].Type.(*ast.SelectorExpr); ok && sel.Sel.Name == "Context" {
				if pkg, ok := sel.X.(*ast.Ident); ok && pkg.Name == "workflow" {
					names = append(names, fn.Name.Name)
				}
			}
		}
	}
	sort.Strings(names)
	return names
}

// goldenProgram 返回 name 的生成产物（缩进的 WorkflowConfig JSON）与内容版本，golden 文件名的扩展名是 .json。
// 生成器拒绝的函数，产物是诊断文本，扩展名是 .txt，内容版本记为 "-"：拒绝变成接受同样要显式确认。
func goldenProgram(t *testing.T, name string) (encoded []byte, version, ext string) {
	t.Helper()
	result, err := generate(t, name)
	if err != nil {
		return []byte(diagnosticPosition.ReplaceAllString(err.Error(), "") + "\n"), "-", ".txt"
	}
	encoded, err = json.MarshalIndent(result.Workflow, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	version, err = program.WorkflowConfigVersion(result.Workflow)
	if err != nil {
		t.Fatal(err)
	}
	return append(encoded, '\n'), version, ".json"
}

// TestProgramGolden：语料库每个 Workflow 函数的生成产物与内容版本逐字节等于 golden。
func TestProgramGolden(t *testing.T) {
	t.Parallel()
	names := corpusWorkflows(t)
	// 先并行生成进 genCache，下面按顺序核对。
	t.Run("generate", func(t *testing.T) {
		for _, name := range names {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				_, _ = generate(t, name)
			})
		}
	})
	var versions bytes.Buffer
	for _, name := range names {
		encoded, version, ext := goldenProgram(t, name)
		fmt.Fprintf(&versions, "%s %s\n", name, version)
		path := filepath.Join(goldenDir, name+ext)
		if *updateGolden {
			if err := os.MkdirAll(goldenDir, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, encoded, 0o644); err != nil {
				t.Fatal(err)
			}
			continue
		}
		want, err := os.ReadFile(path)
		if err != nil {
			t.Errorf("%s: 没有 golden（%v）；新增的 Workflow 函数运行 -update-golden 生成", name, err)
			continue
		}
		if !bytes.Equal(encoded, want) {
			t.Errorf("%s: 生成产物与 golden 不同（内容版本 %s）：生成器输出变化会改变已部署源码的内容版本", name, version)
		}
	}
	versionsPath := filepath.Join(goldenDir, "versions.txt")
	if *updateGolden {
		if err := os.WriteFile(versionsPath, versions.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(versionsPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(versions.Bytes(), want) {
		t.Errorf("内容版本与 %s 不同（函数增删或生成产物变化）", versionsPath)
	}
	// golden 目录里没有对应函数的文件说明函数被删除，golden 要一起删除。
	files, _ := filepath.Glob(filepath.Join(goldenDir, "*"))
	known := map[string]bool{"versions.txt": true}
	for _, name := range names {
		_, _, ext := goldenProgram(t, name)
		known[name+ext] = true
	}
	for _, file := range files {
		if !known[filepath.Base(file)] {
			t.Errorf("%s 没有对应的 Workflow 函数，删除它", file)
		}
	}
}
