package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// 生成一个包时会顺带写出它引用的契约包的 wl_gen.go：内容与那个包自己生成的相同，只用到它的 Activity 时，它的
// 子 Workflow 桥与 Workflow 变量也都在。
func TestGenerateKeepsImportedPackage(t *testing.T) {
	t.Parallel()
	dir := multiPackage(t)
	imported := filepath.Join(dir, "stock")
	if err := os.Mkdir(imported, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(imported, "stock.go"), `package stock

import (
	"context"
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type Item struct{ ID string }

// @Activity(type="stock.reserve")
func Reserve(_ context.Context, in Item) (Item, error) { return in, nil }

// @Workflow(type="stock.refill")
func Refill(ctx workflow.Context, in Item) (Item, error) {
	return CallReserve(ctx, in, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
}
`)
	writeFile(t, filepath.Join(dir, "create.go"), `package multi

import (
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen/testdata/`+filepath.Base(dir)+`/stock"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// @Workflow(type="multi.create")
func Create(ctx workflow.Context, in stock.Item) (stock.Item, error) {
	return stock.CallReserve(ctx, in, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
}
`)
	if out, err := generate(t, generateOptions{}, imported); err != nil {
		t.Fatalf("generate: %v\n%s", err, out)
	}
	generated := filepath.Join(imported, "wl_gen.go")
	want, err := os.ReadFile(generated)
	if err != nil {
		t.Fatal(err)
	}
	if out, err := generate(t, generateOptions{}, dir); err != nil {
		t.Fatalf("generate: %v\n%s", err, out)
	}
	if got, err := os.ReadFile(generated); err != nil || string(got) != string(want) {
		t.Fatalf("引用方生成之后，%s 变成（err = %v）:\n%s\nwant:\n%s", generated, err, got, want)
	}
}

// Workflow 代码用到另一个包的 Workflow Type 常量时，结果与生成顺序无关：只生成引用方，也得到那个包注解里当前的值。
// 常量经本包的其他文件或另一个包转手时相同，那个包的源码也在监听范围里。
func TestImportedWorkflowTypeConstant(t *testing.T) {
	t.Parallel()
	const flows = `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

// @Workflow(type="%s.create")
func Create(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	return in, nil
}
`
	for name, tc := range map[string]struct{ imports, use, own, names string }{
		"直接引用":    {imports: "flows", use: "flows.CreateWorkflowType"},
		"本包的常量":   {use: "createType", own: "package multi\n\nimport \"BASE/flows\"\n\nconst createType = flows.CreateWorkflowType\n"},
		"另一个包的常量": {imports: "names", use: "names.Create", names: "package names\n\nimport \"BASE/flows\"\n\nconst Create = flows.CreateWorkflowType\n"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := multiPackage(t)
			base := "github.com/donutnomad/tenuto/compiler/sdkgen/testdata/" + filepath.Base(dir)
			write := func(path, content string) {
				t.Helper()
				if content == "" {
					return
				}
				path = filepath.Join(dir, path)
				if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
					t.Fatal(err)
				}
				writeFile(t, path, strings.ReplaceAll(content, "BASE", base))
			}
			source := strings.Replace(multiUpdateSource, "return in, nil", "return nil, workflow.ContinueAsNew(ctx, "+tc.use+", in)", 1)
			if tc.imports != "" {
				source = strings.Replace(source, "import workflow", "import \"BASE/"+tc.imports+"\"\nimport workflow", 1)
			}
			write("update.go", source)
			write("types.go", tc.own)
			write("names/names.go", tc.names)
			for _, prefix := range []string{"first", "second"} {
				write("flows/create.go", fmt.Sprintf(flows, prefix))
				result, err := generatePackage(t.Context(), dir, generateOptions{stdout: io.Discard})
				if err != nil {
					t.Fatal(err)
				}
				program, err := json.Marshal(result.Workflow.Program)
				if err != nil {
					t.Fatal(err)
				}
				if !strings.Contains(string(program), `"`+prefix+`.create"`) {
					t.Fatalf("注解是 %s.create，program = %s", prefix, program)
				}
				if dirs := watchDirsOf(result); !slices.Contains(dirs, filepath.Join(dir, "flows")) {
					t.Fatalf("监听的目录里没有 flows: %v", dirs)
				}
			}
		})
	}
}
