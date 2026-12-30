package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/artifact"
	"github.com/donutnomad/tenuto/compiler/sdkgen"
)

const multiSource = `package multi

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

// @Workflow(type="multi.create")
func Create(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	return in, nil
}
`

const multiUpdateSource = `package multi

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

// @Workflow(type="multi.update")
func Update(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	return in, nil
}
`

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// outputFiles 返回 dir 里除手写源码之外的文件名。
func outputFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		if name := entry.Name(); !strings.HasSuffix(name, ".go") || sdkgen.IsGeneratedFileName(name) {
			names = append(names, name)
		}
	}
	return names
}

// multiPackage 在仓库内建一个 multi 包的空目录。
func multiPackage(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp(filepath.Join(repoRoot(t), "compiler", "sdkgen", "testdata"), "tmp-cli-multi-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// goCommand 在 dir 里运行 go 命令，失败时带输出终止用例。
func goCommand(t *testing.T, dir string, args ...string) {
	t.Helper()
	command := exec.CommandContext(t.Context(), "go", args...)
	command.Dir = dir
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("go %s: %v\n%s", strings.Join(args, " "), err, output)
	}
}

// expectDefinitions 在 dir 的包里运行测试：definitions 逐条读出的 Workflow Type 等于 want。
func expectDefinitions(t *testing.T, dir, definitions string, want ...string) {
	t.Helper()
	path := filepath.Join(dir, "definitions_test.go")
	writeFile(t, path, `package multi

import (
	"strings"
	"testing"

	tenuto "github.com/donutnomad/tenuto/sdk/registration"
)

func TestDefinitions(t *testing.T) {
	var types []string
	for _, definition := range append([]tenuto.Definition{}, `+definitions+`) {
		workflowType, _, err := definition.Load()
		if err != nil {
			t.Fatal(err)
		}
		types = append(types, workflowType)
	}
	if got := strings.Join(types, " "); got != "`+strings.Join(want, " ")+`" {
		t.Fatal(got)
	}
}
`)
	goCommand(t, dir, "test", ".")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
}

// 一个包只有 wl_gen.go 与 wl.gz 两个生成文件，增删、改名 @Workflow 只改变产物的内容。
func TestGenerateMultipleWorkflows(t *testing.T) {
	t.Parallel()
	dir := multiPackage(t)
	create, update := filepath.Join(dir, "create.go"), filepath.Join(dir, "update.go")
	packed := filepath.Join(dir, "wl.gz")
	// 作者为回放测试另存的旧版本：生成器没有记录过它。
	writeFile(t, filepath.Join(dir, "workflow.v1.json"), "saved")
	run := func(options generateOptions, want ...string) string {
		t.Helper()
		out, err := generate(t, options, dir)
		if err != nil {
			t.Fatalf("generate: %v\n%s", err, out)
		}
		if got := outputFiles(t, dir); !slices.Equal(got, []string{"wl.gz", "wl_gen.go", "workflow.v1.json"}) {
			t.Fatalf("文件 = %v", got)
		}
		workflows, err := artifact.LoadFile(packed)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, workflow := range workflows {
			got = append(got, workflow.Workflow.Type)
			if !strings.Contains(out, workflow.ContentVersion) {
				t.Fatalf("输出里没有 %s 的内容版本:\n%s", workflow.Workflow.Type, out)
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("产物里的 Workflow = %v，期望 %v", got, want)
		}
		return out
	}

	writeFile(t, create, multiSource)
	run(generateOptions{}, "multi.create")

	writeFile(t, update, multiUpdateSource)
	var submitted []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		submitted = append(submitted, r.URL.Path+" "+string(body))
	}))
	defer server.Close()
	out := run(generateOptions{url: server.URL, namespace: "default", publish: true}, "multi.create", "multi.update")
	for _, workflowType := range []string{"multi.create", "multi.update"} {
		if !strings.Contains(out, "output: "+dir+" "+workflowType+" (content version ") {
			t.Fatalf("缺少 %s 的 output 行:\n%s", workflowType, out)
		}
	}
	if len(submitted) != 2 || !strings.Contains(submitted[0], `"multi.create"`) || !strings.Contains(submitted[1], `"multi.update"`) {
		t.Fatalf("提交 = %v", submitted)
	}
	expectDefinitions(t, dir, "WorkflowDefinitions()...", "multi.create", "multi.update")

	// 任何一条失败时产物不变。
	before, err := os.ReadFile(packed)
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, create, strings.Replace(multiSource, "return in, nil", `return map[string]any{"changed": true}, nil`, 1))
	writeFile(t, update, strings.Replace(multiUpdateSource, "return in, nil", "go func() {}()\n\treturn in, nil", 1))
	if out, err := generate(t, generateOptions{}, dir); err == nil {
		t.Fatalf("期望生成失败:\n%s", out)
	}
	if after, err := os.ReadFile(packed); err != nil || !bytes.Equal(after, before) {
		t.Fatalf("生成失败后产物被改动: %v", err)
	}
	writeFile(t, create, multiSource)

	// 函数名只差大小写的两条 Workflow 可以放在一个包里。
	writeFile(t, update, strings.Replace(multiUpdateSource, "func Update(", "func CREATE(", 1))
	run(generateOptions{}, "multi.update", "multi.create")

	if err := os.Remove(update); err != nil {
		t.Fatal(err)
	}
	run(generateOptions{}, "multi.create")
	expectDefinitions(t, dir, "WorkflowDefinition()", "multi.create")
}

// 以前各种布局的生成文件与产物由新的两个文件取代。取代时生成失败，包仍带着上次的定义编译通过；包里自己声明了
// embed、registration 也不冲突。
func TestGenerateReplacesOldFiles(t *testing.T) {
	t.Parallel()
	const merged, separate = "zz_multi_contract_gen.go", "zz_multi_artifacts_gen.go"
	for name, tc := range map[string]struct {
		update bool
		// files 是以前的产物文件名，顺序与 Workflow 相同。
		files []string
		// separate 表示 Workflow 定义在单独的生成文件里。
		separate    bool
		definitions string
		types       []string
	}{
		"一条":     {files: []string{"workflow.json"}, definitions: "WorkflowDefinition()", types: []string{"multi.create"}},
		"一条压缩":   {files: []string{"workflow.json.gz"}, definitions: "WorkflowDefinition()", types: []string{"multi.create"}},
		"下划线开头":  {files: []string{"_wl.gz"}, definitions: "WorkflowDefinition()", types: []string{"multi.create"}},
		"两个生成文件": {files: []string{"workflow.json"}, separate: true, definitions: "WorkflowDefinition()", types: []string{"multi.create"}},
		"多条":     {update: true, files: []string{"workflow.Create.json", "workflow.Update.json"}, definitions: "WorkflowDefinitions()...", types: []string{"multi.create", "multi.update"}},
		"多条压缩":   {update: true, files: []string{"workflow.Create.json.gz", "workflow.Update.json.gz"}, definitions: "WorkflowDefinitions()...", types: []string{"multi.create", "multi.update"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := multiPackage(t)
			source := filepath.Join(dir, "create.go")
			own := multiSource + "\nvar embed, registration = 1, 2\n"
			writeFile(t, source, own)
			if tc.update {
				writeFile(t, filepath.Join(dir, "update.go"), multiUpdateSource)
			}
			if out, err := generate(t, generateOptions{}, dir); err != nil {
				t.Fatalf("generate: %v\n%s", err, out)
			}
			generated, packed := filepath.Join(dir, "wl_gen.go"), filepath.Join(dir, "wl.gz")
			want, err := os.ReadFile(generated)
			if err != nil {
				t.Fatal(err)
			}
			wantPacked, err := os.ReadFile(packed)
			if err != nil {
				t.Fatal(err)
			}

			// 换回以前的布局。
			data, err := gunzip(wantPacked)
			if err != nil {
				t.Fatal(err)
			}
			var workflows []json.RawMessage
			if err := json.Unmarshal(data, &workflows); err != nil {
				t.Fatal(err)
			}
			replace := []string{"//go:embed wl.gz", "//go:embed " + strings.Join(tc.files, "\n//go:embed ")}
			for i, file := range tc.files {
				if strings.HasSuffix(file, ".gz") {
					err = writeGzipIfChanged(filepath.Join(dir, file), workflows[i], io.Discard)
				} else {
					err = writeIfChanged(filepath.Join(dir, file), workflows[i], io.Discard)
				}
				if err != nil {
					t.Fatal(err)
				}
				field := `File: "wl.gz"`
				if tc.update {
					field += `, Type: "` + tc.types[i] + `"`
				}
				replace = append(replace, field, `File: "`+file+`"`)
			}
			old := strings.NewReplacer(replace...).Replace(string(want))
			if tc.separate {
				bridges, definition, found := strings.Cut(old, "// ======================== WorkflowDefinition ========================\n")
				const imports = "\tstdembed \"embed\"\n\n\ttenutoregistration \"github.com/donutnomad/tenuto/sdk/registration\"\n"
				if !found || !strings.Contains(bridges, imports) {
					t.Fatalf("生成文件不是预期的样子:\n%s", old)
				}
				old = strings.Replace(bridges, imports, "", 1)
				writeFile(t, filepath.Join(dir, separate), "// Code generated by tenuto-workflow-gen. DO NOT EDIT.\n\npackage multi\n\nimport (\n"+imports+")\n"+definition)
			}
			writeFile(t, filepath.Join(dir, merged), old)
			for _, path := range []string{generated, packed} {
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			}

			writeFile(t, source, strings.Replace(own, "return in, nil", "go func() {}()\n\treturn in, nil", 1))
			if out, err := generate(t, generateOptions{}, dir); err == nil {
				t.Fatalf("期望生成失败:\n%s", out)
			}
			writeFile(t, source, own)
			expectDefinitions(t, dir, tc.definitions, tc.types...)

			if out, err := generate(t, generateOptions{}, dir); err != nil {
				t.Fatalf("generate: %v\n%s", err, out)
			}
			if got := outputFiles(t, dir); !slices.Equal(got, []string{"wl.gz", "wl_gen.go"}) {
				t.Fatalf("文件 = %v", got)
			}
			for path, content := range map[string][]byte{generated: want, packed: wantPacked} {
				if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, content) {
					t.Fatalf("%s 与直接生成的不同: %v", path, err)
				}
			}
			expectDefinitions(t, dir, tc.definitions, tc.types...)
		})
	}
}

// TestWatchFollowsSharedPackageThatFailed 锁住 -watch：生成因共用函数包里的错误失败，改好那个包就重新生成，
// 首轮失败与监听期间失败都一样。
func TestWatchFollowsSharedPackageThatFailed(t *testing.T) {
	t.Parallel()
	root, err := os.MkdirTemp(filepath.Join(repoRoot(t), "compiler", "sdkgen", "testdata"), "tmp-cli-shared-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	flows, lib, late := filepath.Join(root, "flows"), filepath.Join(root, "lib"), filepath.Join(root, "late")
	for _, dir := range []string{flows, lib, late} {
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	base := "github.com/donutnomad/tenuto/compiler/sdkgen/testdata/" + filepath.Base(root)
	flow := func(pkg string) string {
		return "package flows\n\nimport (\n\t\"" + base + "/" + pkg + "\"\n\tworkflow \"github.com/donutnomad/tenuto/sdk/workflow\"\n)\n\n// @Workflow(type=\"watch.shared\")\nfunc Flow(ctx workflow.Context) (string, error) { return " + pkg + ".Name(), nil }\n"
	}
	broken := func(pkg string) string {
		return "package " + pkg + "\n\nvar name = \"x\"\n\nfunc Name() string { return name }\n"
	}
	fixed := func(pkg string) string {
		return "package " + pkg + "\n\nfunc Name() string { return \"" + pkg + "\" }\n"
	}
	writeFile(t, filepath.Join(flows, "flow.go"), flow("lib"))
	writeFile(t, filepath.Join(lib, "lib.go"), broken("lib"))
	writeFile(t, filepath.Join(late, "late.go"), broken("late"))

	result, err := generatePackage(t.Context(), flows, generateOptions{stdout: io.Discard})
	if err == nil {
		t.Fatal("broken shared package generated successfully")
	}
	ctx, cancel := context.WithCancel(t.Context())
	var output syncBuffer
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = watchAllDirs(ctx, []string{flows}, []sdkgen.PackageResult{result}, generateOptions{stdout: &output}, &output, 20*time.Millisecond)
	}()
	t.Cleanup(func() { cancel(); <-done })
	waitForOutput(t, &output, "watching", "watch 没有启动")

	writeFile(t, filepath.Join(lib, "lib.go"), fixed("lib"))
	waitForOutput(t, &output, "output: "+flows, "首轮失败的共用函数包改好后没有重新生成")

	// 监听期间才引入的共用函数包，第一次生成就失败。
	writeFile(t, filepath.Join(flows, "flow.go"), flow("late"))
	waitForOutput(t, &output, "generation failed: ", "引入有错误的包后没有重新生成")
	time.Sleep(100 * time.Millisecond)
	writeFile(t, filepath.Join(late, "late.go"), fixed("late"))
	deadline := time.Now().Add(watchGenerationTimeout)
	for strings.Count(output.String(), "output: "+flows) < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("监听期间引入的共用函数包改好后没有重新生成\n%s", output.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}
