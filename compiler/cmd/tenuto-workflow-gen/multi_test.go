package main

import (
	"context"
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

// jsonFiles 返回 dir 里的 JSON 文件名与内容。
func jsonFiles(t *testing.T, dir string) ([]string, string) {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	var all strings.Builder
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, filepath.Base(path))
		all.Write(data)
	}
	return names, all.String()
}

func TestGenerateMultipleWorkflows(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp(filepath.Join(repoRoot(t), "compiler", "sdkgen", "testdata"), "tmp-cli-multi-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	create, update := filepath.Join(dir, "create.go"), filepath.Join(dir, "update.go")
	// kept 是作者自己放的文件，生成器没有记录过它们。
	var kept []string
	expect := func(generated ...string) {
		t.Helper()
		want := append(slices.Clone(kept), generated...)
		slices.Sort(want)
		if got, _ := jsonFiles(t, dir); !slices.Equal(got, want) {
			t.Fatalf("JSON 文件 = %v，期望 %v", got, want)
		}
	}
	run := func(options generateOptions) string {
		t.Helper()
		out, err := generate(t, options, dir)
		if err != nil {
			t.Fatalf("generate: %v\n%s", err, out)
		}
		return out
	}

	writeFile(t, create, multiSource)
	run(generateOptions{})
	expect("workflow.json")
	// 作者为回放测试另存的旧版本：文件名与内容都和产物一样。
	_, saved := jsonFiles(t, dir)
	writeFile(t, filepath.Join(dir, "workflow.v1.json"), saved)
	kept = []string{"workflow.v1.json"}

	writeFile(t, update, multiUpdateSource)
	var submitted []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		submitted = append(submitted, r.URL.Path+" "+string(body))
	}))
	defer server.Close()
	out := run(generateOptions{url: server.URL, namespace: "default", publish: true})
	expect("workflow.Create.json", "workflow.Update.json")
	for _, name := range []string{"workflow.Create.json", "workflow.Update.json"} {
		if !strings.Contains(out, "output: "+filepath.Join(dir, name)+" (content version ") {
			t.Fatalf("缺少 %s 的 output 行:\n%s", name, out)
		}
	}
	if len(submitted) != 2 || !strings.Contains(submitted[0], `"multi.create"`) || !strings.Contains(submitted[1], `"multi.update"`) {
		t.Fatalf("提交 = %v", submitted)
	}

	// 生成的 WorkflowDefinitions() 能把两条定义读出来。
	writeFile(t, filepath.Join(dir, "definitions_test.go"), `package multi

import "testing"

func TestDefinitions(t *testing.T) {
	t.Parallel()
	var types []string
	for _, definition := range WorkflowDefinitions() {
		workflowType, _, err := definition.Load()
		if err != nil {
			t.Fatal(err)
		}
		types = append(types, workflowType)
	}
	if len(types) != 2 || types[0] != "multi.create" || types[1] != "multi.update" {
		t.Fatal(types)
	}
}
`)
	command := exec.CommandContext(context.Background(), "go", "test", ".")
	command.Dir = dir
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("go test: %v\n%s", err, output)
	}
	if err := os.Remove(filepath.Join(dir, "definitions_test.go")); err != nil {
		t.Fatal(err)
	}

	// 任何一条失败时保留全部产物。
	_, before := jsonFiles(t, dir)
	writeFile(t, create, strings.Replace(multiSource, "return in, nil", `return map[string]any{"changed": true}, nil`, 1))
	writeFile(t, update, strings.Replace(multiUpdateSource, "return in, nil", "go func() {}()\n\treturn in, nil", 1))
	if out, err := generate(t, generateOptions{}, dir); err == nil {
		t.Fatalf("期望生成失败:\n%s", out)
	}
	if _, after := jsonFiles(t, dir); after != before {
		t.Fatal("生成失败后产物被改动")
	}
	writeFile(t, create, multiSource)

	// 改函数名：旧文件删除。
	writeFile(t, update, strings.Replace(multiUpdateSource, "func Update(", "func Modify(", 1))
	run(generateOptions{})
	expect("workflow.Create.json", "workflow.Modify.json")

	// 只改大小写。
	writeFile(t, update, strings.Replace(multiUpdateSource, "func Update(", "func MODIFY(", 1))
	run(generateOptions{})
	expect("workflow.Create.json", "workflow.MODIFY.json")

	if err := os.Remove(update); err != nil {
		t.Fatal(err)
	}
	out = run(generateOptions{})
	expect("workflow.json")
	if !strings.Contains(out, "removed "+filepath.Join(dir, "workflow.Create.json")) {
		t.Fatalf("缺少 removed 行:\n%s", out)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "workflow.v1.json")); err != nil || string(data) != saved {
		t.Fatalf("workflow.v1.json 被改动: %v", err)
	}
}

// 以前的 zz_<pkg>_artifacts_gen.go 并入 zz_<pkg>_contract_gen.go。并入时生成失败，包仍带着上次的定义编译通过；
// 包里自己声明了 embed、registration 也不冲突。
func TestGenerateMergesSeparateArtifactsFile(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp(filepath.Join(repoRoot(t), "compiler", "sdkgen", "testdata"), "tmp-cli-merge-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	source, merged, separate := filepath.Join(dir, "create.go"), filepath.Join(dir, "zz_multi_contract_gen.go"), filepath.Join(dir, "zz_multi_artifacts_gen.go")
	own := multiSource + "\nvar embed, registration = 1, 2\n\nvar _ = WorkflowDefinition\n"
	writeFile(t, source, own)
	if out, err := generate(t, generateOptions{}, dir); err != nil {
		t.Fatalf("generate: %v\n%s", err, out)
	}
	vet := func() {
		t.Helper()
		command := exec.CommandContext(t.Context(), "go", "vet", ".")
		command.Dir = dir
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("go vet: %v\n%s", err, output)
		}
	}
	vet()
	want, err := os.ReadFile(merged)
	if err != nil {
		t.Fatal(err)
	}

	// 换回两个文件的布局。
	bridges, definition, found := strings.Cut(string(want), "// ======================== Workflow 定义 ========================\n")
	if !found {
		t.Fatalf("没有 Workflow 定义:\n%s", want)
	}
	const imports = "\tstdembed \"embed\"\n\n\ttenutoregistration \"github.com/donutnomad/tenuto/sdk/registration\"\n"
	writeFile(t, merged, strings.Replace(bridges, imports, "", 1))
	writeFile(t, separate, "// Code generated by tenuto-workflow-gen. DO NOT EDIT.\n\npackage multi\n\nimport (\n"+imports+")\n"+definition)
	vet()

	writeFile(t, source, strings.Replace(own, "return in, nil", "go func() {}()\n\treturn in, nil", 1))
	if out, err := generate(t, generateOptions{}, dir); err == nil {
		t.Fatalf("期望生成失败:\n%s", out)
	}
	vet()
	writeFile(t, source, own)
	if out, err := generate(t, generateOptions{}, dir); err != nil {
		t.Fatalf("generate: %v\n%s", err, out)
	}
	vet()
	if _, err := os.Stat(separate); !os.IsNotExist(err) {
		t.Fatalf("旧文件没有删除: %v", err)
	}
	if got, err := os.ReadFile(merged); err != nil || string(got) != string(want) {
		t.Fatalf("合并后的文件 (%v):\n%s\nwant:\n%s", err, got, want)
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
