package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// 每条 @Workflow 有一个定义变量，Type 返回注解里的 type。没有输入的 Workflow 也有；本包的代码在首次生成之前就可以
// 引用它。
func TestWorkflowVariables(t *testing.T) {
	t.Parallel()
	dir := multiPackage(t)
	writeFile(t, filepath.Join(dir, "create.go"), multiSource+`
// @Workflow(type="multi.clean-up")
func CleanUp(ctx workflow.Context) error { return nil }

func Types() []string { return []string{CreateWorkflow.Type(), CleanUpWorkflow.Type()} }
`)
	if out, err := generate(t, generateOptions{}, dir); err != nil {
		t.Fatalf("generate: %v\n%s", err, out)
	}
	writeFile(t, filepath.Join(dir, "types_test.go"), `package multi

import (
	"slices"
	"testing"
)

func TestTypes(t *testing.T) {
	if got := Types(); !slices.Equal(got, []string{"multi.create", "multi.clean-up"}) {
		t.Fatal(got)
	}
}
`)
	goCommand(t, dir, "test", "-count=1", ".")
}

// 包里已经声明了同名标识符时不生成变量，提示写出位置；其余照常生成。
func TestWorkflowVariableNameTaken(t *testing.T) {
	t.Parallel()
	dir := multiPackage(t)
	writeFile(t, filepath.Join(dir, "create.go"), multiSource+"\ntype CreateWorkflow struct{}\n")
	var warnings bytes.Buffer
	if out, err := generate(t, generateOptions{stderr: &warnings}, dir); err != nil {
		t.Fatalf("generate: %v\n%s", err, out)
	}
	if got := warnings.String(); !strings.Contains(got, "create.go:10:6") || !strings.Contains(got, "不生成 Workflow 定义变量 CreateWorkflow") {
		t.Fatalf("warnings = %q", got)
	}
	goCommand(t, dir, "vet", ".")
}

// 两条 @Workflow 的 type 末段相同时都没有定义变量：变量若归其中一条，已有的调用方会在加入另一条之后启动错的 Workflow。
func TestWorkflowVariableClash(t *testing.T) {
	t.Parallel()
	dir := multiPackage(t)
	writeFile(t, filepath.Join(dir, "create.go"), multiSource+`
// @Workflow(type="billing.create")
func Another(ctx workflow.Context) error { return nil }
`)
	var warnings bytes.Buffer
	if out, err := generate(t, generateOptions{stderr: &warnings}, dir); err != nil {
		t.Fatalf("generate: %v\n%s", err, out)
	}
	if got := warnings.String(); strings.Count(got, "CreateWorkflow") != 1 || !strings.Contains(got, "billing.create、multi.create 的定义变量都叫 CreateWorkflow") {
		t.Fatalf("warnings = %q", got)
	}
	generated, err := os.ReadFile(filepath.Join(dir, "wl_gen.go"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(generated), "CreateWorkflow") {
		t.Fatalf("CreateWorkflow is generated:\n%s", generated)
	}
	goCommand(t, dir, "vet", ".")
}

// Workflow 代码里引用定义变量在生成时报错，并写出该用的写法。
func TestWorkflowVariableInWorkflowCode(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ body, want string }{
		"子 Workflow": {`var out map[string]any
	err := workflow.ExecuteChildWorkflow(ctx, CreateWorkflow.Type(), in).Get(ctx, &out)
	return out, err`, "update.go:8:44: Workflow 定义变量 CreateWorkflow 只能"},
		"赋值": {`definition := CreateWorkflow
	return map[string]any{"type": definition.Type()}, nil`, "update.go:7:16: Workflow 定义变量 CreateWorkflow 只能"},
		"接续": {`return nil, workflow.ContinueAsNew(ctx, UpdateWorkflow.Type(), in)`, "update.go:7:42: Workflow 定义变量 UpdateWorkflow 只能"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := multiPackage(t)
			writeFile(t, filepath.Join(dir, "create.go"), multiSource)
			writeFile(t, filepath.Join(dir, "update.go"), strings.Replace(multiUpdateSource, "return in, nil", tc.body, 1))
			out, err := generate(t, generateOptions{}, dir)
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "ExecuteXxxChild") {
				t.Fatalf("err = %v, want %q\n%s", err, tc.want, out)
			}
		})
	}
}
