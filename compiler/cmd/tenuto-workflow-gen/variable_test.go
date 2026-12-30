package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/artifact"
)

// 每条 @Workflow 有一个定义变量和一个 Workflow Type 常量，都等于注解里的 type。没有输入的 Workflow 也有；本包的代码在首次
// 生成之前就可以引用它们。
func TestWorkflowVariables(t *testing.T) {
	t.Parallel()
	dir := multiPackage(t)
	writeFile(t, filepath.Join(dir, "create.go"), multiSource+`
// @Workflow(type="multi.clean-up")
func CleanUp(ctx workflow.Context) error { return nil }

func Types() []string { return []string{CreateWorkflow.Type(), CleanUpWorkflow.Type()} }

const types = CreateWorkflowType + " " + CleanUpWorkflowType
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
	if types != "multi.create multi.clean-up" {
		t.Fatal(types)
	}
}
`)
	goCommand(t, dir, "test", "-count=1", ".")
}

// 包里已经声明了同名标识符时不生成那一个，提示写出位置；另一个照常生成。
func TestWorkflowVariableNameTaken(t *testing.T) {
	t.Parallel()
	const variable, constant = "var CreateWorkflow = registration.NewWorkflow(", "const CreateWorkflowType = \"multi.create\"\n"
	for name, tc := range map[string]struct {
		declaration, want string
		generated         []string
		absent            string
	}{
		"变量": {"type CreateWorkflow struct{}", "不生成 Workflow 定义变量 CreateWorkflow；", []string{constant}, variable},
		"常量": {`const CreateWorkflowType = "multi.create"`, "不生成 Workflow Type 常量 CreateWorkflowType；", []string{variable + `"multi.create")`}, constant},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := multiPackage(t)
			writeFile(t, filepath.Join(dir, "create.go"), multiSource+"\n"+tc.declaration+"\n")
			var warnings bytes.Buffer
			if out, err := generate(t, generateOptions{stderr: &warnings}, dir); err != nil {
				t.Fatalf("generate: %v\n%s", err, out)
			}
			if got := warnings.String(); !strings.Contains(got, "create.go:10:") || !strings.Contains(got, tc.want) || strings.Count(got, "warning") != 1 {
				t.Fatalf("warnings = %q", got)
			}
			content, err := os.ReadFile(filepath.Join(dir, "wl_gen.go"))
			if err != nil {
				t.Fatal(err)
			}
			for _, want := range tc.generated {
				if !strings.Contains(string(content), want) {
					t.Fatalf("%q is missing:\n%s", want, content)
				}
			}
			if strings.Contains(string(content), tc.absent) {
				t.Fatalf("%q is generated:\n%s", tc.absent, content)
			}
			goCommand(t, dir, "vet", ".")
		})
	}
}

// Workflow 代码里可以用常量，首次生成时也可以：产物里是它的值。
func TestWorkflowTypeConstantInWorkflowCode(t *testing.T) {
	t.Parallel()
	dir := multiPackage(t)
	writeFile(t, filepath.Join(dir, "create.go"), multiSource)
	writeFile(t, filepath.Join(dir, "update.go"), strings.Replace(multiUpdateSource, "return in, nil", `var out map[string]any
	if err := workflow.ExecuteChildWorkflow(ctx, CreateWorkflowType, in).Get(ctx, &out); err != nil {
		return nil, err
	}
	return nil, workflow.ContinueAsNew(ctx, UpdateWorkflowType, out)`, 1))
	if out, err := generate(t, generateOptions{}, dir); err != nil {
		t.Fatalf("generate: %v\n%s", err, out)
	}
	workflows, err := artifact.LoadFile(filepath.Join(dir, "wl.gz"))
	if err != nil {
		t.Fatal(err)
	}
	for _, loaded := range workflows {
		if loaded.Workflow.Type != "multi.update" {
			continue
		}
		encoded, err := json.Marshal(loaded.Workflow.Program.Program)
		if err != nil {
			t.Fatal(err)
		}
		program := string(encoded)
		if !strings.Contains(program, `"multi.create"`) || !strings.Contains(program, `"multi.update"`) || strings.Contains(program, "WorkflowType") {
			t.Fatalf("program = %s", program)
		}
		return
	}
	t.Fatal("multi.update is not generated")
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
	if got := warnings.String(); strings.Count(got, "warning") != 1 || !strings.Contains(got, "billing.create、multi.create 的定义变量都叫 CreateWorkflow，它与常量 CreateWorkflowType 都不生成") {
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
