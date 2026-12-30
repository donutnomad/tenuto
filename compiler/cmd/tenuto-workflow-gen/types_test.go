package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// -types 指向的声明包不必先生成过；声明包自己生成出 Types()；声明包读不出来时业务包不生成。
func TestGenerateWithDeclaredTypes(t *testing.T) {
	t.Parallel()
	root := copyFixture(t)
	base := filepath.Base(root)
	for _, dir := range []string{"money", "types", "flows"} {
		if err := os.Mkdir(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	importBase := "github.com/donutnomad/tenuto/compiler/sdkgen/testdata/" + base
	writeFile(t, filepath.Join(root, "money/money.go"), `package money

type Amount struct{ n int }

func (a Amount) MarshalJSON() ([]byte, error) { return []byte("1"), nil }
func (a *Amount) UnmarshalJSON([]byte) error  { return nil }
func (a Amount) Add(b Amount) Amount          { return Amount{a.n + b.n} }
`)
	types := filepath.Join(root, "types")
	writeFile(t, filepath.Join(types, "types.go"), "package types\n\nimport \""+importBase+"/money\"\n\n// @WorkflowType(methods=\"Add\")\ntype Amount = money.Amount\n")
	flows := filepath.Join(root, "flows")
	writeFile(t, filepath.Join(flows, "flow.go"), `package flows

import (
	"`+importBase+`/money"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// @Workflow(type="t.types")
func Flow(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	var a money.Amount
	return map[string]any{"n": a.Add(a)}, nil
}
`)
	var stdout, stderr bytes.Buffer
	if code := run([]string{"generate", "-types", types, flows}, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d\n%s%s", code, stdout.String(), stderr.String())
	}
	if code := run([]string{"generate", types}, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d\n%s%s", code, stdout.String(), stderr.String())
	}
	generated, err := os.ReadFile(filepath.Join(types, "wl_gen.go"))
	if err != nil || !strings.Contains(string(generated), "workflowtype.New[Amount]") {
		t.Fatalf("wl_gen.go: %v\n%s", err, generated)
	}

	stderr.Reset()
	writeFile(t, filepath.Join(types, "types.go"), "package types\n\nimport \""+importBase+"/money\"\n\n// @WorkflowType(methods=\"Missing\")\ntype Amount = money.Amount\n")
	if code := run([]string{"generate", "-types", types, flows}, &stdout, &stderr); code != 1 || !strings.Contains(stderr.String(), "Missing") {
		t.Fatalf("exit %d, stderr:\n%s", code, stderr.String())
	}

	// -watch：声明包首轮就读不出来，改好后业务包重新生成。
	ctx, cancel := context.WithCancel(t.Context())
	var output syncBuffer
	options := generateOptions{stdout: &output, typeDirs: []string{types}}
	if err := options.loadTypes(); err == nil {
		t.Fatal("broken declarations loaded")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = watchAllDirs(ctx, []string{flows}, nil, options, &output, 20*time.Millisecond)
	}()
	t.Cleanup(func() { cancel(); <-done })
	waitForOutput(t, &output, "watching", "watch 没有启动")
	writeFile(t, filepath.Join(types, "types.go"), "package types\n\nimport \""+importBase+"/money\"\n\n// @WorkflowType(methods=\"Add\")\ntype Amount = money.Amount\n")
	waitForOutput(t, &output, "output: "+flows, "声明包改好后没有重新生成")
}
