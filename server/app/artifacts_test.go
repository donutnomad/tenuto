package app

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/sdk/client"
)

// TestFindWorkflowArtifacts 锁住产物文件名：_wl.gz，以及以前的 workflow.json 与 workflow.<函数名>.json，目录与文件路径都识别。
func TestFindWorkflowArtifacts(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	var want []string
	for _, name := range []string{"current/_wl.gz", "multi/workflow.Create.json", "multi/workflow.Update.json", "packed/workflow.Create.json.gz", "packed/workflow.json.gz", "single/workflow.json"} {
		want = append(want, filepath.Join(dir, filepath.FromSlash(name)))
	}
	others := []string{filepath.Join(dir, "single", "workflow.my-notes.json"), filepath.Join(dir, "single", "other.json"), filepath.Join(dir, "single", "other.json.gz")}
	for _, path := range append(slices.Clone(want), others...) {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(`{}`), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	got, err := findWorkflowArtifacts(dir)
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("got %v, %v; want %v", got, err, want)
	}
	if got, err := findWorkflowArtifacts(want[0]); err != nil || !slices.Equal(got, want[:1]) {
		t.Fatalf("got %v, %v", got, err)
	}
	if _, err := findWorkflowArtifacts(others[0]); err == nil {
		t.Fatal("want error")
	}
}

// TestRegisterPackageArtifact 锁住 Server 启动时从目录登记一个包的产物：里面的每条 Workflow 都能启动；损坏的文件阻止启动并带
// 文件名。
func TestRegisterPackageArtifact(t *testing.T) {
	t.Parallel()
	var workflows []any
	for _, workflowType := range []string{"packed.first", "packed.second"} {
		generated, err := sdkgen.GenerateFromSource([]byte(`package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

func Flow(ctx workflow.Context) error { return nil }
`), sdkgen.Options{WorkflowType: workflowType, FuncName: "Flow", Filename: "flow.go"})
		if err != nil {
			t.Fatal(err)
		}
		workflows = append(workflows, generated.Workflow)
	}
	data, err := json.Marshal(workflows)
	if err != nil {
		t.Fatal(err)
	}
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	if _, err := writer.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "_wl.gz")
	if err := os.WriteFile(path, compressed.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	url := runMemoryServer(t, map[string]string{"WORKFLOW_ARTIFACTS": dir, "WORKFLOW_ARTIFACTS_PUBLISH": "true"})
	// 能启动 Run 说明定义已登记。
	for _, workflowType := range []string{"packed.first", "packed.second"} {
		if _, err := dialMemoryServer(t, url).ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: workflowType}, workflowType); err != nil {
			t.Fatal(err)
		}
	}

	if err := os.WriteFile(path, []byte("broken"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := loadWorkflowArtifact(path); err == nil || !strings.Contains(err.Error(), path) {
		t.Fatalf("corrupt error = %v", err)
	}
}

// TestPublishRejectsTwoArtifactsOfOneWorkflowType 锁住部署目录里残留旧产物时的行为：发布会让其中一份成为 latest，
// 所以拒绝启动并指出两个文件；只登记内容版本时两份都登记。
func TestPublishRejectsTwoArtifactsOfOneWorkflowType(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	write := func(name, body string) string {
		t.Helper()
		generated, err := sdkgen.GenerateFromSource([]byte("package flows\n\nimport workflow \"github.com/donutnomad/tenuto/sdk/workflow\"\n\nfunc Flow(ctx workflow.Context) (string, error) { return \""+body+"\", nil }\n"), sdkgen.Options{WorkflowType: "leftover", FuncName: "Flow", Filename: "flow.go"})
		if err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(generated.Workflow)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
		return path
	}
	current, old := write("workflow.Flow.json", "new"), write("workflow.json", "old")

	cfg, err := loadConfig(mapLookup(map[string]string{"WORKFLOW_BACKEND": "memory", "WORKFLOW_HTTP_ADDR": "127.0.0.1:0", "WORKFLOW_ARTIFACTS": dir, "WORKFLOW_ARTIFACTS_PUBLISH": "true"}), "embedded-node")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := Run(ctx, cfg); err == nil || !strings.Contains(err.Error(), current) || !strings.Contains(err.Error(), old) {
		t.Fatalf("Run = %v, want an error naming both files", err)
	}

	runMemoryServer(t, map[string]string{"WORKFLOW_ARTIFACTS": dir})
}
