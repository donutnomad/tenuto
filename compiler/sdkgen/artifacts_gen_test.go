package sdkgen

import (
	"bytes"
	"go/format"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"testing"
)

// TestArtifactsFileStable 锁住打包文件的确定性与 embed 指令：
// 同一包两次生成的字节相同，且只 embed 运行必需的 workflow.json。
func TestArtifactsFileStable(t *testing.T) {
	first := embeddedArtifactsFile("/tmp/orders", "orders", "")
	second := embeddedArtifactsFile("/tmp/orders", "orders", "")
	if first.Path != filepath.Join("/tmp/orders", "zz_orders_artifacts_gen.go") {
		t.Fatalf("生成文件名 = %q", first.Path)
	}
	if !bytes.Equal(first.Content, second.Content) {
		t.Fatal("两次生成的内容不同")
	}
	source := string(first.Content)
	for _, want := range []string{
		"package orders",
		"//go:embed workflow.json",
		"func WorkflowDefinition() registration.Definition",
	} {
		if !strings.Contains(source, want) {
			t.Fatalf("生成内容缺少 %q:\n%s", want, source)
		}
	}
	if strings.Contains(source, "go:embed *.json") {
		t.Fatal("只应打包 workflow.json，不应打包全部 JSON")
	}
	if _, err := parser.ParseFile(token.NewFileSet(), "zz_orders_artifacts_gen.go", first.Content, 0); err != nil {
		t.Fatalf("生成内容不是合法 Go 源码: %v", err)
	}
}

// TestArtifactsFileListsEveryWorkflow 锁住多条 Workflow 的打包文件：逐个 embed，并按给定顺序导出定义。
func TestArtifactsFileListsEveryWorkflow(t *testing.T) {
	source := string(embeddedArtifactsFile("/tmp/orders", "orders", "", "Create", "Update").Content)
	for _, want := range []string{
		"//go:embed workflow.Create.json\n//go:embed workflow.Update.json\nvar tenutoWorkflowArtifacts embed.FS",
		"func WorkflowDefinitions() []registration.Definition {",
		"{FS: tenutoWorkflowArtifacts, File: \"workflow.Create.json\"},\n\t\t{FS: tenutoWorkflowArtifacts, File: \"workflow.Update.json\"},",
	} {
		if !strings.Contains(source, want) {
			t.Fatalf("生成内容缺少 %q:\n%s", want, source)
		}
	}
	if strings.Contains(source, "func WorkflowDefinition()") {
		t.Fatalf("多条 Workflow 不导出 WorkflowDefinition:\n%s", source)
	}
	formatted, err := format.Source([]byte(source))
	if err != nil || string(formatted) != source {
		t.Fatalf("生成内容不是 gofmt 格式: %v\n%s", err, source)
	}
}

// TestArtifactsFileEmbedsGzip 锁住压缩产物的打包文件：embed .gz 文件并在定义里写明文件名。
func TestArtifactsFileEmbedsGzip(t *testing.T) {
	for _, tc := range []struct {
		funcNames []string
		wants     []string
	}{
		{nil, []string{"//go:embed workflow.json.gz\n", `return registration.Definition{FS: tenutoWorkflowArtifacts, File: "workflow.json.gz"}`}},
		{[]string{"Create", "Update"}, []string{
			"//go:embed workflow.Create.json.gz\n//go:embed workflow.Update.json.gz\n",
			`{FS: tenutoWorkflowArtifacts, File: "workflow.Create.json.gz"},`,
		}},
	} {
		source := embeddedArtifactsFile("/tmp/orders", "orders", ".gz", tc.funcNames...).Content
		for _, want := range tc.wants {
			if !strings.Contains(string(source), want) {
				t.Fatalf("生成内容缺少 %q:\n%s", want, source)
			}
		}
		formatted, err := format.Source(source)
		if err != nil || !bytes.Equal(formatted, source) {
			t.Fatalf("生成内容不是 gofmt 格式: %v\n%s", err, source)
		}
	}
}
