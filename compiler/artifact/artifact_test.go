package artifact

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/program/programtest"
	"github.com/donutnomad/tenuto/sdk/registration"
)

// writeArtifacts 在临时目录写一套最小产物。
func writeArtifacts(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	workflow := &program.WorkflowConfig{Type: "demo", Name: "Demo", Policy: "auto_upgrade", Version: "v2", Program: programtest.Noop(),
		Activities: map[string]program.ActivityRef{"demo.Charge": {
			Symbol: "demo.Charge", Type: "demo.charge", TaskQueue: "demo", Input: "demo.In", Output: "demo.Out",
		}}}
	writePacked(t, dir, []*program.WorkflowConfig{workflow})
	return dir
}

func writePacked(t *testing.T, dir string, workflows []*program.WorkflowConfig) string {
	t.Helper()
	path := filepath.Join(dir, registration.PackageArtifactFile)
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	writer := gzip.NewWriter(file)
	if err := errors.Join(json.NewEncoder(writer).Encode(workflows), writer.Close(), file.Close()); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestLoadDirReadsAndHashesArtifacts 覆盖完整加载与内容哈希。
func TestLoadDirReadsAndHashesArtifacts(t *testing.T) {
	dir := writeArtifacts(t)
	loaded, err := LoadDir(dir)
	if err != nil {
		t.Fatalf("LoadDir: %v", err)
	}
	if loaded.Workflow.Type != "demo" || loaded.Workflow.Version != "v2" {
		t.Fatalf("workflow 内容异常: %+v", loaded.Workflow)
	}
	if ref := loaded.Workflow.Activities["demo.Charge"]; ref.Type != "demo.charge" || ref.TaskQueue != "demo" {
		t.Fatalf("activities 内容异常: %+v", loaded.Workflow.Activities)
	}
	// 内容版本与服务端登记这份配置时算出的版本一致。
	want, err := program.WorkflowConfigVersion(loaded.Workflow)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.ContentVersion == "" || loaded.ContentVersion != want {
		t.Fatalf("ContentVersion = %q, want %q", loaded.ContentVersion, want)
	}
	// 以前的 workflow.json 也能读，排版不影响版本（版本按规范化 JSON 计算）。
	raw, err := json.MarshalIndent(loaded.Workflow, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	plain := filepath.Join(dir, "workflow.json")
	if err := os.WriteFile(plain, []byte(strings.ReplaceAll(string(raw), "\n", "\r\n")), 0o644); err != nil {
		t.Fatal(err)
	}
	old, err := LoadFile(plain)
	if err != nil || len(old) != 1 {
		t.Fatalf("LoadFile = %+v, %v", old, err)
	}
	if old[0].ContentVersion != loaded.ContentVersion {
		t.Fatalf("内容版本变了: %s vs %s", old[0].ContentVersion, loaded.ContentVersion)
	}
}

// TestLoadDirRequiresOneWorkflow：LoadDir 要求目录里恰好一份产物、一条 Workflow；多条时 LoadFile 按顺序全部返回。
func TestLoadDirRequiresOneWorkflow(t *testing.T) {
	dir := writeArtifacts(t)
	second := &program.WorkflowConfig{Type: "second", Name: "Second", Program: programtest.Noop()}
	loaded, err := LoadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	path := writePacked(t, dir, []*program.WorkflowConfig{loaded.Workflow, second})
	if _, err := LoadDir(dir); err == nil || !strings.Contains(err.Error(), "2 条") {
		t.Fatalf("两条 Workflow: %v", err)
	}
	all, err := LoadFile(path)
	if err != nil || len(all) != 2 || all[0].ContentVersion != loaded.ContentVersion || all[1].Workflow.Type != "second" {
		t.Fatalf("LoadFile = %+v, %v", all, err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadDir(dir); err == nil || !strings.Contains(err.Error(), "_wl.gz") {
		t.Fatalf("缺少产物应报错: %v", err)
	}
}

// TestClientPostsArtifactsAndWorkflow 覆盖两个入口的路径与请求体。
func TestClientPostsArtifactsAndWorkflow(t *testing.T) {
	dir := writeArtifacts(t)
	loaded, err := LoadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	type captured struct {
		path          string
		authorization string
		body          map[string]any
	}
	var requests []captured
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		var decoded map[string]any
		if err := json.Unmarshal(body, &decoded); err != nil {
			t.Errorf("请求体不是 JSON: %v", err)
		}
		requests = append(requests, captured{request.URL.Path, request.Header.Get("Authorization"), decoded})
		_, _ = writer.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()
	client := Client{BaseURL: server.URL + "/", Namespace: "demo-ns", AuthToken: "artifact-token-0123456789"}

	for _, path := range []string{RegisterPath, PublishPath} {
		if _, err := client.Submit(context.Background(), path, loaded); err != nil {
			t.Fatalf("Submit %s: %v", path, err)
		}
	}
	if len(requests) != 2 {
		t.Fatalf("期望两次请求，实际 %d", len(requests))
	}
	if requests[0].path != RegisterPath || requests[1].path != PublishPath {
		t.Fatalf("路径异常: %s / %s", requests[0].path, requests[1].path)
	}
	// 两个入口都只发服务端接收的 namespace 与 workflow。
	for _, request := range requests {
		if request.body["namespace"] != "demo-ns" || request.body["workflow"] == nil || len(request.body) != 2 {
			t.Fatalf("%s 只应发送 namespace+workflow: %+v", request.path, request.body)
		}
		if request.authorization != "Bearer artifact-token-0123456789" {
			t.Fatalf("%s Authorization = %q", request.path, request.authorization)
		}
	}
}

// TestClientReportsNon2xxBody 锁住非 2xx 时把响应体带回错误。
func TestClientReportsNon2xxBody(t *testing.T) {
	dir := writeArtifacts(t)
	loaded, err := LoadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusConflict)
		_, _ = writer.Write([]byte(`{"error":"active version conflict"}`))
	}))
	defer server.Close()
	client := Client{BaseURL: server.URL, Namespace: "demo-ns"}
	if _, err := client.Submit(context.Background(), RegisterPath, loaded); err == nil {
		t.Fatal("非 2xx 应失败")
	} else if !strings.Contains(err.Error(), "active version conflict") || !strings.Contains(err.Error(), "409") {
		t.Fatalf("错误应包含状态码与响应体: %v", err)
	}
	if _, err := (Client{Namespace: "demo-ns"}).Submit(context.Background(), RegisterPath, loaded); err == nil {
		t.Fatal("缺少 URL 应失败")
	}
}
