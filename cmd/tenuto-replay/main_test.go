package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/worker"
	"github.com/donutnomad/tenuto/server/app/assembly"
	"github.com/donutnomad/tenuto/server/http/runtimehttp"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// writeArtifact 把只有一条 Workflow 的包产物写进 dir。
func writeArtifact(t *testing.T, dir, body string) {
	t.Helper()
	source := `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

func Wait(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	` + body + `
	var out map[string]any
	if err := workflow.WaitSignal(ctx, "go").Get(ctx, &out); err != nil {
		return nil, err
	}
	return out, nil
}
`
	generated, err := sdkgen.GenerateFromSource([]byte(source), sdkgen.Options{WorkflowType: "wait", FuncName: "Wait", Filename: "wait.go"})
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal([]any{generated.Workflow})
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
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, registration.PackageArtifactFile), compressed.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestReplayCommand：退出码与两种输出；<dir>/... 读下级目录的产物，跳过 testdata。
func TestReplayCommand(t *testing.T) {
	server := assembly.NewServer(assembly.Options{
		Stores:        assembly.Stores{Executions: memory.NewExecutionManager()},
		WorkflowQueue: memory.NewTaskQueue(8), ActivityRouter: memory.NewActivityQueueRouter(8),
	})
	httpServer := httptest.NewServer(runtimehttp.NewRuntimeHTTPHandler(server))
	t.Cleanup(func() {
		httpServer.CloseClientConnections()
		httpServer.Close()
		server.Stop()
	})
	root := t.TempDir()
	current, broken := filepath.Join(root, "current"), filepath.Join(root, "broken")
	writeArtifact(t, filepath.Join(current, "flows"), "")
	writeArtifact(t, filepath.Join(current, "testdata", "old"), `panic("not deployed")`)
	writeArtifact(t, broken, `panic("boom")`)

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	c, err := client.Dial(client.Options{HostPort: httpServer.URL})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	definitions, err := loadDefinitions([]string{current + "/..."})
	if err != nil {
		t.Fatal(err)
	}
	w, err := worker.New(c, worker.Options{Workflows: definitions, BuildID: "replay"})
	if err != nil {
		t.Fatal(err)
	}
	w.Start(ctx)
	if err := w.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	w.Stop()
	if _, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "one"}, "wait", map[string]any{}); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		args []string
		code int
		out  string
	}{
		{args: []string{"-url", httpServer.URL, current + "/..."}, code: 0, out: "1 running runs, 1 ok\n"},
		{args: []string{"-url", httpServer.URL}, code: 0, out: "1 running runs, 1 ok\n"},
		{args: []string{"-url", httpServer.URL, broken}, code: 1, out: "1 running runs, 0 ok, 1 blocked\n"},
		// 名字写错不能通过；没有任何定义的 namespace 可能是第一次发布，只提示。
		{args: []string{"-url", httpServer.URL, "-type", "wiat", broken}, code: 2},
		{args: []string{"-url", httpServer.URL, "-namespace", "defualt", broken}, code: 0, out: "note: namespace defualt has no Workflow definitions"},
		{args: []string{"-url", httpServer.URL, "-json", broken}, code: 1, out: `"status": "blocked"`},
		{args: []string{}, code: 2},
		{args: []string{"-url", httpServer.URL, root}, code: 2},
		{args: []string{"-url", "://nowhere"}, code: 2},
	} {
		var stdout, stderr bytes.Buffer
		if code := run(ctx, tc.args, &stdout, &stderr); code != tc.code || !strings.Contains(stdout.String(), tc.out) {
			t.Errorf("run %v = %d, want %d\nstdout: %s\nstderr: %s", tc.args, code, tc.code, &stdout, &stderr)
		}
	}
}
