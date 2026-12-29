package worker_test

import (
	"bytes"
	"compress/gzip"
	"testing"
	"testing/fstest"

	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/worker"
)

const gzipWorkflowSrc = `package packed

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

func Echo(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	return input, nil
}
`

// TestGzipDefinitionE2E：gzip 定义由真实 Worker 登记到内存 Server，Run 按它执行完成。
func TestGzipDefinitionE2E(t *testing.T) {
	t.Parallel()
	ctx, c := startE2E(t)
	_, data, err := e2eDefinition(t, "gzip-echo", "Echo", gzipWorkflowSrc).Load()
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
	startE2EWorker(t, ctx, c, worker.Options{BuildID: "gzip-e2e", Workflows: []registration.Definition{{
		FS:   fstest.MapFS{"workflow.json.gz": &fstest.MapFile{Data: compressed.Bytes()}},
		File: "workflow.json.gz",
	}}})

	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "gzip-echo-1"}, "gzip-echo", map[string]any{"sku": "a"})
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := run.Get(ctx, &out); err != nil {
		t.Fatal(err)
	}
	if out["sku"] != "a" {
		t.Fatalf("out = %v", out)
	}
}
