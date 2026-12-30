package worker_test

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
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

func Fixed(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	return map[string]any{"sku": "fixed"}, nil
}
`

// TestPackageArtifactE2E：一个包的产物里有两条 Workflow，真实 Worker 按 Type 逐条登记到内存 Server，Run 各按自己的定义执行完成。
func TestPackageArtifactE2E(t *testing.T) {
	t.Parallel()
	ctx, c := startE2E(t)
	var workflows []json.RawMessage
	for _, funcName := range []string{"Echo", "Fixed"} {
		_, data, err := e2eDefinition(t, "packed-"+funcName, funcName, gzipWorkflowSrc).Load()
		if err != nil {
			t.Fatal(err)
		}
		workflows = append(workflows, data)
	}
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	if err := json.NewEncoder(writer).Encode(workflows); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	files := fstest.MapFS{"_wl.gz": &fstest.MapFile{Data: compressed.Bytes()}}
	startE2EWorker(t, ctx, c, worker.Options{BuildID: "gzip-e2e", Workflows: []registration.Definition{
		{FS: files, File: "_wl.gz", Type: "packed-Echo"},
		{FS: files, File: "_wl.gz", Type: "packed-Fixed"},
	}})

	for workflowType, want := range map[string]string{"packed-Echo": "a", "packed-Fixed": "fixed"} {
		run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: workflowType}, workflowType, map[string]any{"sku": "a"})
		if err != nil {
			t.Fatal(err)
		}
		var out map[string]any
		if err := run.Get(ctx, &out); err != nil {
			t.Fatal(err)
		}
		if out["sku"] != want {
			t.Fatalf("%s: out = %v", workflowType, out)
		}
	}
}
