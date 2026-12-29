package app

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen/sdkgentest"
	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/worker"
	"github.com/donutnomad/tenuto/server/infra/persistence/mysqltest"
)

// Activity 重试任务同时带输入与心跳详情，两者各自在载荷上限之内、合起来超过 gRPC 缺省的 4 MiB：经 matching 的任务
// 照常重新派发并完成。需要 MySQL（TENUTO_TEST_MYSQL=1）。
func TestTaskQRedeliversActivityRetryLargerThanDefaultGRPCLimit(t *testing.T) {
	t.Parallel()
	mysqltest.Require(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	env := mysqlTaskQEnv()
	env["WORKFLOW_HTTP_ADDR"] = address
	env["TASKQ_MATCHING_ADDR"] = "127.0.0.1:0"
	cfg, err := loadConfig(mapLookup(env), "large-task-node")
	if err != nil {
		t.Fatal(err)
	}
	workflowDB, taskQDB := mysqltest.NewDB(t), mysqltest.NewTaskQDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- Run(ctx, cfg, WithDatabase(workflowDB), WithTaskQDatabase(taskQDB)) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-stopped:
			if err != nil {
				t.Errorf("Run: %v", err)
			}
		case <-time.After(20 * time.Second):
			t.Error("Run did not stop")
		}
	})
	url := "http://" + address
	for deadline := time.Now().Add(20 * time.Second); ; {
		response, err := http.Get(url + "/health/ready")
		if err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("server not ready: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 两者编码后都略低于 2 MiB 的单个载荷上限，加上任务的其他字段超过 4 MiB。
	const size = 2<<20 - 64
	var attempts atomic.Int32
	seen := make(chan int, 2)
	registry := activity.NewRegistry()
	if err := registry.Register("large_step", func(ctx context.Context, input map[string]any) (map[string]any, error) {
		if attempts.Add(1) == 1 {
			activity.RecordHeartbeat(ctx, map[string]any{"cursor": strings.Repeat("h", size)})
			return nil, errors.New("transient")
		}
		// 确认重试任务带着上一次的心跳详情，任务大小才超过 4 MiB。
		cursor, _ := activity.GetLastHeartbeatDetails(ctx)["cursor"].(string)
		seen <- len(cursor)
		seen <- len(input["doc"].(string))
		return map[string]any{"ok": true}, nil
	}); err != nil {
		t.Fatal(err)
	}
	wf := sdkgentest.Sequential(t, &program.WorkflowConfig{Type: "large-retry"}, sdkgentest.Step{Type: "large_step",
		Options: `StartToCloseTimeout: 30 * time.Second, RetryPolicy: workflow.RetryPolicy{InitialInterval: 100 * time.Millisecond, MaxAttempts: 3}`})
	registerWorkflow(t, url, wf)
	c := dialMemoryServer(t, url)
	w, err := worker.New(c, worker.Options{Role: worker.RoleActivity, Activities: registry, ActivityTaskQueues: []string{"default"}, Identity: "large-worker", BuildID: "large"})
	if err != nil {
		t.Fatal(err)
	}
	w.Start(ctx)
	t.Cleanup(w.Stop)

	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "large-retry"}, "large-retry", map[string]any{"doc": strings.Repeat("i", size)})
	if err != nil {
		t.Fatal(err)
	}
	waitCtx, waitCancel := context.WithTimeout(ctx, 30*time.Second)
	defer waitCancel()
	if err := run.Get(waitCtx, nil); err != nil {
		t.Fatalf("run %s after %d attempts: %v", run.GetRunID(), attempts.Load(), err)
	}
	if len(seen) != 2 || <-seen != size || <-seen != size {
		t.Fatalf("attempt 2 did not receive both the input and the heartbeat details")
	}
	if n := attempts.Load(); n != 2 {
		t.Fatalf("attempts = %d, want 2", n)
	}
}
