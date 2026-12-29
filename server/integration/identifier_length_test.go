package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/app/assembly"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/service/engine"
	"github.com/donutnomad/tenuto/server/http/runtimehttp"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// newRuntimeHTTPServer 在本次测试的存储后端（内存或 MySQL）上组装 Server 与 Runtime HTTP 端点。
func newRuntimeHTTPServer(t *testing.T) (*engine.Server, string) {
	t.Helper()
	server := assembly.NewServer(assembly.Options{
		Stores:         newWorkflowStores(t),
		WorkflowQueue:  memory.NewTaskQueue(64),
		ActivityRouter: memory.NewActivityQueueRouter(64),
	})
	t.Cleanup(server.Stop)
	httpServer := httptest.NewServer(runtimehttp.NewRuntimeHTTPHandler(server))
	t.Cleanup(httpServer.Close)
	return server, httpServer.URL
}

// registerReturnWorkflow 登记一个直接返回的 Workflow Type。
func registerReturnWorkflow(t *testing.T, server *engine.Server, namespace, workflowType string) {
	t.Helper()
	if _, err := server.Definitions().RegisterWorkflowInNamespace(namespace, &program.WorkflowConfig{
		Type: workflowType,
		Program: program.WLangProgram{
			Schema:           program.WLangProgramSchemaV2,
			Lang:             program.WLangLanguageV1,
			Program:          []any{map[string]any{"return": nil}},
			HandlerABISchema: program.WLangHandlerABISchemaV1,
		},
		Activities: map[string]program.ActivityRef{},
	}); err != nil {
		t.Fatal(err)
	}
}

func postRuntime(t *testing.T, url, path string, body any) (int, string) {
	t.Helper()
	data, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.Post(url+path, "application/json", bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	text, _ := io.ReadAll(response.Body)
	return response.StatusCode, strings.TrimSpace(string(text))
}

// 超过上限的字段在入口以 400 拒绝，两个后端一致，不落到数据库的越界错误（500）。
func TestOverlongIdentifiersAreRejectedWith400(t *testing.T) {
	t.Parallel()
	server, url := newRuntimeHTTPServer(t)
	registerReturnWorkflow(t, server, "default", "length-flow")
	long := strings.Repeat("x", 200)

	for name, request := range map[string]struct {
		path string
		body map[string]any
	}{
		"start workflow_id":             {"/runtime/workflow/start", map[string]any{"workflow_type": "length-flow", "workflow_id": long}},
		"signal-with-start workflow_id": {"/runtime/workflow/signal-with-start", map[string]any{"workflow_type": "length-flow", "workflow_id": long, "signal_name": "s"}},
		"update-with-start update_id": {"/runtime/workflow/update-with-start", map[string]any{
			"workflow_type": "length-flow", "workflow_id": "length-update", "update_name": "u", "update_id": long}},
		"register namespace": {"/runtime/workflow/register", map[string]any{"namespace": long, "workflow": map[string]any{"type": "length-flow"}}},
		"create-schedule description": {"/runtime/workflow/create-schedule", map[string]any{
			"workflow_type": "length-flow", "cron_expression": "* * * * *", "description": long}},
		"start-batch reason": {"/runtime/workflow/start-batch", map[string]any{"req": map[string]any{"type": "cancel", "reason": strings.Repeat("x", 1025)}}},
		"register worker task queue": {"/runtime/workflow/register-activity-worker-version", map[string]any{"worker": map[string]any{
			"identity": "w", "build_id": "b", "task_queues": []string{long}, "activity_types": []string{"work"}}}},
	} {
		if code, text := postRuntime(t, url, request.path, request.body); code != http.StatusBadRequest {
			t.Errorf("%s with an overlong value = %d %q, want 400", name, code, text)
		}
	}

	worker := func(field string, value any) map[string]any {
		body := map[string]any{"identity": "w", "build_id": "b", "activity_types": []string{"work"}, field: value}
		return map[string]any{"worker": body}
	}
	const register = "/runtime/workflow/register-activity-worker-version"
	for name, tc := range map[string]struct {
		path string
		body map[string]any
		want string
	}{
		"app":           {register, worker("app", strings.Repeat("a", 65)), "app has 65 characters, the limit is 64"},
		"weight above":  {register, worker("weight", int64(math.MaxInt32)+1), "weight 2147483648 is out of range"},
		"weight below":  {register, worker("weight", int64(math.MinInt32)-1), "weight -2147483649 is out of range"},
		"heartbeat ttl": {register, worker("heartbeat_ttl", strings.Repeat("0", 63)+"1h"), "heartbeat ttl has 65 characters, the limit is 64"},
		"reset type": {"/runtime/workflow/start-batch",
			map[string]any{"req": map[string]any{"type": "terminate", "reset_type": strings.Repeat("r", 65)}},
			"reset_type has 65 characters, the limit is 64"},
	} {
		if code, text := postRuntime(t, url, tc.path, tc.body); code != http.StatusBadRequest || !strings.Contains(text, tc.want) {
			t.Errorf("%s = %d %q, want 400 containing %q", name, code, text, tc.want)
		}
	}
	for name, body := range map[string]map[string]any{
		"app at the limit":           worker("app", strings.Repeat("a", 64)),
		"weight at the limit":        worker("weight", math.MaxInt32),
		"heartbeat ttl at the limit": worker("heartbeat_ttl", strings.Repeat("0", 62)+"1h"),
	} {
		if code, text := postRuntime(t, url, register, body); code != http.StatusOK {
			t.Errorf("%s = %d %q, want 200", name, code, text)
		}
	}
}

func postAsWorker(t *testing.T, url, path, identity, buildID string, body, out any) (int, string) {
	t.Helper()
	data, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequest(http.MethodPost, url+path, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	protocol.ApplyWorkerInfoHeaders(request, protocol.WorkerInfo{
		Identity: identity, BuildID: buildID, WorkflowCapabilities: program.CurrentWLangCapabilities(),
	})
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	text, _ := io.ReadAll(response.Body)
	if out != nil && response.StatusCode == http.StatusOK {
		if err := json.Unmarshal(text, out); err != nil {
			t.Fatal(err)
		}
	}
	return response.StatusCode, strings.TrimSpace(string(text))
}

// Workflow Worker 的 identity 与 build id 在领取时按列宽（191）校验。超长的 Worker 领不到任务，Run 不受影响；
// 191 字符的 Worker 能完成增量上报并绑定 sticky 会话，Activity 的开始请求记下同样长度的 identity。
func TestWorkerIdentityLengthIsCheckedWhenTasksAreTaken(t *testing.T) {
	t.Parallel()
	server, url := newRuntimeHTTPServer(t)
	registerActivityRoutes(t, server, "work")
	registerReturnWorkflow(t, server, protocol.DefaultNamespace, "identity-flow")
	runID, err := startedRunID(server.StartWorkflow(context.Background(), "", "identity-flow", "identity-1", "", nil))
	if err != nil {
		t.Fatal(err)
	}
	long, fits := strings.Repeat("w", 192), strings.Repeat("w", 191)
	poll := map[string]any{"timeout_millis": 2000}
	for name, worker := range map[string][2]string{"identity": {long, "b"}, "build id": {"w", long}} {
		code, text := postAsWorker(t, url, "/runtime/workflow-task/poll", worker[0], worker[1], poll, nil)
		if code != http.StatusBadRequest || !strings.Contains(text, "has 192 characters, the limit is 191") {
			t.Fatalf("poll with an overlong %s = %d %q", name, code, text)
		}
	}

	var lease protocol.TaskLease
	if code, text := postAsWorker(t, url, "/runtime/workflow-task/poll", fits, fits, poll, &lease); code != http.StatusOK {
		t.Fatalf("poll = %d %q", code, text)
	}
	var activation historypkg.WorkflowActivation
	if code, text := postAsWorker(t, url, "/runtime/workflow-task/activation", fits, fits, map[string]any{
		"task_token": lease.Task.TaskToken, "activation_id": historypkg.WorkflowActivationID(lease.Task),
		"execution_generation": lease.Task.ExecutionGeneration,
	}, &activation); code != http.StatusOK {
		t.Fatalf("activation = %d %q", code, text)
	}
	commands := []historypkg.Command{{Type: historypkg.CmdScheduleActivity, ActivityID: "a", ActivityType: "work", StartToCloseTimeout: time.Minute}}
	digest, err := historypkg.DigestCommands(commands)
	if err != nil {
		t.Fatal(err)
	}
	if code, text := postAsWorker(t, url, "/runtime/workflow-task/complete-activation", fits, fits, map[string]any{
		"task_token": lease.Task.TaskToken, "commands": commands, "activation": historypkg.ActivationResult{
			ActivationID: activation.ActivationID, ExecutionGeneration: activation.ExecutionGeneration, Commands: commands,
			AppliedThroughEventID: activation.ThroughEventID, ActivatedThroughEventID: activation.ThroughEventID, CommandDigest: digest,
		},
	}, nil); code != http.StatusOK {
		t.Fatalf("complete activation = %d %q", code, text)
	}

	var activity protocol.TaskLease
	if code, text := postAsWorker(t, url, "/runtime/activity/poll", "w", "b",
		map[string]any{"task_queue": protocol.DefaultActivityTaskQueue, "timeout_millis": 2000}, &activity); code != http.StatusOK {
		t.Fatalf("poll activity = %d %q", code, text)
	}
	begin := func(identity string) (int, string) {
		return postRuntime(t, url, "/runtime/activity/begin", map[string]any{
			"task_token": activity.Task.TaskToken, "worker_identity": identity, "worker_build_id": identity})
	}
	if code, text := begin(long); code != http.StatusBadRequest || !strings.Contains(text, "the limit is 191") {
		t.Fatalf("begin with an overlong identity = %d %q", code, text)
	}
	if code, text := begin(fits); code != http.StatusOK || !strings.Contains(text, `"execute":true`) {
		t.Fatalf("begin = %d %q", code, text)
	}
	if state, err := server.GetWorkflowExecutionState(runID); err != nil || state.Blocked.Blocked {
		t.Fatalf("state = %+v, %v", state, err)
	}
}

// Workflow 命令里超长的 Timer ID、子 Workflow ID、Activity Type、Task Queue：Workflow Task 记为失败，Run 显示
// Blocked，命令不落库。没有校验时提交以 MySQL 1406 失败，Worker 反复重试同一批命令、Run 不显示 Blocked。
func TestOverlongWorkflowCommandIdentifiersBlockRun(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("x", 200)
	for name, tc := range map[string]struct {
		command historypkg.Command
		cause   string
	}{
		"timer id":      {historypkg.Command{Type: historypkg.CmdScheduleTimer, TimerID: long, Delay: time.Hour}, execution.WorkflowTaskFailedCauseBadStartTimerAttributes},
		"child id":      {historypkg.Command{Type: historypkg.CmdStartChildWorkflow, ChildID: long, WorkflowType: "length-flow"}, execution.WorkflowTaskFailedCauseBadStartChildWorkflowAttributes},
		"activity type": {historypkg.Command{Type: historypkg.CmdScheduleActivity, ActivityID: "a", ActivityType: long, StartToCloseTimeout: time.Minute}, execution.WorkflowTaskFailedCauseBadScheduleActivityAttributes},
		"task queue":    {historypkg.Command{Type: historypkg.CmdScheduleActivity, ActivityID: "a", ActivityType: "work", TaskQueue: long, StartToCloseTimeout: time.Minute}, execution.WorkflowTaskFailedCauseBadScheduleActivityAttributes},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			stores := newWorkflowStores(t)
			server := assembly.NewServer(assembly.Options{
				Stores: stores, WorkflowQueue: memory.NewTaskQueue(16), ActivityRouter: memory.NewActivityQueueRouter(16),
			})
			defer server.Stop()
			registerActivityRoutes(t, server, "work")
			registerReturnWorkflow(t, server, protocol.DefaultNamespace, "length-flow")
			runID, err := startedRunID(server.StartWorkflow(ctx, "", "length-flow", "length-"+strings.ReplaceAll(name, " ", "-"), "", nil))
			if err != nil {
				t.Fatal(err)
			}
			wftID := openWorkflowTaskID(t, server, runID)
			if err := server.HandleWorkflowTaskCompleted(workflowTaskContext(t, ctx, server, stores.Executions, runID, wftID), runID, wftID, []historypkg.Command{tc.command}, ""); err != nil {
				t.Fatalf("complete workflow task = %v", err)
			}
			state, err := server.GetWorkflowExecutionState(runID)
			if err != nil {
				t.Fatal(err)
			}
			if blocked := state.BlockedInfo(); !blocked.Blocked || blocked.Cause != tc.cause {
				t.Fatalf("blocked info = %+v, want cause %s", blocked, tc.cause)
			}
			events, err := server.GetEvents(runID)
			if err != nil {
				t.Fatal(err)
			}
			for _, event := range events {
				switch event.EventType() {
				case historypkg.EventTimerScheduled, historypkg.EventActivityScheduled, historypkg.EventChildWorkflowStarted:
					t.Fatalf("rejected command was recorded: %s", event.EventType())
				}
			}
		})
	}
}
