package worker_test

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/internal/executor/interpreter"
	"github.com/donutnomad/tenuto/program"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/worker"
	"github.com/donutnomad/tenuto/sdk/worker/testdata/typeflow/acts"
	"github.com/donutnomad/tenuto/sdk/worker/testdata/typeflow/money"
	"github.com/donutnomad/tenuto/sdk/worker/testdata/typeflow/types"
	"github.com/donutnomad/tenuto/sdk/workflowtype"
	"github.com/donutnomad/tenuto/server/app/assembly"
	"github.com/donutnomad/tenuto/server/http/runtimehttp"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// typeFlowDefinitions 按声明包生成 testdata/typeflow/flows 的 Workflow 定义。
func typeFlowDefinitions(t *testing.T, lang string) ([]registration.Definition, map[string]*program.WorkflowConfig) {
	t.Helper()
	declared, err := sdkgen.LoadTypes([]string{"testdata/typeflow/types"})
	if err != nil {
		t.Fatal(err)
	}
	// 提交的声明包产物与生成器现在写出的一致。
	scanned, err := sdkgen.Scan("testdata/typeflow/types")
	if err != nil {
		t.Fatal(err)
	}
	if committed, err := os.ReadFile(scanned.Bridges[0].Path); err != nil || string(committed) != string(scanned.Bridges[0].Content) {
		t.Fatalf("testdata/typeflow/types/wl_gen.go is stale (err = %v)", err)
	}
	plan, err := sdkgen.Scan("testdata/typeflow/flows")
	if err != nil {
		t.Fatal(err)
	}
	plan.Lang, plan.Types = lang, declared
	result, err := sdkgen.Generate(plan)
	if err != nil {
		t.Fatal(err)
	}
	var definitions []registration.Definition
	configs := map[string]*program.WorkflowConfig{}
	for _, config := range result.Workflows {
		definitions = append(definitions, definitionFor(t, config))
		configs[config.Type] = config
	}
	return definitions, configs
}

func startTypedServer(t *testing.T) string {
	t.Helper()
	return serveTypes(t, assembly.Stores{Executions: memory.NewExecutionManager()}, types.Types()...)
}

func serveTypes(t *testing.T, stores assembly.Stores, declared ...workflowtype.Type) string {
	t.Helper()
	set, err := workflowtype.NewSet(declared...)
	if err != nil {
		t.Fatal(err)
	}
	server := assembly.NewServer(assembly.Options{
		Stores:        stores,
		WorkflowQueue: memory.NewTaskQueue(64), ActivityRouter: memory.NewActivityQueueRouter(64),
		WorkflowTypes: set,
	})
	httpServer := httptest.NewServer(runtimehttp.NewRuntimeHTTPHandler(server))
	t.Cleanup(func() {
		httpServer.CloseClientConnections()
		httpServer.Close()
		server.Stop()
	})
	return httpServer.URL
}

func dialTyped(t *testing.T, hostPort string) (context.Context, client.Client) {
	t.Helper()
	c, err := client.Dial(client.Options{HostPort: hostPort})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	return ctx, c
}

func typeActivities(t *testing.T) *activity.Registry {
	t.Helper()
	registry := activity.NewRegistry()
	for name, err := range map[string]error{
		"types.quote":  activity.RegisterActivityOnQueue(registry, "types", "types.quote", acts.Price),
		"types.broken": activity.RegisterActivityOnQueue(registry, "types", "types.broken", acts.Broken),
	} {
		if err != nil {
			t.Fatal(name, err)
		}
	}
	return registry
}

type typeFlowResult struct {
	Total, Scaled, Child, Side, Channel, Parsed, Times money.Amount
	Text                                               string
	Exact                                              string
	Whole                                              string `json:"-"`
	Errors                                             []string
}

// 声明类型经 Activity、Signal、Update、子 Workflow 与 Query 往返，方法在 Workflow 里执行；换一个没有缓存的 Worker
// 从 History 重放后结果相同。
func TestDeclaredTypesE2E(t *testing.T) {
	for _, lang := range []string{program.WLangLanguageV1, program.WLangLanguageV2} {
		t.Run(lang, func(t *testing.T) {
			t.Parallel()
			testDeclaredTypes(t, lang)
		})
	}
}

// checkTypedReplay 用 Console 单步重放的代码执行 History：登记了类型时走完，没有登记时报出缺少的签名。
func checkTypedReplay(t *testing.T, ctx context.Context, config *program.WorkflowConfig, events []historypkg.Event) {
	t.Helper()
	data, err := json.Marshal(config.Program)
	if err != nil {
		t.Fatal(err)
	}
	set, err := workflowtype.NewSet(types.Types()...)
	if err != nil {
		t.Fatal(err)
	}
	result, err := interpreter.Host{Types: set}.ReplayWLangForDebug(ctx, data, events, nil)
	if err != nil || !result.Closed {
		t.Fatalf("replay: closed = %v, err = %v", result.Closed, err)
	}
	if _, err := interpreter.ReplayWLangForDebug(ctx, data, events, nil); err == nil || !strings.Contains(err.Error(), "money.Amount.Add(") {
		t.Fatalf("replay without types: err = %v", err)
	}
}

func testDeclaredTypes(t *testing.T, lang string) {
	hostPort := startTypedServer(t)
	ctx, c := dialTyped(t, hostPort)
	definitions, configs := typeFlowDefinitions(t, lang)
	options := worker.Options{
		Workflows: definitions, WorkflowTypes: types.Types(),
		Activities: typeActivities(t), BuildID: "types-" + lang,
	}
	first := startE2EWorker(t, ctx, c, options)

	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "types"}, "types.flow",
		map[string]any{"Price": money.FromCents(500), "Count": 2})
	if err != nil {
		t.Fatal(err)
	}
	// 两个 Activity 之后 Run 等在 Signal 上。
	for {
		completed := 0
		for _, event := range rawHistory(t, ctx, hostPort, run.GetID(), run.GetRunID()) {
			switch {
			case event.EventType() == historypkg.EventActivityCompleted:
				completed++
			case event.WorkflowTaskFailed != nil:
				t.Fatalf("workflow task failed: %+v", event.WorkflowTaskFailed)
			}
		}
		if completed == 2 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("the activities did not complete")
		case <-time.After(50 * time.Millisecond):
		}
	}
	handle, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID: run.GetID(), UpdateName: "add", WaitForStage: client.WorkflowUpdateStageCompleted,
		Args: []any{map[string]any{"Amount": money.FromCents(25)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var updated struct{ Amount money.Amount }
	if err := handle.Get(ctx, &updated); err != nil || updated.Amount != money.FromCents(625) {
		t.Fatalf("update = %v, err = %v", updated.Amount, err)
	}

	// 换一个 Worker：之后的 Workflow Task 从头重放。
	first.Stop()
	startE2EWorker(t, ctx, c, options)

	value, err := c.QueryWorkflow(ctx, run.GetID(), "", "total", map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	var queried struct {
		Total money.Amount `json:"total"`
		Text  string       `json:"text"`
	}
	if err := value.Get(&queried); err != nil || queried.Total != money.FromCents(625) || queried.Text != "usd625" {
		t.Fatalf("query = %+v, err = %v", queried, err)
	}
	if err := c.SignalWorkflow(ctx, run.GetID(), "", "tip", map[string]any{"Amount": money.FromCents(100)}); err != nil {
		t.Fatal(err)
	}
	var result typeFlowResult
	if err := run.Get(ctx, &result); err != nil {
		t.Fatal(err)
	}
	checkTypedReplay(t, ctx, configs["types.flow"], rawHistory(t, ctx, hostPort, run.GetID(), run.GetRunID()))

	// 解码不了的输入让 Run 失败，而不是到第一次调用方法时才发现。
	bad, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "bad"}, "types.double", map[string]any{"Amount": "zzz"})
	if err != nil {
		t.Fatal(err)
	}
	if err := bad.Get(ctx, nil); err == nil || !strings.Contains(err.Error(), "not an amount") {
		t.Fatalf("bad input: err = %v", err)
	}
	got := exactJSON(t, result)
	for _, want := range []string{
		`"Total":"c724"`, `"Text":"usd724"`, `"Scaled":"c1087"`, `"Child":"c1450"`, `"Side":"c7"`, `"Channel":"c9"`,
		`"Parsed":"c42"`, `"Times":"c1450"`, `"Exact":"8.25"`, "not an amount: nope", "bad amount x",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("result lacks %s: %s", want, got)
		}
	}
}

// 没有登记声明类型的 Server 拒绝注册，报出缺少的签名。
func TestDeclaredTypesUnregisteredServer(t *testing.T) {
	t.Parallel()
	hostPort, stop := startExampleServer()
	t.Cleanup(stop)
	ctx, c := dialTyped(t, hostPort)
	definitions, _ := typeFlowDefinitions(t, "")
	w, err := worker.New(c, worker.Options{Workflows: definitions, WorkflowTypes: types.Types(), BuildID: "types"})
	if err != nil {
		t.Fatal(err)
	}
	w.Start(ctx)
	t.Cleanup(w.Stop)
	err = w.WaitReady(ctx)
	if err == nil || !strings.Contains(err.Error(), "money.Amount.Add(") || !strings.Contains(err.Error(), "WithTypes") {
		t.Fatalf("WaitReady = %v, want the missing signatures", err)
	}
}

// 没有登记的 Worker 领不到这种 Run 的任务，其他 Workflow 照常执行。
func TestDeclaredTypesUnregisteredWorker(t *testing.T) {
	t.Parallel()
	hostPort := startTypedServer(t)
	ctx, c := dialTyped(t, hostPort)
	plain := e2eDefinition(t, "types.plain", "Plain", `package p

import "github.com/donutnomad/tenuto/sdk/workflow"

func Plain(ctx workflow.Context, in map[string]any) (map[string]any, error) { return in, nil }
`)
	definitions, _ := typeFlowDefinitions(t, "")
	registrar := startE2EWorker(t, ctx, c, worker.Options{
		Workflows: append(definitions, plain), WorkflowTypes: types.Types(), BuildID: "types",
	})
	registrar.Stop()
	startE2EWorker(t, ctx, c, worker.Options{BuildID: "untyped"})

	typed, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "typed"}, "types.double",
		map[string]any{"Amount": money.FromCents(1)})
	if err != nil {
		t.Fatal(err)
	}
	other, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "other"}, "types.plain", map[string]any{"n": "1"})
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := other.Get(ctx, &out); err != nil {
		t.Fatal(err)
	}
	for _, event := range rawHistory(t, ctx, hostPort, typed.GetID(), typed.GetRunID()) {
		if event.EventType() == historypkg.EventWorkflowTaskStarted {
			t.Fatal("a Worker without the types started the task")
		}
	}
	startE2EWorker(t, ctx, c, worker.Options{WorkflowTypes: types.Types(), BuildID: "types"})
	var doubled struct{ Amount money.Amount }
	if err := typed.Get(ctx, &doubled); err != nil || doubled.Amount != money.FromCents(2) {
		t.Fatalf("doubled = %v, err = %v", doubled.Amount, err)
	}
}

// 换成没有登记类型的 Server（比如回滚）之后，已有 Run 的 Query 报出缺少的签名，Run 不受影响。
func TestDeclaredTypesQueryWithoutTypes(t *testing.T) {
	t.Parallel()
	stores := assembly.Stores{Executions: memory.NewExecutionManager(), Configs: memory.NewDefinitionRepository()}
	hostPort := serveTypes(t, stores, types.Types()...)
	ctx, c := dialTyped(t, hostPort)
	definitions, _ := typeFlowDefinitions(t, "")
	typed := startE2EWorker(t, ctx, c, worker.Options{Workflows: definitions, WorkflowTypes: types.Types(), BuildID: "types"})
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "types"}, "types.flow", map[string]any{"Price": money.FromCents(500), "Count": 2})
	if err != nil {
		t.Fatal(err)
	}
	// 第一个 Workflow Task 完成后 Query 的 handler 才登记好。
	for {
		_, err := c.QueryWorkflow(ctx, run.GetID(), "", "total", map[string]any{})
		if err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(err)
		case <-time.After(20 * time.Millisecond):
		}
	}
	typed.Stop()

	_, untyped := dialTyped(t, serveTypes(t, stores))
	if _, err := untyped.QueryWorkflow(ctx, run.GetID(), "", "total", map[string]any{}); err == nil || !strings.Contains(err.Error(), "money.Amount.Add(") {
		t.Fatalf("query without types: err = %v", err)
	}
	if _, err := c.QueryWorkflow(ctx, run.GetID(), "", "total", map[string]any{}); err != nil {
		t.Fatalf("query with types: %v", err)
	}
}
