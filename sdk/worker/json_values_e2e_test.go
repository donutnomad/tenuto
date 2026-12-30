package worker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math/big"
	"net/http"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/internal/executor/interpreter"
	"github.com/donutnomad/tenuto/internal/jsonvalue"
	"github.com/donutnomad/tenuto/program"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/protocol/runtimeapi"
	"github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/worker"
	"github.com/donutnomad/tenuto/sdk/worker/testdata/jsonflow/flows"
	"github.com/donutnomad/tenuto/sdk/worker/testdata/jsonflow/kinds"
	"github.com/shopspring/decimal"
)

// jsonFlowConfigs 按 lang 生成 testdata/jsonflow/flows 的 Workflow 配置。
func jsonFlowConfigs(t *testing.T, lang string) map[string]*program.WorkflowConfig {
	t.Helper()
	plan, err := sdkgen.Scan("testdata/jsonflow/flows")
	if err != nil {
		t.Fatal(err)
	}
	plan.Lang = lang
	result, err := sdkgen.Generate(plan)
	if err != nil {
		t.Fatal(err)
	}
	configs := map[string]*program.WorkflowConfig{}
	for _, config := range result.Workflows {
		configs[config.Type] = config
	}
	return configs
}

// exactJSON 是 v 按 Go 编码、数字保持精确值的规范写法，两个值的写法相同即 JSON 值相同。
func exactJSON(t *testing.T, v any) string {
	t.Helper()
	raw, err := jsonvalue.MarshalUser(v)
	if err != nil {
		t.Fatal(err)
	}
	var tree any
	if err := jsonvalue.Unmarshal(raw, &tree); err != nil {
		t.Fatal(err)
	}
	out, err := json.Marshal(tree)
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}

// rawHistory 是 Server 原样返回的 History：经 Client 读到的 map 里超长数字已经是 float64。
func rawHistory(t *testing.T, ctx context.Context, hostPort, workflowID, runID string) []historypkg.Event {
	t.Helper()
	body, err := json.Marshal(runtimeapi.WorkflowRuntimeHistoryPageRequest{
		WorkflowID: workflowID, HistoryPageRequest: runtimeapi.HistoryPageRequest{RunID: runID, PageSize: 1000},
	})
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, hostPort+runtimeapi.WorkflowRuntimeHistoryPagePath, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	var page struct {
		Events []historypkg.Event `json:"events"`
	}
	if err := jsonvalue.Unmarshal(raw, &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Events) == 0 {
		t.Fatalf("history page: %s", raw)
	}
	return page.Events
}

// 自带编码的类型与接口经 Activity、ContinueAsNew、SideEffect、channel、Selector、子 Workflow、Signal、Update 与 Query
// 到达各处时 JSON 值不变；换一个没有缓存的 Worker 从 History 重放，以及用 Trace 的重放代码重放，结果相同。
func TestJSONValuesE2E(t *testing.T) {
	for _, lang := range []string{program.WLangLanguageV1, program.WLangLanguageV2} {
		t.Run(lang, func(t *testing.T) {
			t.Parallel()
			testJSONValues(t, lang)
		})
	}
}

func testJSONValues(t *testing.T, lang string) {
	hostPort, stop := startExampleServer()
	t.Cleanup(stop)
	c, err := client.Dial(client.Options{HostPort: hostPort, JSONUnmarshalers: kinds.Unmarshalers})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)

	configs := jsonFlowConfigs(t, lang)
	for _, config := range configs {
		// json.map 只经手 map[string]any，没有用到新类型。
		if wantV2 := config.Type == "json.map"; wantV2 != (config.Program.Schema == program.WLangProgramSchemaV2) {
			t.Fatalf("%s schema = %s", config.Type, config.Program.Schema)
		}
	}
	registry := activity.NewRegistry()
	if err := activity.RegisterActivityOnQueue(registry, "json", "json.echo", kinds.Echo); err != nil {
		t.Fatal(err)
	}
	if err := activity.RegisterActivityOnQueue(registry, "json", "json.fail", kinds.Fail); err != nil {
		t.Fatal(err)
	}
	var definitions []registration.Definition
	for _, config := range configs {
		definitions = append(definitions, definitionFor(t, config))
	}
	start := func() *worker.Worker {
		return startE2EWorker(t, ctx, c, worker.Options{
			Workflows:  definitions,
			Activities: registry, BuildID: "json-" + lang,
		})
	}
	first := start()

	wide, _ := new(big.Int).SetString("-123456789012345678901234567890", 10)
	var raw kinds.Raw
	if err := raw.UnmarshalJSON([]byte(`{"b":1.5,"a":[12345678901234567890123,0.1234567890123456789012345,"<x>",null]}`)); err != nil {
		t.Fatal(err)
	}
	payload := kinds.Payload{
		Wide: wide, Value: *wide, Raw: raw, Method: kinds.Card{Number: "1234"},
		Price:   decimal.RequireFromString("12.345678901234567890123456789"),
		List:    []*big.Int{wide, nil},
		Values:  []big.Int{*wide},
		ByName:  map[string]kinds.Raw{"k": raw},
		Methods: []kinds.Method{kinds.Card{Number: "5"}, nil},
	}
	want := exactJSON(t, payload)

	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "json"}, "json.flow", flows.Input{Payload: payload})
	if err != nil {
		t.Fatal(err)
	}
	// 第二代 Run 等在 Signal 上之后换 Worker。
	var runID string
	for {
		description, err := c.DescribeWorkflowExecution(ctx, run.GetID(), "")
		if err != nil {
			t.Fatal(err)
		}
		runID = description.RunID
		childDone, parked := false, false
		events := rawHistory(t, ctx, hostPort, run.GetID(), runID)
		for _, event := range events {
			if event.EventType() == historypkg.EventChildWorkflowCompleted {
				childDone = true
			}
			parked = parked || childDone && event.EventType() == historypkg.EventWorkflowTaskCompleted
			if event.WorkflowTaskFailed != nil {
				t.Fatalf("workflow task failed: %+v", event.WorkflowTaskFailed)
			}
		}
		if parked {
			break
		}
		select {
		case <-ctx.Done():
			last, _ := json.Marshal(events[len(events)-1])
			t.Fatalf("workflow did not reach the signal: %d events, last %s", len(events), last)
		case <-time.After(50 * time.Millisecond):
		}
	}
	first.Stop()
	start()

	check := func(name string, got any, want string) {
		t.Helper()
		if text := exactJSON(t, got); text != want {
			t.Errorf("%s = %s\nwant %s", name, text, want)
		}
	}
	value, err := c.QueryWorkflow(ctx, run.GetID(), "", "state")
	if err != nil {
		t.Fatal(err)
	}
	var state struct {
		Activity kinds.Payload
		Raw      kinds.Raw
		Update   *big.Int
	}
	if err := value.Get(&state); err != nil {
		t.Fatal(err)
	}
	check("query activity", state.Activity, want)
	check("query raw", state.Raw, exactJSON(t, raw))

	other := new(big.Int).Mul(wide, wide)
	update := func(name string, result any, args ...any) {
		t.Helper()
		handle, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
			WorkflowID: run.GetID(), UpdateName: name, Args: args, WaitForStage: client.WorkflowUpdateStageCompleted,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := handle.Get(ctx, result); err != nil {
			t.Fatalf("update %s: %v", name, err)
		}
	}
	var previous *big.Int
	update("swap", &previous, other)
	if previous != nil {
		t.Errorf("first swap returned %v", previous)
	}
	update("swap", &previous, nil)
	check("second swap", previous, other.String())
	var updated kinds.Payload
	update("set", &updated, payload)
	check("set", updated, want)

	if err := c.SignalWorkflow(ctx, run.GetID(), "", "go", payload); err != nil {
		t.Fatal(err)
	}
	var seen flows.Seen
	if err := run.Get(ctx, &seen); err != nil {
		t.Fatal(err)
	}
	for name, got := range map[string]kinds.Payload{
		"activity": seen.Activity, "signal": seen.Signal, "child": seen.Child, "side effect": seen.Side,
		"mutable side effect": seen.Mutable, "channel": seen.Channel, "selector": seen.Selected,
	} {
		check(name, got, want)
	}
	check("unset", seen.Unset, exactJSON(t, kinds.Payload{}))
	check("update", seen.Update, wide.String())
	check("local slice", seen.Local, exactJSON(t, []*big.Int{wide, nil, nil}))
	check("local map", seen.ByName, exactJSON(t, map[string]kinds.Raw{"a": raw}))
	check("local interfaces", seen.Methods, exactJSON(t, []kinds.Method{payload.Method, nil, nil}))
	if seen.Generated != 1 {
		t.Errorf("generation = %d", seen.Generated)
	}

	checkReplays(t, ctx, configs["json.flow"], rawHistory(t, ctx, hostPort, run.GetID(), runID))

	direct, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "json-values"}, "json.values", flows.Input{Payload: payload, ID: "json-values"})
	if err != nil {
		t.Fatal(err)
	}
	var values flows.Values
	if err := direct.Get(ctx, &values); err != nil {
		t.Fatal(err)
	}
	for name, got := range map[string]any{"side": values.Side, "side value": values.SideValue, "mutable": values.Mutable,
		"channel": values.Channel, "selector": values.Selected, "detail": values.Detail} {
		check(name, got, wide.String())
	}
	total := payload.Price.Add(payload.Price).Sub(decimal.NewFromInt(3))
	check("decimal methods", values.Total, exactJSON(t, total.Mul(total)))
	check("big.Int methods", values.Big, new(big.Int).Mul(wide, big.NewInt(-3)).String())
	check("side raw", values.SideRaw, exactJSON(t, raw))
	check("channel raw", values.ChannelRaw, exactJSON(t, raw))
	check("mutable method", values.MutableMethod, exactJSON(t, payload.Method))
	check("detail payload", values.DetailPayload, want)
	check("activity failure detail", values.Failed, exactJSON(t, kinds.Direct{Wide: wide, Raw: raw}))
	// History 保存原文；解码进 map[string]any 的超长数字与 Go 一样是 float64。
	untyped := exactJSON(t, map[string]any{"wide": wide, "raw": raw, "list": []any{wide, payload.Method}})
	history := rawHistory(t, ctx, hostPort, "json-values", "")
	check("map in history", history[len(history)-1].WorkflowCompleted.Output["Map"], untyped)
	var plain map[string]any
	if err := jsonvalue.UnmarshalUser([]byte(untyped), &plain, nil); err != nil {
		t.Fatal(err)
	}
	check("map", values.Map, exactJSON(t, plain))
	check("child map", values.Child, exactJSON(t, plain))
	check("external signal", values.External, want)
	check("update with start", values.Updated, want)
	checkReplays(t, ctx, configs["json.values"], rawHistory(t, ctx, hostPort, "json-values", ""))
}

// checkReplays 用 Trace 页的重放代码与没有缓存的解释器各重放一次已完成的 History，输出必须与记录的一致。
func checkReplays(t *testing.T, ctx context.Context, config *program.WorkflowConfig, events []historypkg.Event) {
	t.Helper()
	output := exactJSON(t, events[len(events)-1].WorkflowCompleted.Output)
	programJSON, err := json.Marshal(config.Program)
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := interpreter.ReplayWLangForDebug(ctx, programJSON, events, nil)
	if err != nil {
		t.Fatalf("%s trace replay: %v", config.Type, err)
	}
	if !replayed.Closed {
		t.Errorf("%s trace replay did not close: %+v", config.Type, replayed.Waits)
	}
	last := len(events) - 1
	for last > 0 && events[last].WorkflowTaskCompleted == nil {
		last--
	}
	commands, err := interpreter.NewWorkflowExecutor(config, events[:last]).Execute()
	if err != nil {
		t.Fatalf("%s cold replay: %v", config.Type, err)
	}
	if len(commands) != 1 || exactJSON(t, commands[0].Output) != output {
		t.Errorf("%s cold replay commands = %+v\nwant output %s", config.Type, commands, output)
	}
}
