package worker_test

import (
	"context"
	jsonv1 "encoding/json"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/program"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/worker"
	"github.com/donutnomad/tenuto/sdk/worker/testdata/wholeflow/kinds"
)

// 自带编码的类型与有方法的接口整个作为输入与结果：写出 object 时原样往返，否则报出类型。
func TestWholeOpaqueValuesE2E(t *testing.T) {
	t.Parallel()
	// 翻译会 chdir，两个语义级别在并行子测试之前依次生成。
	byLang := map[string]map[string]*program.WorkflowConfig{}
	for _, lang := range []string{program.WLangLanguageV1, program.WLangLanguageV2} {
		plan, err := sdkgen.Scan("testdata/wholeflow/flows")
		if err != nil {
			t.Fatal(err)
		}
		plan.Lang = lang
		result, err := sdkgen.Generate(plan)
		if err != nil {
			t.Fatal(err)
		}
		byLang[lang] = map[string]*program.WorkflowConfig{}
		for _, config := range result.Workflows {
			byLang[lang][config.Type] = config
		}
	}
	for lang, configs := range byLang {
		t.Run(lang, func(t *testing.T) {
			t.Parallel()
			testWholeOpaqueValues(t, lang, configs)
		})
	}
}

func testWholeOpaqueValues(t *testing.T, lang string, configs map[string]*program.WorkflowConfig) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	hostPort, shutdown := startExampleServer()
	t.Cleanup(shutdown)
	unmarshalers := json.UnmarshalFromFunc(func(decoder *jsontext.Decoder, shape *kinds.Shape) error {
		var square kinds.Square
		if err := json.UnmarshalDecode(decoder, &square); err != nil {
			return err
		}
		*shape = square
		return nil
	})
	c, err := client.Dial(client.Options{HostPort: hostPort, JSONUnmarshalers: unmarshalers})
	if err != nil {
		t.Fatal(err)
	}
	registry := activity.NewRegistry()
	for _, err := range []error{
		activity.RegisterActivityOnQueue(registry, "whole", "whole.doc", kinds.MakeDoc),
		activity.RegisterActivityOnQueue(registry, "whole", "whole.calendar", kinds.MakeCalendar),
		activity.RegisterActivityOnQueue(registry, "whole", "whole.sealed", kinds.MakeSealed),
		activity.RegisterActivityOnQueue(registry, "whole", "whole.none", kinds.MakeNone),
		activity.RegisterActivityOnQueue(registry, "whole", "whole.shape", kinds.MakeShape),
		activity.RegisterActivityOnQueue(registry, "whole", "whole.loose", kinds.MakeLoose),
		activity.RegisterActivityOnQueue(registry, "whole", "whole.request", kinds.MakeRequest),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	var definitions []registration.Definition
	for _, config := range configs {
		definitions = append(definitions, definitionFor(t, config))
	}
	startE2EWorker(t, ctx, c, worker.Options{BuildID: "whole-" + lang, Workflows: definitions, Activities: registry})

	run := func(id, workflowType string, input, out any) error {
		t.Helper()
		started, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id}, workflowType, input)
		if err != nil {
			t.Fatalf("start %s: %v", workflowType, err)
		}
		waiting, stop := context.WithTimeout(ctx, 30*time.Second)
		defer stop()
		return started.Get(waiting, out)
	}

	const wide = `{"n":123456789012345678901234567890}`
	var doc kinds.Doc
	if err := run("doc", "whole.start", kinds.NewDoc(`{"input":987654321098765432109876543210}`), &doc); err != nil {
		t.Fatal(err)
	}
	if doc.Text() != wide {
		t.Errorf("doc = %s", doc.Text())
	}
	history := rawHistory(t, ctx, hostPort, "doc", "")
	checkReplays(t, ctx, configs["whole.doc"], history)
	if got := exactJSON(t, history[0].WorkflowStarted.Input); got != `{"input":987654321098765432109876543210}` {
		t.Errorf("continued input = %s", got)
	}

	var sealed *kinds.Sealed
	if err := run("sealed", "whole.sealed", map[string]any{}, &sealed); err != nil {
		t.Fatal(err)
	}
	if sealed == nil || sealed.Number() != "123456789012345678901234567890" {
		t.Errorf("sealed = %+v", sealed)
	}
	checkReplays(t, ctx, configs["whole.sealed"], rawHistory(t, ctx, hostPort, "sealed", ""))

	var none *kinds.Doc
	if err := run("none", "whole.none", map[string]any{}, &none); err != nil || none != nil {
		t.Errorf("none = %v, %v", none, err)
	}

	var dates map[string]any
	if err := run("calendar", "whole.calendar", map[string]any{}, &dates); err != nil {
		t.Fatal(err)
	}
	const day = `"2026-01-02T03:04:05.000000006Z"`
	if got, want := exactJSON(t, dates), `{"day":`+day+`,"days":[`+day+`],"made":{"day":`+day+`,"days":[`+day+`]}}`; got != want {
		t.Errorf("dates = %s, want %s", got, want)
	}
	checkReplays(t, ctx, configs["whole.calendar"], rawHistory(t, ctx, hostPort, "calendar", ""))

	var relayed *kinds.Doc
	if err := run("relay", "whole.relay", map[string]any{}, &relayed); err != nil || relayed != nil {
		t.Errorf("relayed = %v, %v", relayed, err)
	}

	var shape kinds.Shape
	if err := run("shape", "whole.shape", kinds.Square{Side: jsonv1.Number("1")}, &shape); err != nil {
		t.Fatal(err)
	}
	if square, ok := shape.(kinds.Square); !ok || square.Side != "123456789012345678901234567890" {
		t.Errorf("shape = %#v", shape)
	}
	checkReplays(t, ctx, configs["whole.shape"], rawHistory(t, ctx, hostPort, "shape", ""))

	// Activity 结果写不出 object：不重试，Workflow 收到失败。
	err = run("bad-activity", "whole.bad.activity", map[string]any{}, nil)
	if err == nil || !strings.Contains(err.Error(), "kinds.Loose encodes as [1]; the value on the wire must be a JSON object") {
		t.Errorf("activity error = %v", err)
	}
	// Workflow 结果写不出 object：与结果的其他编码错误一样，Run 失败。
	err = run("bad-result", "whole.bad.result", map[string]any{}, nil)
	if err == nil || !strings.Contains(err.Error(), "kinds.Loose: the value on the wire must be a JSON object, got [2]") {
		t.Errorf("result error = %v", err)
	}
	// 子 Workflow 输入写不出 object：Workflow Task 失败，Run 停在运行中。
	const want = "child workflow whole.echo input: the value on the wire must be a JSON object, got [3]"
	if _, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "bad-child"}, "whole.bad.child", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	reason := ""
	for deadline := time.Now().Add(30 * time.Second); reason == ""; time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("bad child: no failed Workflow Task")
		}
		for _, event := range rawHistory(t, ctx, hostPort, "bad-child", "") {
			if event.EventType() == historypkg.EventWorkflowTaskFailed {
				reason = event.WorkflowTaskFailed.Reason
				break
			}
		}
	}
	if !strings.Contains(reason, want) {
		t.Errorf("reason = %s", reason)
	}

	if _, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "bad-start"}, "whole.doc", kinds.Loose("[4]")); err == nil || !strings.Contains(err.Error(), "must encode as a JSON object, got kinds.Loose") {
		t.Errorf("start error = %v", err)
	}
}
