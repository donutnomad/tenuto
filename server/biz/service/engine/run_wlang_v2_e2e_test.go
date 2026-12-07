package engine_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/service/engine"
)

// wflang/v2 的端到端样例：具名类型、any 容器、int 与 int64 混用、指针比较、nil slice，由生成器 -lang=v2 生成，
// 在 memory 后端经 WorkflowWorker 执行，结果与原生 Go 的语义相同（期望值按 Go 规则手工推出）。
const v2SampleSource = `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

type Status string

type Prio int

type Input struct {
	Status  Status
	Prio    Prio
	Count   int
	Big     int64
	ByState map[Status]int
	Tags    []Status
}

type Output struct {
	SameInAny bool
	Stored    bool
	Total     int64
	Named     string
	Pointers  bool
	NilSlice  bool
	Lookup    int
	Kinds     []string
	Clock     bool
}

func Flow(ctx workflow.Context, in Input) (Output, error) {
	var out Output

	var a any = in.Status
	var b any = "paid"
	out.SameInAny = a == b

	box := map[string]any{"s": in.Status, "n": in.Count, "b": in.Big}
	_, isStatus := box["s"].(Status)
	_, isString := box["s"].(string)
	_, isInt := box["n"].(int)
	_, isInt64 := box["n"].(int64)
	out.Stored = isStatus && !isString && isInt && !isInt64

	out.Total = in.Big + int64(in.Count) + int64(in.Prio)
	out.Named = string(in.Status) + "!"

	x, y := new(int), new(int)
	z := x
	out.Pointers = x != y && x == z

	var none []Status
	out.NilSlice = none == nil && in.Tags != nil

	out.Lookup = in.ByState[in.Status]

	var kinds []string
	for _, item := range []any{in.Status, in.Count, in.Big, "s", 1.5} {
		switch item.(type) {
		case Status:
			kinds = append(kinds, "Status")
		case int:
			kinds = append(kinds, "int")
		case int64:
			kinds = append(kinds, "int64")
		case string:
			kinds = append(kinds, "string")
		case float64:
			kinds = append(kinds, "float64")
		}
	}
	out.Kinds = kinds

	// 宿主 int64 方法与无类型常量比较：常量要按 int64 比较，需要完整的类型信息（见 registerV2SampleWithDir）。
	out.Clock = workflow.Now(ctx).Unix() > 0 && workflow.Now(ctx).UnixMilli() >= 1000

	// 宿主 int64 方法与无类型常量比较（GenerateFromSource 与 packages.Load 的常量类型要一致）。
	out.Clock = workflow.Now(ctx).Unix() > 0 && workflow.Now(ctx).UnixMilli() >= 1000
	return out, nil
}
`

func TestGeneratedV2WorkflowRunsOnMemoryBackend(t *testing.T) {
	server, mgr, _ := newUpgradeReplayServer(t)
	ctx := context.Background()
	workflowID := "v2-sample"

	registerV2SampleWithDir(t, server, workflowID)
	input := map[string]any{
		"Status": "paid", "Prio": 3, "Count": 2, "Big": 10,
		"ByState": map[string]any{"paid": 5, "open": 1},
		"Tags":    []any{"paid", "x"},
	}
	runID, err := startedRunID(server.StartWorkflow(ctx, "", workflowID, workflowID, "", input))
	if err != nil {
		t.Fatal(err)
	}
	waitForRunStatus(t, server, runID, historypkg.StatusCompleted)

	events, err := mgr.GetEvents(runID)
	if err != nil {
		t.Fatal(err)
	}
	var output map[string]any
	for _, event := range events {
		if event.WorkflowCompleted != nil {
			output = event.WorkflowCompleted.Output
		}
	}
	got, err := json.Marshal(output)
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"Clock":true,"Kinds":["Status","int","int64","string","float64"],"Lookup":5,"Named":"paid!","NilSlice":true,"Pointers":true,"SameInAny":false,"Stored":true,"Total":15}`
	if string(got) != want {
		t.Fatalf("output = %s\nwant     %s", got, want)
	}
}

// registerV2SampleWithDir 与真实 CLI 一样带 Dir 生成：GenerateFromSource 不带 Dir 时 go2wlang 只检查单个文件，
// 拿不到 sdk/workflow 的类型，workflow.Now(ctx).Unix() > 0 里的常量 0 退成 int，v2 运行期按 int64 与 int 比较报 E_TYPE。
// 带 Dir 的路径（CLI 与注解生成）有完整类型信息，所以端到端样例走这条路径。
func registerV2SampleWithDir(t *testing.T, server *engine.Server, workflowType string) {
	t.Helper()
	dir, err := os.MkdirTemp("testdata", "tmp-v2-sample-")
	if err != nil {
		t.Fatal(err)
	}
	// Dir 与 Filename 用绝对路径，和 CLI、bizprobe 一致；相对路径会让 go2wlang 找不到包里的文件而退回单文件检查。
	if dir, err = filepath.Abs(dir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	filename := filepath.Join(dir, "flow.go")
	if err := os.WriteFile(filename, []byte(v2SampleSource), 0o644); err != nil {
		t.Fatal(err)
	}
	generated, err := sdkgen.GenerateFromSource([]byte(v2SampleSource), sdkgen.Options{
		WorkflowType: workflowType, Name: workflowType, FuncName: "Flow", Filename: filename, Dir: dir, Lang: program.WLangLanguageV2,
	})
	if err != nil {
		t.Fatal(err)
	}
	workflow := generated.Workflow
	workflow.Policy = execution.RunPolicyPinned
	if _, err := server.Definitions().RegisterWorkflowInNamespace(protocol.DefaultNamespace, workflow); err != nil {
		t.Fatal(err)
	}
}
