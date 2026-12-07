package engine_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/donutnomad/tenuto/program"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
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
	return out, nil
}
`

func TestGeneratedV2WorkflowRunsOnMemoryBackend(t *testing.T) {
	server, mgr, _ := newUpgradeReplayServer(t)
	ctx := context.Background()
	workflowID := "v2-sample"

	registerGeneratedWorkflowAt(t, server, workflowID, v2SampleSource, execution.RunPolicyPinned, program.WLangLanguageV2)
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
	const want = `{"Kinds":["Status","int","int64","string","float64"],"Lookup":5,"Named":"paid!","NilSlice":true,"Pointers":true,"SameInAny":false,"Stored":true,"Total":15}`
	if string(got) != want {
		t.Fatalf("output = %s\nwant     %s", got, want)
	}
}
