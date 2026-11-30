package matrix

import (
	"encoding/json"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/internal/executor"
	"github.com/donutnomad/tenuto/internal/executor/interpreter"
	"github.com/donutnomad/tenuto/internal/jsonvalue"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/sdk/workflow"
)

// TestExpressionMatrix：表达式矩阵的每个格子，原生 Go 与解释器（冷重放）的结果相同，或者差异被台账（Ledger）里的一条
// 规则认领；台账的每条规则至少认领一个格子（上游修好后规则失效，测试失败，迫使同时删掉台账、编译器补偿与文档行）。
func TestExpressionMatrix(t *testing.T) {
	src, err := os.ReadFile(matrixFile)
	if err != nil {
		t.Fatal(err)
	}
	claimed := map[string]int{}
	var unclaimed []string
	total, known := 0, 0
	for _, f := range Funcs {
		result, err := sdkgen.GenerateFromSource(src, sdkgen.Options{WorkflowType: f.Name, FuncName: f.Name, Filename: matrixFile})
		if err != nil {
			t.Errorf("%s: generate: %v", f.Name, err)
			continue
		}
		inputs := f.Inputs
		if len(inputs) == 0 {
			inputs = []string{""}
		}
		for _, a := range inputs {
			payloadA := a
			if payloadA == "" {
				payloadA = "null"
			}
			for _, op := range f.Ops {
				input := `{"Op": "` + op + `", ` + strings.TrimPrefix(strings.Replace(Payload, "%s", payloadA, 1), "{")
				total++
				cell := Cell{Fn: f.Name, Op: op, Input: a, Native: runNative(t, f.Fn, input), Interp: runInterpreted(t, result, input)}
				if cell.Native == cell.Interp {
					continue
				}
				if id := Classify(cell); id != "" {
					claimed[id]++
					known++
					continue
				}
				unclaimed = append(unclaimed, cell.String())
			}
		}
	}
	t.Logf("表达式矩阵：%d 个函数，%d 个格子，%d 个已知差异", len(Funcs), total, known)
	sort.Strings(unclaimed)
	for _, line := range unclaimed {
		t.Errorf("台账之外的差异：%s", line)
	}
	for _, rule := range Ledger {
		if claimed[rule.ID] == 0 {
			t.Errorf("台账规则 %s（%s）没有认领任何格子：差异已消失，删掉规则、对应的编译器补偿与 go-subset.md 的行", rule.ID, rule.Desc)
		}
	}
}

func runNative(t *testing.T, fn func(workflow.Context, MIn) (MOut, error), input string) (outcome string) {
	t.Helper()
	var in MIn
	if err := json.Unmarshal([]byte(input), &in); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if recover() != nil {
			outcome = "panic"
		}
	}()
	out, err := fn(nil, in)
	if err != nil {
		return "error: " + err.Error()
	}
	return canonicalJSON(t, out)
}

// runInterpreted 在一个 Workflow Task 里执行矩阵函数；输入按存储读回 History 的方式解码（jsonvalue，整数是 int64）。
func runInterpreted(t *testing.T, result sdkgen.Result, input string) string {
	t.Helper()
	var payload map[string]any
	if err := jsonvalue.Unmarshal([]byte(input), &payload); err != nil {
		t.Fatal(err)
	}
	at := time.Unix(1, 0).UTC()
	events := []history.Event{
		history.NewWorkflowStartedEvent(payload, "", "", "", "", 0),
		history.NewWorkflowTaskScheduledEvent(0),
		history.NewWorkflowTaskStartedEvent(2, "worker", "build", 0),
	}
	for i := range events {
		events[i].ID, events[i].Timestamp = int64(i+1), at
	}
	commands, err := interpreter.NewWorkflowExecutor(result.Workflow, events).Execute()
	if err != nil {
		if executor.WorkflowTaskBlockedCause(err) == history.WorkflowTaskFailedCauseWorkflowPanic {
			return "panic"
		}
		return "execute: " + err.Error()
	}
	for _, command := range commands {
		switch command.Type {
		case history.CmdCompleteWorkflow:
			return canonicalJSON(t, command.Output)
		case history.CmdFailWorkflow:
			return "error: " + command.Error
		}
	}
	return "no terminal command"
}

func canonicalJSON(t *testing.T, value any) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(strings.NewReader(string(encoded)))
	decoder.UseNumber()
	var generic any
	if err := decoder.Decode(&generic); err != nil {
		t.Fatal(err)
	}
	encoded, err = json.Marshal(generic)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}
