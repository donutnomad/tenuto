package matrix

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/internal/bizprobe/semtest"
	"github.com/donutnomad/tenuto/internal/executor/interpreter"
	"github.com/donutnomad/tenuto/internal/jsonvalue"
	"github.com/donutnomad/tenuto/sdk/workflow"
)

// KnownFile 是 wflang/v1 在表达式矩阵上已知差异的快照：每行一个格子，依次是格子、go-subset.md 差异表的行编号、
// 原生 Go 的结果与解释器的结果，以制表符分隔。internal/bizprobe 的对账测试检查这里的编号都在差异表里。
const KnownFile = "testdata/known.txt"

var updateKnown = flag.Bool("update-known", false, "rewrite testdata/known.txt from the current interpreter (Ledger rules assign the row IDs)")

// TestExpressionMatrix：表达式矩阵的每个格子，原生 Go 与解释器（冷重放）的结果相同，或者与快照里记录的已知差异逐字
// 相同（编号、Go 的值与解释器的值）。快照之外的新差异、解释器的值变化、快照里的差异消失，都让测试失败：差异消失时删掉
// 快照行、对应的编译器补偿与 go-subset.md 的行；确认是有意的变化时运行 -update-known 重写快照。
func TestExpressionMatrix(t *testing.T) {
	src, err := os.ReadFile(matrixFile)
	if err != nil {
		t.Fatal(err)
	}
	var diffs []Cell
	total := 0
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
				if cell.Native != cell.Interp {
					diffs = append(diffs, cell)
				}
			}
		}
	}
	t.Logf("表达式矩阵：%d 个函数，%d 个格子，%d 个差异", len(Funcs), total, len(diffs))
	if *updateKnown {
		writeKnown(t, diffs)
		return
	}
	known := readKnown(t)
	seen := map[string]bool{}
	var problems []string
	for _, cell := range diffs {
		seen[cell.Key()] = true
		entry, ok := known[cell.Key()]
		switch {
		case !ok:
			problems = append(problems, "快照之外的差异："+cell.String())
		case entry.native != cell.Native || entry.interp != cell.Interp:
			problems = append(problems, fmt.Sprintf("%s 的结果变了：快照 Go=%s 解释器=%s，现在 Go=%s 解释器=%s", cell.Key(), entry.native, entry.interp, cell.Native, cell.Interp))
		}
	}
	for key, entry := range known {
		if !seen[key] {
			problems = append(problems, fmt.Sprintf("%s（%s）不再是差异：删掉快照行、对应的编译器补偿与 go-subset.md 的行", key, entry.id))
		}
	}
	sort.Strings(problems)
	for _, problem := range problems {
		t.Error(problem)
	}
}

type knownEntry struct {
	id, native, interp string
}

func readKnown(t *testing.T) map[string]knownEntry {
	t.Helper()
	raw, err := os.ReadFile(KnownFile)
	if err != nil {
		t.Fatal(err)
	}
	known := map[string]knownEntry{}
	for _, line := range strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n") {
		fields := strings.Split(line, "\t")
		if len(fields) != 4 {
			t.Fatalf("%s: 行格式不对：%q", KnownFile, line)
		}
		known[fields[0]] = knownEntry{id: fields[1], native: fields[2], interp: fields[3]}
	}
	return known
}

// writeKnown 按 Ledger 规则给每个差异归编号后写快照；规则都不命中的差异让测试失败（先查清原因、补规则或修复）。
func writeKnown(t *testing.T, diffs []Cell) {
	t.Helper()
	var lines []string
	for _, cell := range diffs {
		id := Classify(cell)
		if id == "" {
			t.Errorf("没有台账规则命中的差异：%s", cell)
			continue
		}
		lines = append(lines, strings.Join([]string{cell.Key(), id, cell.Native, cell.Interp}, "\t"))
	}
	if t.Failed() {
		return
	}
	sort.Strings(lines)
	if err := os.MkdirAll(filepath.Dir(KnownFile), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(KnownFile, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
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
	return semtest.CanonicalJSON(out)
}

// runInterpreted 在一个 Workflow Task 里执行矩阵函数；输入按存储读回 History 的方式解码（jsonvalue，整数是 int64）。
func runInterpreted(t *testing.T, result sdkgen.Result, input string) string {
	t.Helper()
	var payload map[string]any
	if err := jsonvalue.Unmarshal([]byte(input), &payload); err != nil {
		t.Fatal(err)
	}
	return semtest.Outcome(interpreter.NewWorkflowExecutor(result.Workflow, semtest.FirstWorkflowTask(payload)).Execute())
}
