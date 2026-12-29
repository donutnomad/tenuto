package bizprobe

import (
	"os"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// 已知差异台账：wflang/v1 解释器与原生 Go 结果不同、生成期不报错的写法。每条带 docs/develop/go-subset.md「与 Go
// 的差异」表的行编号。台账断言「解释器结果 = 台账记录的值 ≠ 原生 Go 结果」：上游修好一项，台账用例失败，迫使同时删掉
// 编译器补偿、台账与文档行；文档多出一行而没有台账，对账测试失败。

const goSubsetDoc = "../../docs/develop/go-subset.md"

// matrixKnownFile 是表达式矩阵的已知差异快照（matrix/matrix_test.go）。
const matrixKnownFile = "matrix/testdata/known.txt"

type ledgerCase struct {
	id     string
	fn     any
	input  string
	interp string // 解释器在冷重放与 sticky 两条路径上的结果
}

var differenceLedger = []ledgerCase{
	// any 里 int 与 int64 不区分（1、100、10000），具名类型与底层类型不区分（1000，GD-2）。
	{"GD-1", SemDifferenceAnyTyped, `{"ID": 3, "Status": "ok"}`, `{"Count":11101,"Flag":false,"List":null,"Sum":0,"Text":"","Value":null}`},
	{"GD-1", SemDifferenceAnyNumbers, `{"n": 3}`, `{"Count":100,"Flag":false,"List":null,"Sum":0,"Text":"","Value":null}`},
	{"GD-2", SemDifferenceAnyNamed, `{"Status": "ok"}`, `{"Count":11,"Flag":false,"List":null,"Sum":0,"Text":"","Value":null}`},
	// 具名 slice、map 放进 any 后断言成底层类型成立（1、100），断言回具名类型也成立（10、1000）。
	{"GD-3", SemDifferenceAnyNamedContainers, `{}`, `{"Count":1111,"Flag":false,"List":null,"Sum":0,"Text":"","Value":null}`},
	// 类型化的 slice、map 存进 map[string]any、[]any 之后断言成 []any、map[string]any 成立（1、10）。
	{"GD-4", SemDifferenceAnyContainerNested, `{}`, `{"Count":11,"Flag":false,"List":null,"Sum":0,"Text":"","Value":null}`},
	// 同样的容器里断言回它自己的类型不成立（Go 为 11）。
	{"GD-4", SemDifferenceAnyContainerOwnType, `{}`, `{"Count":0,"Flag":false,"List":null,"Sum":0,"Text":"","Value":null}`},
	// 指向基础类型、具名基础类型、slice、map 的指针按内容比较：内容相同的两个对象相等（1、100、1000、10000、100000）。
	{"GD-5", SemDifferenceScalarPointers, `{"A":1,"B":1,"S":"x","T":"x","L":[1],"M":[1],"N":{"k":1},"O":{"k":1},"P":{"x":1,"y":1}}`, `{"Count":111111,"Flag":false,"List":null,"Sum":0,"Text":"","Value":null}`},
	// 指针放进 any 后比较（1）、含指针字段的结构体比较（10）按内容。
	{"GD-6", SemDifferencePointerContent, `{"Plain": {"a": {"Qty": 1}, "b": {"Qty": 1}}}`, `{"Count":11,"Flag":false,"List":null,"Sum":0,"Text":"","Value":null}`},
	{"GD-6", SemDifferencePointerInAnyPanics, `{"Ptrs": {"a": {"Qty": 1}, "b": {"Qty": 1}}}`, "panic"},
	{"GD-7", SemDifferenceScalarPointerDeref, `{"N": 3}`, "defect: E_TYPE"},
	// 与 3 相等（1）、断言成 int 成立（10）、断言成 *int 成立（100，与 Go 相同）。
	{"GD-8", SemDifferenceScalarPointerInAny, `{"N": 3}`, `{"Count":111,"Flag":false,"List":null,"Sum":0,"Text":"","Value":null}`},
}

// TestKnownDifferencesLedger：台账的每条用例，解释器在冷重放与 sticky 两条路径上的结果等于台账记录的值，且不等于原生 Go。
func TestKnownDifferencesLedger(t *testing.T) {
	t.Parallel()
	for _, c := range differenceLedger {
		name := Case{Fn: c.fn}.Name()
		native := runNative(t, c.fn, c.input)
		if native == c.interp {
			t.Errorf("%s %s: 原生 Go 的结果 %s 与解释器相同，差异已消失：删掉台账条目、对应的编译器补偿与 go-subset.md 的行", c.id, name, native)
			continue
		}
		cold, sticky := runInputWorkflow(t, mustGenerate(t, name), c.input)
		if cold != c.interp || sticky != c.interp {
			t.Errorf("%s %s(%s): 台账 = %s，冷重放 = %s，sticky = %s（Go = %s）", c.id, name, c.input, c.interp, cold, sticky, native)
		}
	}
}

var differenceRowID = regexp.MustCompile("^\\| (GD-[0-9]+) \\|")

// documentedDifferenceIDs 解析 go-subset.md「与 Go 的差异」表的行编号。
func documentedDifferenceIDs(t *testing.T) []string {
	t.Helper()
	raw, err := os.ReadFile(goSubsetDoc)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(string(raw), "\n")
	start := -1
	for i, line := range lines {
		if strings.TrimSpace(line) == "### 与 Go 的差异" {
			start = i
			break
		}
	}
	if start < 0 {
		t.Fatalf("%s 没有「### 与 Go 的差异」一节", goSubsetDoc)
	}
	var ids []string
	inTable := false
	for _, line := range lines[start+1:] {
		if strings.HasPrefix(line, "#") {
			break
		}
		if !strings.HasPrefix(line, "|") {
			if inTable {
				break
			}
			continue
		}
		inTable = true
		if strings.HasPrefix(line, "| 编号 ") || strings.HasPrefix(line, "| ---") {
			continue
		}
		match := differenceRowID.FindStringSubmatch(line)
		if match == nil {
			t.Errorf("差异表的行没有编号：%s", line)
			continue
		}
		ids = append(ids, match[1])
	}
	return ids
}

// TestKnownDifferencesMatchDocs：go-subset.md 差异表的行与台账一一对应：每行至少有一条台账用例，台账与表达式矩阵规则
// 引用的编号都在表里，编号不重复。
func TestKnownDifferencesMatchDocs(t *testing.T) {
	t.Parallel()
	documented := map[string]bool{}
	for _, id := range documentedDifferenceIDs(t) {
		if documented[id] {
			t.Errorf("差异表编号 %s 重复", id)
		}
		documented[id] = true
	}
	ledger := map[string]bool{}
	for _, c := range differenceLedger {
		ledger[c.id] = true
		if !documented[c.id] {
			t.Errorf("台账条目 %s 不在 go-subset.md 的差异表里", c.id)
		}
	}
	known, err := os.ReadFile(matrixKnownFile)
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(strings.TrimSuffix(string(known), "\n"), "\n") {
		if fields := strings.Split(line, "\t"); len(fields) < 2 || !documented[fields[1]] {
			t.Errorf("表达式矩阵快照的行不在 go-subset.md 的差异表里：%s", line)
		}
	}
	var missing []string
	for id := range documented {
		if !ledger[id] {
			missing = append(missing, id)
		}
	}
	sort.Strings(missing)
	for _, id := range missing {
		t.Errorf("go-subset.md 差异表的 %s 没有台账用例", id)
	}
}
