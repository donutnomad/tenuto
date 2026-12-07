package matrix

import (
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
)

// KnownFileV2 是 wflang/v2 在表达式矩阵上与原生 Go 的差异快照：每行一个格子，依次是格子、原生 Go 的结果与解释器的
// 结果（制表符分隔）。v2 的目标是零差异，快照记录 P3 之前仍存在的差异，都来自生成器尚未按 v2 调整的 Tenuto 专用改写：
//   - compiler/sdkgen 的 namedTypes 把具名类型折叠成底层类型并去掉 alias descriptor，go2wlang v2 生成的 type.retag
//     找不到具名类型的底层类型而报 E_TYPE（含具名值经 any 的比较与 switch）；
//   - lowerTyped 把含 any 的 == 与 switch 改写成 workflow.Equal，它只比较载体、不看动态类型名，具名值与底层类型的
//     值经 any 比较为 true（Go 为 false）。
//
// 差异消失时测试要求删除对应快照行。
const KnownFileV2 = "testdata/known_v2.txt"

var updateKnownV2 = flag.Bool("update-known-v2", false, "rewrite testdata/known_v2.txt from the current v2 interpreter")

// TestExpressionMatrixV2：表达式矩阵按 wflang/v2 生成与执行，每个格子与原生 Go 的结果相同，或与 known_v2.txt 里记录的差异
// 逐字相同。
func TestExpressionMatrixV2(t *testing.T) {
	src, err := os.ReadFile(matrixFile)
	if err != nil {
		t.Fatal(err)
	}
	var diffs []Cell
	total := 0
	for _, f := range Funcs {
		inputs := f.Inputs
		if len(inputs) == 0 {
			inputs = []string{""}
		}
		result, genErr := sdkgen.GenerateFromSource(src, sdkgen.Options{WorkflowType: f.Name, FuncName: f.Name, Filename: matrixFile, Lang: "wflang/v2"})
		for _, a := range inputs {
			payloadA := a
			if payloadA == "" {
				payloadA = "null"
			}
			for _, op := range f.Ops {
				input := `{"Op": "` + op + `", ` + strings.TrimPrefix(strings.Replace(Payload, "%s", payloadA, 1), "{")
				total++
				cell := Cell{Fn: f.Name, Op: op, Input: a, Native: runNative(t, f.Fn, input)}
				if genErr != nil {
					cell.Interp = "generate: " + strings.SplitN(genErr.Error(), "\n", 2)[0]
				} else {
					cell.Interp = runInterpreted(t, result, input)
				}
				if cell.Native != cell.Interp {
					diffs = append(diffs, cell)
				}
			}
		}
	}
	t.Logf("v2 表达式矩阵：%d 个函数，%d 个格子，%d 个差异", len(Funcs), total, len(diffs))
	if *updateKnownV2 {
		var lines []string
		for _, cell := range diffs {
			lines = append(lines, strings.Join([]string{cell.Key(), cell.Native, cell.Interp}, "\t"))
		}
		sort.Strings(lines)
		if err := os.WriteFile(KnownFileV2, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	known := map[string][2]string{}
	if raw, err := os.ReadFile(KnownFileV2); err == nil {
		for _, line := range strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n") {
			if line == "" {
				continue
			}
			fields := strings.Split(line, "\t")
			if len(fields) != 3 {
				t.Fatalf("%s: 行格式不对：%q", KnownFileV2, line)
			}
			known[fields[0]] = [2]string{fields[1], fields[2]}
		}
	}
	seen := map[string]bool{}
	var problems []string
	for _, cell := range diffs {
		seen[cell.Key()] = true
		entry, ok := known[cell.Key()]
		switch {
		case !ok:
			problems = append(problems, "快照之外的 v2 差异："+cell.String())
		case entry[0] != cell.Native || entry[1] != cell.Interp:
			problems = append(problems, fmt.Sprintf("%s 的结果变了：快照 Go=%s 解释器=%s，现在 Go=%s 解释器=%s", cell.Key(), entry[0], entry[1], cell.Native, cell.Interp))
		}
	}
	for key := range known {
		if !seen[key] {
			problems = append(problems, key+" 在 v2 下不再有差异：删掉快照行")
		}
	}
	sort.Strings(problems)
	for _, problem := range problems {
		t.Error(problem)
	}
}
