package matrix

import (
	"os"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
)

// TestExpressionMatrixV2：表达式矩阵按 wflang/v2 生成与执行，每个格子与原生 Go 的结果相同；v2 没有已知差异快照。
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
	for _, cell := range diffs {
		t.Error("v2 差异：" + cell.String())
	}
}
