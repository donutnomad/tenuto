package matrix

import (
	"os"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
)

// TestExpressionMatrixV2：表达式矩阵按 wflang/v2 生成与执行，每个格子与原生 Go 的结果相同；v2 没有已知差异快照。
func TestExpressionMatrixV2(t *testing.T) {
	t.Parallel()
	src, err := os.ReadFile(matrixFile)
	if err != nil {
		t.Fatal(err)
	}
	diffs, total := runMatrix(t, func(t *testing.T, fn Func) func(string) string {
		result, err := sdkgen.GenerateFromSource(src, sdkgen.Options{WorkflowType: fn.Name, FuncName: fn.Name, Filename: matrixFile, Lang: "wflang/v2"})
		if err != nil {
			message := "generate: " + strings.SplitN(err.Error(), "\n", 2)[0]
			return func(string) string { return message }
		}
		return func(input string) string { return runInterpreted(t, result, input) }
	})
	t.Logf("v2 表达式矩阵：%d 个函数，%d 个格子，%d 个差异", len(Funcs), total, len(diffs))
	for _, cell := range diffs {
		t.Error("v2 差异：" + cell.String())
	}
}
