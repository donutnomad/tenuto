package bizprobe

import "testing"

// v2Lang 是 v2 测试按哪个语义级别生成程序。
const v2Lang = "wflang/v2"

// TestCorpusDifferentialV2 与 TestCorpusDifferential 相同的语料库与输入，程序按 wflang/v2 生成与执行（冷重放与 sticky
// 会话）：与原生 Go 零差异，任何差异让测试失败（v2 没有已知差异台账）。
func TestCorpusDifferentialV2(t *testing.T) {
	t.Parallel()
	inputs := 0
	for _, c := range Cases {
		name := c.Name()
		inputs += len(c.Inputs)
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			result, err := generateLang(t, name, v2Lang)
			if err != nil {
				t.Fatalf("%s: v2 generate: %v", name, err)
			}
			for _, input := range c.Inputs {
				want := runNative(t, c.Fn, input)
				cold, sticky := runInputWorkflow(t, result, input)
				if cold != want || sticky != want {
					t.Errorf("%s(%s):\n  Go     = %s\n  冷重放 = %s\n  sticky = %s", name, input, want, cold, sticky)
				}
			}
		})
	}
	t.Logf("v2 语料库：%d 个用例，%d 组输入", len(Cases), inputs)
}
