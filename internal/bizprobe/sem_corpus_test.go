package bizprobe

import "testing"

// TestCorpusDifferential 是语言语义的差分门禁：语料库（corpus.go）每个用例的每组输入，原生 Go 调用的结果（输入按
// encoding/json 解码）与解释器冷重放、sticky 会话两条路径的结果（输入按 History 的方式解码）必须相同。Go 里 panic 的
// 写法，解释器以 workflow_panic 让 Workflow Task 失败（结果记为 "panic"）。sticky 落后若干 Workflow Task 后追赶的
// 路径由多 Workflow Task 的脚本场景（bizWorld.check）覆盖。
func TestCorpusDifferential(t *testing.T) {
	t.Parallel()
	for _, c := range Cases {
		name := c.Name()
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			result := mustGenerate(t, name)
			for _, input := range c.Inputs {
				want := runNative(t, c.Fn, input)
				cold, sticky := runInputWorkflow(t, result, input)
				if cold != want || sticky != want {
					t.Errorf("%s(%s):\n  Go     = %s\n  冷重放 = %s\n  sticky = %s", name, input, want, cold, sticky)
				}
			}
		})
	}
}
