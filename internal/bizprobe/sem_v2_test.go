package bizprobe

import (
	"fmt"
	"sort"
	"testing"
)

// v2Lang 是 v2 测试按哪个语义级别生成程序。P3 之前 v2 只经 sdkgen.Options.Lang 进入解释器。
const v2Lang = "wflang/v2"

// v2KnownGaps 是 v2 语料库里与原生 Go 仍有差异的用例，值是原因。这些都来自生成器尚未按 v2 调整的 Tenuto 专用改写
// （P3 的内容），与接口装箱无关：差异消失时测试要求从这里删掉。
var v2KnownGaps = map[string]string{
	// compiler/sdkgen 的 namedTypes 把具名基础类型与具名 slice、map 折叠成底层类型并去掉它们的 alias descriptor，
	// go2wlang v2 生成的 type.retag 目标仍是具名类型，runtime 查不到底层类型而报 E_TYPE。
	"BizIsoNamedSliceLiteralAppend": "named",
	"BizMethods":                    "named",
	"BizNamedMapInput":              "named",
	"BizNamedMethods":               "named",
	"BizNumbers":                    "named",
	"SemNamedConversions":           "named",
	"SemNamedOrderLines":            "named",
	"SemNamedStringField":           "named",
	"SemNamedVariants":              "named",
	"SemNullFields":                 "named",
	// compiler/sdkgen 的 basicScalarType 手写了基础类型名，没有 v2 的 int、uint，collectionDescriptors 不认
	// map<string,map<string,int>> 的值类型。
	"SemMissingKeyCollections": "int-name",
}

// TestCorpusDifferentialV2 与 TestCorpusDifferential 相同的语料库与输入，程序按 wflang/v2 生成与执行（冷重放与 sticky
// 会话）：目标是与原生 Go 零差异；v2KnownGaps 之外的差异让测试失败。
func TestCorpusDifferentialV2(t *testing.T) {
	failed := map[string]bool{}
	inputs := 0
	for _, c := range Cases {
		name := c.Name()
		result, err := generateLang(t, name, v2Lang)
		if err != nil {
			failed[name] = true
			if v2KnownGaps[name] == "" {
				t.Errorf("%s: v2 generate: %v", name, err)
			}
			continue
		}
		for _, input := range c.Inputs {
			inputs++
			want := runNative(t, c.Fn, input)
			cold, sticky := runInputWorkflow(t, result, input)
			if cold != want || sticky != want {
				failed[name] = true
				if v2KnownGaps[name] == "" {
					t.Errorf("%s(%s):\n  Go     = %s\n  冷重放 = %s\n  sticky = %s", name, input, want, cold, sticky)
				}
			}
		}
	}
	var gaps []string
	for name, reason := range v2KnownGaps {
		if !failed[name] {
			t.Errorf("%s 在 v2 下不再有差异（%s）：从 v2KnownGaps 删掉", name, reason)
		}
		gaps = append(gaps, fmt.Sprintf("%s(%s)", name, reason))
	}
	sort.Strings(gaps)
	t.Logf("v2 语料库：%d 个用例，%d 组输入，%d 个用例有已知差异：%v", len(Cases), inputs, len(failed), gaps)
}
