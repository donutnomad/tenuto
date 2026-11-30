package matrix

import (
	"fmt"
	"strings"
)

// Cell 是表达式矩阵的一个格子在原生 Go 与解释器里的结果。
type Cell struct {
	Fn, Op, Input  string
	Native, Interp string
}

func (c Cell) String() string {
	input := ""
	if c.Input != "" {
		input = " A=" + c.Input
	}
	return fmt.Sprintf("%s/%s%s: Go=%s 解释器=%s", c.Fn, c.Op, input, c.Native, c.Interp)
}

// Rule 认领表达式矩阵里的一类已知差异，ID 是 docs/develop/go-subset.md「与 Go 的差异」表的行编号
// （internal/bizprobe 的对账测试检查编号都在表里）。
type Rule struct {
	ID, Desc string
	Match    func(c Cell) bool
}

// key 拆出格子所在函数的种类（typed：值本身；any：装进 any 的值；json：any 字段直接从载荷解码）、类型与位置。
func (c Cell) key() (kind, typ, pos string) {
	parts := strings.Split(strings.TrimPrefix(c.Fn, "M_"), "_")
	switch parts[0] {
	case "json":
		return "json", "", "payload"
	case "any":
		return "any", parts[1], parts[2]
	default:
		return "typed", parts[0], parts[1]
	}
}

func oneOf(value string, options ...string) bool {
	for _, option := range options {
		if value == option {
			return true
		}
	}
	return false
}

// Ledger 是 wflang/v1 在表达式矩阵上的已知差异，按顺序匹配，第一条命中的规则认领该格子。
var Ledger = []Rule{
	{"GD-7", "解引用来自载荷、字段或 map 的 *int", func(c Cell) bool {
		kind, typ, _ := c.key()
		return kind == "typed" && typ == "ptrInt" && c.Op == "deref_eq_other"
	}},
	{"GD-4", "slice、map、指针存进 map[string]any / []any 后断言不回自己的类型", func(c Cell) bool {
		kind, typ, pos := c.key()
		if kind != "any" || !oneOf(pos, "map", "slice") || !oneOf(typ, "Tags", "nilSlice", "emptySlice", "nilMap", "ptrStruct", "ptrInt") {
			return false
		}
		return c.Op == "assert_own" || c.Op == "ok_mapAny" || c.Op == "typeswitch" && oneOf(c.Interp, `{"R":"default"}`, `{"R":"mapAny"}`) ||
			strings.HasPrefix(c.Op, "ok_") && c.Native == `{"R":true}`
	}},
	{"GD-8", "*int 放进 any 后按指向的值处理", func(c Cell) bool {
		kind, typ, _ := c.key()
		return kind == "any" && typ == "ptrInt" && oneOf(c.Op, "eq_c3", "eq_int64", "eq_Prio", "ok_int", "ok_int64", "ok_Prio", "switch", "typeswitch")
	}},
	{"GD-6", "指针放进 any 后按内容比较", func(c Cell) bool {
		kind, typ, _ := c.key()
		return kind == "any" && oneOf(typ, "ptrStruct", "ptrInt") && c.Op == "eq_other"
	}},
	{"GD-5", "指向基础类型的指针按内容比较", func(c Cell) bool {
		kind, typ, _ := c.key()
		return kind == "typed" && typ == "ptrInt" && c.Op == "eq_other"
	}},
	{"GD-3", "具名 slice 与 []string 在 any 里不区分", func(c Cell) bool {
		kind, typ, _ := c.key()
		if kind != "any" {
			return false
		}
		return typ == "Tags" && c.Op == "ok_strings" ||
			oneOf(typ, "nilSlice", "emptySlice") && (c.Op == "ok_Tags" || c.Op == "typeswitch" && c.Interp == `{"R":"Tags"}`)
	}},
	{"GD-2", "具名基础类型与底层类型在 any 里不区分", func(c Cell) bool {
		kind, typ, _ := c.key()
		switch kind {
		case "any":
			return oneOf(typ, "Status", "Prio") || oneOf(c.Op, "eq_Status", "ok_Status", "eq_Prio", "ok_Prio")
		case "json":
			return oneOf(c.Op, "eq_Status", "ok_Status")
		default:
			return strings.HasSuffix(c.Op, "_box_src") && oneOf(typ, "Status", "Prio", "string") || c.Op == "conv_Prio_box_src"
		}
	}},
	{"GD-1", "int 与 int64 在 any 里不区分", func(c Cell) bool {
		kind, typ, _ := c.key()
		if kind == "typed" {
			return oneOf(c.Op, "conv_int64_box_src", "conv_int_box_src")
		}
		return kind == "any" && oneOf(typ, "int", "int64") && oneOf(c.Op, "eq_int64", "eq_c3", "ok_int", "ok_int64", "switch", "typeswitch")
	}},
}

// Classify 返回认领该差异的台账行编号；没有规则认领时返回空串。
func Classify(c Cell) string {
	for _, rule := range Ledger {
		if rule.Match(c) {
			return rule.ID
		}
	}
	return ""
}
