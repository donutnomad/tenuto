package sdkgen

import (
	gotypes "go/types"
	"strings"

	"github.com/donutnomad/wlang/go2wlang"

	"github.com/donutnomad/tenuto/internal/boundtypes"
)

// boundTypes 是内置数值类型与声明类型在翻译器里的写法：解释器一侧按同一批名字绑定宿主函数，不引入 go2wlang。
func boundTypes(declared *DeclaredTypes) map[string]go2wlang.BoundType {
	table := func(funcs map[string]boundtypes.Func) map[string]go2wlang.BoundFunc {
		out := make(map[string]go2wlang.BoundFunc, len(funcs))
		for name, fn := range funcs {
			out[name] = go2wlang.BoundFunc(fn)
		}
		return out
	}
	out := map[string]go2wlang.BoundType{}
	for _, typ := range boundtypes.Types() {
		out[typ.ID] = go2wlang.BoundType{Zero: typ.Zero, Methods: table(typ.Methods), Funcs: table(typ.Funcs), Vars: table(typ.Vars)}
	}
	if declared == nil {
		return out
	}
	for id, declaration := range declared.byID {
		hosts := func(prefix string, names map[string]string) map[string]go2wlang.BoundFunc {
			out := make(map[string]go2wlang.BoundFunc, len(names))
			for name := range names {
				out[name] = go2wlang.BoundFunc{Host: prefix + "." + name}
			}
			return out
		}
		out[id] = go2wlang.BoundType{Zero: declaration.Zero, Methods: hosts(id, declaration.Methods), Funcs: hosts(packageOf(id), declaration.Funcs)}
	}
	return out
}

// isBoundVar 报告 obj 是不是翻译器按内置数值类型读取的包级变量（decimal.Zero）。
func isBoundVar(obj *gotypes.Var) bool {
	for _, typ := range boundtypes.Types() {
		if typ.ID[:strings.LastIndex(typ.ID, ".")] == obj.Pkg().Path() {
			if _, ok := typ.Vars[obj.Name()]; ok {
				return true
			}
		}
	}
	return false
}
