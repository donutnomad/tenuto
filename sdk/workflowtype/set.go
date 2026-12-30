package workflowtype

import (
	"encoding/json"
	"math/big"
	"reflect"
	"slices"

	"github.com/donutnomad/wlang/registry"
	"github.com/shopspring/decimal"

	"github.com/donutnomad/tenuto/internal/boundtypes"
	"github.com/donutnomad/tenuto/internal/jsonvalue"
)

// Set 是一个进程登记的全部声明类型。nil 表示没有声明，只有内置数值类型。
type Set struct {
	types []Type
	bound []string
}

// NewSet 汇总 types：类型 ID 不能重复，方法签名里出现的声明类型要一起登记。
func NewSet(types ...Type) (*Set, error) {
	declarations, err := Describe(types...)
	if err == nil {
		err = CheckReferences(declarations)
	}
	if err != nil {
		return nil, err
	}
	set := &Set{types: types}
	for _, declaration := range declarations {
		set.bound = append(set.bound, declaration.ID)
		for _, table := range []map[string]string{declaration.Methods, declaration.Funcs} {
			for _, signature := range table {
				set.bound = append(set.bound, signature)
			}
		}
	}
	slices.Sort(set.bound)
	set.bound = slices.Compact(set.bound)
	return set, nil
}

// Bound 返回这组声明能满足的 WLangProgram.Bound 条目。
func (s *Set) Bound() []string {
	if s == nil {
		return nil
	}
	return s.bound
}

// Bind 把内置数值类型与声明类型绑进 reg。方法放在宿主包 <类型 ID>，函数放在宿主包 <import path>，与生成器写进
// Program 的名字一致。
func (s *Set) Bind(reg *registry.Registry) error {
	if s == nil {
		return boundtypes.Bind(reg, nil)
	}
	funcs := map[string][]registry.FuncSpec{}
	builtin := boundtypes.Types()
	for _, typ := range s.types {
		methods := make([]registry.FuncSpec, len(typ.methods))
		for i, method := range typ.methods {
			methods[i] = hostFunc(method)
		}
		if err := reg.BindGoPackage(typ.id, registry.PackageSpec{Functions: methods}); err != nil {
			return err
		}
		path := typ.rtype.PkgPath()
		for _, fn := range typ.funcs {
			// 同一个函数可以由同包的几个类型声明；内置类型已经绑定的用内置的那一份。
			isBuiltin := slices.ContainsFunc(builtin, func(other boundtypes.Type) bool {
				_, ok := other.Funcs[fn.name]
				return ok && other.Funcs[fn.name].Host == path+"."+fn.name
			})
			if !isBuiltin && !slices.ContainsFunc(funcs[path], func(spec registry.FuncSpec) bool { return spec.GoName == fn.name }) {
				funcs[path] = append(funcs[path], hostFunc(fn))
			}
		}
		// 进入程序的文本先解一次：不合格的 Activity 结果在 Get 处报错，不合格的 Workflow 输入让 Run 失败，而不是到第一次
		// 调用方法时才发现。
		rtype := typ.rtype
		if err := reg.BindJSONCheck(typ.id, func(text json.RawMessage) error {
			return jsonvalue.UnmarshalUser(text, reflect.New(rtype).Interface(), nil)
		}); err != nil {
			return err
		}
	}
	return boundtypes.Bind(reg, funcs)
}

var rawType = reflect.TypeFor[json.RawMessage]()

// hostFunc 返回 fn 的宿主函数。声明类型的值原样交给 Go 函数；decimal.Decimal 与 *big.Int 按内置类型的上限和写法
// 编解码，其余直接使用声明的函数。
func hostFunc(fn function) registry.FuncSpec {
	impl := reflect.ValueOf(fn.value)
	signature := impl.Type()
	in := make([]reflect.Type, signature.NumIn())
	out := make([]reflect.Type, signature.NumOut())
	var returns []string
	wrapped := false
	for i := range in {
		in[i] = signature.In(i)
		if in[i] == decimalType || in[i] == reflect.PointerTo(bigType) {
			in[i], wrapped = rawType, true
		}
	}
	for i := range out {
		out[i] = signature.Out(i)
		if out[i] == errorType && i == len(out)-1 {
			continue
		}
		typ, pointer := out[i], ""
		if typ.Kind() == reflect.Pointer {
			typ, pointer = typ.Elem(), "*"
		}
		name := ""
		if typ.PkgPath() != "" {
			name = pointer + typeID(typ)
		}
		returns = append(returns, name)
		if typ == decimalType || typ == bigType {
			out[i], wrapped = rawType, true
		}
	}
	spec := registry.FuncSpec{GoName: fn.name, Impl: fn.value, ReturnTypes: returns, Pure: true, Deterministic: true}
	if !wrapped {
		return spec
	}
	spec.Impl = reflect.MakeFunc(reflect.FuncOf(in, out, false), func(args []reflect.Value) []reflect.Value {
		for i, arg := range args {
			switch signature.In(i) {
			case decimalType:
				args[i] = reflect.ValueOf(boundtypes.DecimalOperand(arg.Interface().(json.RawMessage)))
			case reflect.PointerTo(bigType):
				args[i] = reflect.ValueOf(boundtypes.BigOperand(arg.Interface().(json.RawMessage)))
			}
		}
		results := impl.Call(args)
		for i, result := range results {
			switch signature.Out(i) {
			case decimalType:
				results[i] = reflect.ValueOf(boundtypes.KeepDecimal(result.Interface().(decimal.Decimal)))
			case reflect.PointerTo(bigType):
				results[i] = reflect.ValueOf(boundtypes.EncodeBig(result.Interface().(*big.Int)))
			}
		}
		return results
	}).Interface()
	return spec
}
