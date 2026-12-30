package sdkgen

import (
	"fmt"
	gotypes "go/types"
	"maps"
	"slices"
	"strings"

	programpkg "github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/sdk/workflowtype"
)

// declaredUse 返回 Program 用到的声明类型与方法、函数的签名文本，即 WLangProgram.Bound。用到的每个签名都与业务模块
// 里 go/types 看到的签名核对：两个模块可能用着同一个类型的不同版本。
func (l *packageLoader) declaredUse(program []any, types map[string]programpkg.WLangTypeDescriptor) ([]string, error) {
	declared := l.declared.declarations()
	if len(declared) == 0 {
		return nil, nil
	}
	used := map[string]bool{}
	for key := range types {
		if id := strings.TrimLeft(key, "*"); declared[id].ID != "" {
			used[id] = true
		}
	}
	var walkErr error
	walkProgram(program, func(node map[string]any) {
		if len(node) != 1 || walkErr != nil {
			return
		}
		for op, value := range node {
			// 宿主调用写作 {"函数": [{"pkg": "包"}, 实参...]}。
			args, _ := value.([]any)
			if len(args) == 0 {
				return
			}
			head, _ := args[0].(map[string]any)
			pkg, ok := head["pkg"].(string)
			if !ok {
				return
			}
			if declaration, ok := declared[pkg]; ok {
				signature := declaration.Methods[op]
				walkErr = l.checkSignature(signature, pkg, op)
				used[pkg], used[signature] = true, true
				return
			}
			for id, declaration := range declared {
				if signature, ok := declaration.Funcs[op]; ok && packageOf(id) == pkg {
					walkErr = l.checkSignature(signature, pkg, op)
					used[id], used[signature] = true, true
					return
				}
			}
		}
	})
	return slices.Sorted(maps.Keys(used)), walkErr
}

// checkSignature 核对业务模块里 qualifier.name 的签名与声明包所在模块的一致；qualifier 是类型 ID（方法）或包路径。
func (l *packageLoader) checkSignature(want, qualifier, name string) error {
	path, typeName := qualifier, ""
	if _, ok := l.declared.byID[qualifier]; ok {
		dot := strings.LastIndex(qualifier, ".")
		path, typeName = qualifier[:dot], qualifier[dot+1:]
	}
	pkg, err := l.importer.Import(path)
	if err != nil {
		return fmt.Errorf("%s.%s: %w", qualifier, name, err)
	}
	var fn *gotypes.Func
	if typeName == "" {
		fn, _ = pkg.Scope().Lookup(name).(*gotypes.Func)
	} else if object := pkg.Scope().Lookup(typeName); object != nil {
		methods := gotypes.NewMethodSet(object.Type())
		if selection := methods.Lookup(pkg, name); selection != nil {
			fn, _ = selection.Obj().(*gotypes.Func)
		}
	}
	got := "（没有这个值接收者方法或函数）"
	if fn != nil {
		got = signatureText(qualifier+"."+name, fn.Signature())
	}
	if got != want {
		return fmt.Errorf("%s.%s: 业务模块与声明包所在模块的签名不一致，两边用的不是同一个版本\n  业务模块: %s\n  声明包:   %s", qualifier, name, got, want)
	}
	return nil
}

// signatureText 与 workflowtype 按 reflect 渲染的签名写法相同。
func signatureText(qualified string, signature *gotypes.Signature) string {
	list := func(tuple *gotypes.Tuple) (out []string) {
		for i := range tuple.Len() {
			out = append(out, signatureType(tuple.At(i).Type()))
		}
		return out
	}
	text := workflowtype.Signature(qualified, list(signature.Params()), list(signature.Results()))
	if signature.Variadic() {
		text += " variadic"
	}
	return text
}

func signatureType(typ gotypes.Type) string {
	switch x := gotypes.Unalias(typ).(type) {
	case *gotypes.Pointer:
		return "*" + signatureType(x.Elem())
	case *gotypes.Basic:
		// byte 与 rune 按它们的种类名书写，和 reflect 一样。
		return gotypes.Typ[x.Kind()].Name()
	case *gotypes.Named:
		if x.Obj().Pkg() == nil {
			return x.Obj().Name()
		}
		id := x.Obj().Pkg().Path() + "." + x.Obj().Name()
		if basic, ok := x.Underlying().(*gotypes.Basic); ok && codecKinds(x) == 0 {
			return id + "(" + gotypes.Typ[basic.Kind()].Name() + ")"
		}
		return id
	default:
		return gotypes.TypeString(x, nil)
	}
}
