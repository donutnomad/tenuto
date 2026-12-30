package sdkgen

import (
	"go/ast"
	gotypes "go/types"
	"slices"

	"github.com/donutnomad/tenuto/internal/boundtypes"
)

// 一个值整个作为 Workflow 或 Activity 的输入、结果时，线上必须是 JSON object。自带 JSON 编码的类型与有方法的接口
// 写出什么只有运行时知道，生成时放行；内置数值类型、time.Time 与只有文本编码的类型永远写不出 object，生成时拒绝。

type codecKind int

const (
	codecJSON codecKind = 1 << iota
	codecText
)

func codecOf(method string) codecKind {
	switch method {
	case "MarshalJSON", "UnmarshalJSON":
		return codecJSON
	case "MarshalText", "UnmarshalText":
		return codecText
	}
	return 0
}

// neverObjectID 报告类型 ID（import path + "." + 名字）是不是内置数值类型或 time.Time。
func neverObjectID(id string) bool {
	return id == "time.Time" || slices.ContainsFunc(boundtypes.Types(), func(typ boundtypes.Type) bool { return typ.ID == id })
}

// codecKinds 返回 T 与 *T 的方法集（含嵌入提升的方法）带的编码种类。
func codecKinds(typ gotypes.Type) codecKind {
	methods := gotypes.NewMethodSet(gotypes.NewPointer(typ))
	if gotypes.IsInterface(typ) {
		methods = gotypes.NewMethodSet(typ)
	}
	var kinds codecKind
	for i := range methods.Len() {
		kinds |= codecOf(methods.At(i).Obj().Name())
	}
	return kinds
}

// wholeNamed 返回 typ 去掉别名与指针之后的具名类型。
func wholeNamed(typ gotypes.Type) (*gotypes.Named, bool) {
	if pointer, ok := gotypes.Unalias(typ).(*gotypes.Pointer); ok {
		typ = pointer.Elem()
	}
	named, ok := gotypes.Unalias(typ).(*gotypes.Named)
	return named, ok && named.Obj().Pkg() != nil
}

func neverObject(typ gotypes.Type) bool {
	named, ok := wholeNamed(typ)
	return ok && (neverObjectID(named.Obj().Pkg().Path()+"."+named.Obj().Name()) || codecKinds(named) == codecText)
}

// opaqueObject 报告 typ 整个值作输入时能不能放行：自带 JSON 编码的类型，或有方法的接口。
func opaqueObject(typ gotypes.Type) bool {
	named, ok := wholeNamed(typ)
	if !ok || neverObject(typ) {
		return false
	}
	iface, isInterface := named.Underlying().(*gotypes.Interface)
	return codecKinds(named)&codecJSON != 0 || isInterface && !iface.Empty()
}

// wholeKind 是按源码判断的同一件事。
type wholeKind int

const (
	wholePlain  wholeKind = iota // 按结构体与 map 的规则核对
	wholeOpaque                  // 生成时放行，运行时核对
	wholeNever
)

func (l *typeLookup) wholeValue(ref typeRef) wholeKind {
	if star, ok := ref.expr.(*ast.StarExpr); ok {
		ref.expr = star.X
	}
	ref = l.unalias(ref, 0)
	codec := l.codecSet(ref)
	if selector, ok := ref.expr.(*ast.SelectorExpr); ok {
		if root, isName := selector.X.(*ast.Ident); isName && neverObjectID(ref.imports[root.Name]+"."+selector.Sel.Name) {
			return wholeNever
		}
	}
	switch {
	case codec == codecText:
		return wholeNever
	case codec&codecJSON != 0 || l.methodInterface(ref, 0):
		return wholeOpaque
	}
	return wholePlain
}

// unalias 沿类型别名找到它指的类型写法。
func (l *typeLookup) unalias(ref typeRef, depth int) typeRef {
	if decl, dir, ok := l.declaration(ref); ok && decl.spec.Assign.IsValid() && depth <= maxTypeDepth {
		return l.unalias(decl.definition(dir), depth+1)
	}
	return ref
}

// methodInterface 报告 ref 是不是有方法的具名接口。
func (l *typeLookup) methodInterface(ref typeRef, depth int) bool {
	decl, dir, ok := l.declaration(ref)
	if !ok || depth > maxTypeDepth {
		return false
	}
	if iface, isInterface := decl.spec.Type.(*ast.InterfaceType); isInterface {
		return len(iface.Methods.List) > 0
	}
	return l.methodInterface(decl.definition(dir), depth+1)
}

// codecSet 按 Go 的方法集规则返回 ref（T 与 *T 一起）带的编码种类：自己声明的方法只属于声明它的类型与它的别名，
// 嵌入字段与嵌入接口提升的方法按深度取最浅的一层，同一层重名的方法不提升。
func (l *typeLookup) codecSet(ref typeRef) codecKind {
	var kinds codecKind
	settled := map[string]bool{}
	level := []typeRef{ref}
	for depth := 0; len(level) > 0 && depth <= maxTypeDepth; depth++ {
		found := map[string]int{}
		var next []typeRef
		for _, current := range level {
			current = l.unalias(current, 0)
			// 只有这一层写出的类型名带它声明的方法，type B C 沿定义找结构时不带 C 的方法。
			if decl, dir, ok := l.declaration(current); ok {
				for _, method := range l.codecs[dir][decl.spec.Name.Name] {
					found[method]++
				}
				for range maxTypeDepth {
					current = decl.definition(dir)
					if decl, dir, ok = l.declaration(current); !ok {
						break
					}
				}
			}
			part := func(expr ast.Expr) typeRef {
				if star, ok := expr.(*ast.StarExpr); ok {
					expr = star.X
				}
				return typeRef{current.dir, current.imports, expr}
			}
			switch x := current.expr.(type) {
			case *ast.StructType:
				for _, field := range x.Fields.List {
					if len(field.Names) == 0 {
						next = append(next, part(field.Type))
					}
				}
			case *ast.InterfaceType:
				for _, method := range x.Methods.List {
					if len(method.Names) == 0 {
						next = append(next, part(method.Type))
					} else if name := method.Names[0].Name; codecOf(name) != 0 {
						found[name]++
					}
				}
			}
		}
		for method, count := range found {
			if !settled[method] && count == 1 {
				kinds |= codecOf(method)
			}
			settled[method] = true
		}
		level = next
	}
	return kinds
}
