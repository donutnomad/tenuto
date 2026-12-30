package sdkgen

import (
	"bytes"
	"go/ast"
	gotypes "go/types"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// 本文件是搬动方法的部分：Scan 按名字找候选，Generate 把声明与调用处改成函数形式。其他包的方法都要搬；本包只搬翻译器
// 不直接支持的：指针接收者的，以及经指针调用的值接收者的。

// methodIndex 按方法名在 Workflow 包直接与间接引用的包里找方法。语法上看不出接收者的类型，它的包也可能没有被调用方
// 导入。只找带 workflow.Context 形参的：没有它就调不了桥，不需要赶在类型检查之前知道。
type methodIndex struct {
	dir    string
	module moduleInfo
	wanted map[string]bool
	// byName 在第一次查找时建立，没有说不清接收者的方法调用时不读任何文件。
	byName map[string][]scanFunc
}

// find 返回与 wanted 同名的方法，并清空 wanted。
func (x *methodIndex) find() []scanFunc {
	if len(x.wanted) == 0 {
		return nil
	}
	if x.byName == nil {
		x.byName = map[string][]scanFunc{}
		parsed := map[string]bool{}
		walkImports(x.dir, x.module, func(dir, filename string, src []byte) {
			if dir == x.dir || parsed[dir] || IsGeneratedFileName(filepath.Base(filename)) || !bytes.Contains(src, []byte(strconv.Quote(workflowSDKPath))) {
				return
			}
			path, _ := x.module.importForDir(dir)
			if _, shared := x.module.sharedDir(path); !shared {
				return
			}
			parsed[dir] = true
			pkg, err := parseScanPackage(dir, path)
			if err != nil {
				return // 没有用到时与本次生成无关，用到时由类型检查报错
			}
			for name, methods := range pkg.methods {
				x.byName[name] = append(x.byName[name], slices.DeleteFunc(slices.Clone(methods), func(fn scanFunc) bool { return !takesWorkflowContext(fn) })...)
			}
		})
	}
	var found []scanFunc
	for _, name := range slices.Sorted(maps.Keys(x.wanted)) {
		found = append(found, x.byName[name]...)
	}
	clear(x.wanted)
	return found
}

func takesWorkflowContext(fn scanFunc) bool {
	alias := ""
	for _, spec := range fn.file.Imports {
		if spec.Path.Value == strconv.Quote(workflowSDKPath) {
			alias = "workflow"
			if spec.Name != nil {
				alias = spec.Name.Name
			}
		}
	}
	return slices.ContainsFunc(fn.decl.Type.Params.List, func(field *ast.Field) bool {
		selector, ok := field.Type.(*ast.SelectorExpr)
		if !ok || selector.Sel.Name != "Context" {
			return false
		}
		root, ok := selector.X.(*ast.Ident)
		return ok && root.Name == alias
	})
}

// movableMethod 判断 selector 选中的方法能否改成函数：接收者是非泛型的具名类型，方法直接声明在它上面；指针接收者只
// 限结构体，指向其他类型的指针在 Workflow 里不能读写。自带编码的类型在 Program 里是读不进去的原文，方法搬进来也读不到字段。
func movableMethod(info *gotypes.Info, selector *ast.SelectorExpr) bool {
	selection := info.Selections[selector]
	if selection == nil || selection.Kind() != gotypes.MethodVal || len(selection.Index()) != 1 {
		return false
	}
	recv := selection.Obj().(*gotypes.Func).Signature().Recv().Type()
	named, ok := gotypes.Unalias(derefType(recv)).(*gotypes.Named)
	return ok && !gotypes.IsInterface(named) && named.TypeArgs().Len() == 0 && (!isPointer(recv) || isStruct(named)) && !hasCodec(named)
}

// hasCodec 报告具名类型自己实现了 JSON 或文本编码（含嵌入提升的）。
func hasCodec(named *gotypes.Named) bool { return codecKinds(named) != 0 }

// movesMethod 判断 selector 选中的方法 fn 要不要搬动，own 是 Workflow 包。
func movesMethod(info *gotypes.Info, selector *ast.SelectorExpr, fn *gotypes.Func, own string) bool {
	return fn.Pkg().Path() != own || isPointer(fn.Signature().Recv().Type()) || isPointer(info.TypeOf(selector.X))
}

func isPointer(t gotypes.Type) bool {
	_, ok := t.Underlying().(*gotypes.Pointer)
	return ok
}

func isStruct(t gotypes.Type) bool {
	_, ok := t.Underlying().(*gotypes.Struct)
	return ok
}

// callRefusal 说明一次能搬动的方法调用为什么仍改不成函数调用，能改时为空。
func callRefusal(info *gotypes.Info, call *ast.CallExpr, selector *ast.SelectorExpr) string {
	if spreadsResults(info, call) {
		return "实参是多返回值的调用；先把结果接到变量，再逐个传入"
	}
	recv := info.Uses[selector.Sel].(*gotypes.Func).Signature().Recv().Type()
	if !isPointer(recv) || isPointer(info.TypeOf(selector.X)) {
		return ""
	}
	for expr := selector.X; ; {
		switch x := ast.Unparen(expr).(type) {
		case *ast.SelectorExpr:
			expr = x.X
			continue
		case *ast.IndexExpr:
			return "slice 元素取不了地址，指针接收者的方法改不到它；先取到变量，调用后再写回"
		}
		return ""
	}
}

// spreadsResults 判断调用是否写成 f(g()) 并展开 g 的多个返回值。加上接收者实参后 Go 不允许这种写法。
func spreadsResults(info *gotypes.Info, call *ast.CallExpr) bool {
	if len(call.Args) != 1 {
		return false
	}
	tuple, ok := info.TypeOf(call.Args[0]).(*gotypes.Tuple)
	return ok && tuple.Len() > 1
}

// methodRefusal 说明方法为什么搬不动，以及改成什么写法。
func methodRefusal(selection *gotypes.Selection, called bool) string {
	recv := selection.Obj().(*gotypes.Func).Signature().Recv().Type()
	named, _ := gotypes.Unalias(derefType(recv)).(*gotypes.Named)
	switch {
	case named != nil && !gotypes.IsInterface(named) && hasCodec(named):
		return "它的类型自带 JSON 或文本编码，Workflow 读不到它的内容；在 Activity 里调用，或" + declareHint
	case gotypes.IsInterface(recv):
		return "经接口调用时不知道执行哪个实现；改用具体类型的方法，或在 Activity 里调用"
	case selection.Kind() == gotypes.MethodExpr:
		return "不支持方法表达式；写成 x." + selection.Obj().Name() + "(...)"
	case len(selection.Index()) > 1:
		return "它由嵌入字段提升，Workflow 里不能用嵌入字段；改成有名字的字段，写 x.Field." + selection.Obj().Name() + "(...)"
	case named != nil && named.TypeArgs().Len() > 0:
		return "泛型类型的方法翻译不进 Workflow；为用到的具体类型写一个非泛型类型"
	case isPointer(recv) && !isStruct(derefType(recv)):
		return "指针接收者只支持结构体类型；改成值接收者，返回改过的值"
	case !called:
		return "方法值只能直接调用；需要函数值时写闭包 func(...) { ... x." + selection.Obj().Name() + "(...) ... }"
	default:
		return "这种写法翻译不进 Workflow；改写成普通函数，把接收者作为参数传入"
	}
}

// methodCall 把 `x.M(a)` 形式的调用改成 `搬动后的名字(x, a)`。x 保持原地，它里面的改写照常生效；行号不变。
func (m *mover) methodCall(target string, info *gotypes.Info, call *ast.CallExpr, selector *ast.SelectorExpr) bool {
	fn, ok := info.Uses[selector.Sel].(*gotypes.Func)
	if !ok || fn.Pkg() == nil || fn.Signature().Recv() == nil || !movableMethod(info, selector) {
		return false
	}
	declared := fn.Signature().Recv().Type()
	named := gotypes.Unalias(derefType(declared)).(*gotypes.Named)
	name, ok := m.renamed[fn.Pkg().Path()+"."+named.Obj().Name()+"."+fn.Name()]
	if !ok {
		return false
	}
	receiver := selector.X
	open := name + "("
	// Go 调用方法时隐式解引用或取地址，改成实参后要写出来。
	switch pointer := isPointer(info.TypeOf(receiver)); {
	case pointer && !isPointer(declared):
		open += "*"
	case !pointer && isPointer(declared):
		open += "&"
	}
	// call.Fun 与 receiver 起点不同时是加了括号的 (x.M)，左括号一并换掉。
	m.edit(target, call.Fun.Pos(), receiver.Pos(), func() string { return open })
	// 被换掉的 `.M)(` 里的换行补在逗号之后；逗号同时让单独成行的右括号合法。
	lines := m.fset.Position(call.Lparen).Line - m.fset.Position(receiver.End()).Line
	separator := ""
	if len(call.Args) > 0 || lines > 0 || m.fset.Position(call.Rparen).Line > m.fset.Position(call.Lparen).Line {
		separator = ", "
	}
	text := separator + strings.Repeat("\n", lines)
	m.edit(target, receiver.End(), call.Lparen+1, func() string { return text })
	return true
}

// methodDecl 把方法声明 `func (r T) M(a A)` 改成函数声明 `func name(r T, a A)`。Go 要求参数要么全部有名字要么
// 全部没有，匿名与 `_` 的接收者、参数一律补名字。
func (m *mover) methodDecl(target string, src []byte, fn *ast.FuncDecl, name string) {
	receiver := fn.Recv.List[0]
	m.edit(target, fn.Recv.Opening, fn.Recv.Opening+1, func() string { return name + "(" })
	next := 0
	for _, field := range slices.Concat([]*ast.Field{receiver}, fn.Type.Params.List) {
		unnamed := func() string {
			next++
			return "tenutoParam" + strconv.Itoa(next)
		}
		if len(field.Names) == 0 {
			text := unnamed() + " "
			m.edit(target, field.Type.Pos(), field.Type.Pos(), func() string { return text })
		}
		for _, ident := range field.Names {
			if ident.Name == "_" {
				m.replace(target, ident, unnamed())
			}
		}
	}
	separator := ""
	if len(fn.Type.Params.List) > 0 {
		separator = ", "
	}
	separator += strings.Repeat("\n", bytes.Count(src[m.offset(receiver.End()):m.offset(fn.Type.Params.Opening)], []byte("\n")))
	m.edit(target, receiver.End(), fn.Type.Params.Opening+1, func() string { return separator })
}
