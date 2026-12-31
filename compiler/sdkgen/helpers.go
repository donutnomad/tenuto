package sdkgen

import (
	"bytes"
	"errors"
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	gotypes "go/types"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"golang.org/x/tools/go/packages"
)

// helperFunc 是 workflow 函数直接或间接调用的同包函数或方法。go2wlang 把它们的函数体
// 翻译进同一个程序（Options.TranslateHelpers）；生成器先对它们做与 workflow 函数相同的
// 重写与诊断。
type helperFunc struct {
	file string // 声明所在文件（绝对路径）
	key  string // 函数名，方法写成 "Type.Method"
}

// workflowHelpers 对 workflow 所在包做类型检查，按调用关系从 funcName 出发找出可达的
// 同包函数与方法，顺序与发现顺序一致。生成文件里的函数（桥 CallX、remote marker）
// 与 @Activity 实现（activityImpls，见 activityImplementations）不是 helper：前者由重写替换；直接调用实现函数由重写
// 报错，用到实现方法在这里报错。
//
// 同时拒绝把同包函数当成值使用：程序里只有被调用的 helper，函数值在运行期没有对应符号。
// 唯一的例外是 workflow.ExecuteActivity 的 Activity 参数，它是 Activity 的 marker。
//
// 其他包的变量、函数值，以及本模块其他包里搬动时留下的方法同样拒绝：程序里没有它们。
//
// workflows 是本包 @Workflow 函数名 → 启动它的写法：直接调用其他 Workflow 函数时报错。
func workflowHelpers(pkg loadedPackage, filename, funcName string, activityImpls, workflows map[string]string) ([]helperFunc, error) {
	fset, files, info, pkgPath := pkg.fset, pkg.files, pkg.info, pkg.path
	if err := sourceTypeErrors(files, pkg.typeErrors); err != nil {
		return nil, err
	}
	decls := map[gotypes.Object]*ast.FuncDecl{}
	generated := map[*ast.FuncDecl]bool{}
	var entry *ast.FuncDecl
	for _, file := range files {
		isGenerated := ast.IsGenerated(file) || IsGeneratedFileName(filepath.Base(fset.Position(file.Pos()).Filename))
		for _, declaration := range file.Decls {
			fn, ok := declaration.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			if obj := info.Defs[fn.Name]; obj != nil {
				decls[obj] = fn
			}
			generated[fn] = isGenerated
			if fn.Recv == nil && fn.Name.Name == funcName && samePath(fset.Position(fn.Pos()).Filename, filename) {
				entry = fn
			}
		}
	}
	if entry == nil {
		return nil, fmt.Errorf("%s: 找不到函数 %s", filename, funcName)
	}
	seen := map[*ast.FuncDecl]bool{entry: true}
	var helpers []helperFunc
	queue := []*ast.FuncDecl{entry}
	for len(queue) > 0 {
		fn := queue[0]
		queue = queue[1:]
		if err := rejectFixedArrays(fset, info, fn); err != nil {
			return nil, err
		}
		if err := rejectNilFuncs(fset, info, fn); err != nil {
			return nil, err
		}
		if err := rejectLoopStructCapture(fset, info, fn); err != nil {
			return nil, err
		}
		if err := rejectReceiveIntoNilFunc(fset, info, fn); err != nil {
			return nil, err
		}
		allowed, markers := map[ast.Node]bool{}, map[ast.Node]bool{}
		var walkErr error
		ast.Inspect(fn.Body, func(node ast.Node) bool {
			if walkErr != nil {
				return false
			}
			switch x := node.(type) {
			case *ast.CallExpr:
				callee := unwrapTypeArgs(x.Fun)
				allowed[callee], allowed[ast.Unparen(callee)] = true, true
				if isWorkflowFunc(info, callee, "ExecuteActivity") && len(x.Args) >= 2 {
					for _, expr := range markerChain(x.Args[1]) {
						allowed[expr], markers[expr] = true, true
					}
				}
				decl := calledDecl(info, decls, callee, pkgPath)
				if decl == nil || seen[decl] || generated[decl] || activityImpls[pkgPath+"."+funcKey(decl)] != "" {
					return true
				}
				if start, ok := workflows[decl.Name.Name]; ok && decl.Recv == nil {
					walkErr = fmt.Errorf("%s: %s 是 @Workflow，不能直接调用；用 %s 启动子 Workflow", fset.Position(x.Pos()), decl.Name.Name, start)
					return false
				}
				seen[decl] = true
				helpers = append(helpers, helperFunc{file: fset.Position(decl.Pos()).Filename, key: funcKey(decl)})
				queue = append(queue, decl)
			case *ast.Ident:
				if _, ok := info.Uses[x].(*gotypes.Var); ok && isWorkflowVariable(info, x) {
					walkErr = workflowVariableError(fset.Position(x.Pos()), x)
				}
				if fnObj, ok := info.Uses[x].(*gotypes.Func); ok && !allowed[x] && fnObj.Pkg() != nil && fnObj.Pkg().Path() == pkgPath && fnObj.Type().(*gotypes.Signature).Recv() == nil {
					walkErr = fmt.Errorf("%s: 本包函数 %s 不能作为值使用：Workflow 程序只包含被调用的同包函数；需要函数值时写闭包 func(...) { ... %s(...) ... }", fset.Position(x.Pos()), x.Name, x.Name)
				}
			case *ast.SelectorExpr:
				for _, expr := range []ast.Expr{x.X, x} {
					if isWorkflowVariable(info, expr) {
						walkErr = workflowVariableError(fset.Position(x.Pos()), expr)
						return false
					}
				}
				selection := info.Selections[x]
				if walkErr = rejectActivityMethod(pkg, x, selection, activityImpls); walkErr != nil {
					return false
				}
				if !markers[x] {
					walkErr = rejectForeignUse(pkg, x, allowed[x])
					if walkErr != nil {
						return false
					}
				}
				if selection != nil && selection.Kind() == gotypes.MethodVal && !allowed[x] && selection.Obj().Pkg() != nil && selection.Obj().Pkg().Path() == pkgPath {
					walkErr = fmt.Errorf("%s: 方法 %s 不能作为值使用：Workflow 程序只包含被调用的同包方法；需要函数值时写闭包", fset.Position(x.Pos()), x.Sel.Name)
				}
				if selection != nil && walkErr == nil {
					walkErr = rejectUnboundTimeMethod(fset, x, selection)
				}
			}
			return walkErr == nil
		})
		if walkErr != nil {
			return nil, walkErr
		}
	}
	return helpers, nil
}

// activityImplementations 是全部可见的本地 @Activity 实现 → 生成的桥名，键为 "<import path>.<函数名或 Type.Method>"。
func activityImplementations(contracts map[string][]Contract) map[string]string {
	out := map[string]string{}
	for path, list := range contracts {
		for key, contract := range indexActivityImplementations(list) {
			out[path+"."+key] = contract.CallName
		}
	}
	return out
}

// rejectActivityMethod 拒绝用到 @Activity 方法，包括写成 workflow.ExecuteActivity 的参数：Workflow 程序里没有接收者
// 实例，Activity 由生成的桥调度。
func rejectActivityMethod(pkg loadedPackage, sel *ast.SelectorExpr, selection *gotypes.Selection, activityImpls map[string]string) error {
	if selection == nil {
		return nil
	}
	fn, ok := selection.Obj().(*gotypes.Func)
	if !ok || fn.Pkg() == nil {
		return nil
	}
	named, ok := gotypes.Unalias(derefType(fn.Signature().Recv().Type())).(*gotypes.Named)
	if !ok {
		return nil
	}
	bridge := activityImpls[fn.Pkg().Path()+"."+named.Obj().Name()+"."+fn.Name()]
	if bridge == "" {
		return nil
	}
	if fn.Pkg().Path() != pkg.path {
		bridge = fn.Pkg().Name() + "." + bridge
	}
	return fmt.Errorf("%s: 方法 %s.%s 是 @Activity，Workflow 里没有它的接收者；用生成的桥 %s 调度",
		pkg.fset.Position(sel.Pos()), named.Obj().Name(), fn.Name(), bridge)
}

// isWorkflowVariable 判断 expr 是不是 @Workflow 的定义变量（registration.Workflow）。
func isWorkflowVariable(info *gotypes.Info, expr ast.Expr) bool {
	named, ok := info.TypeOf(expr).(*gotypes.Named)
	return ok && named.Obj().Pkg() != nil && named.Obj().Pkg().Path() == registrationSDKPath && named.Obj().Name() == "Workflow"
}

func workflowVariableError(pos token.Position, expr ast.Expr) error {
	name := gotypes.ExprString(expr)
	return fmt.Errorf("%s: Workflow 定义变量 %s 只能用在普通 Go 代码里；Workflow 里启动子 Workflow 用生成的桥 ExecuteXxxChild，其他地方用生成的常量 XxxWorkflowType 或字符串", pos, name)
}

// rejectNilFuncs 拒绝直接写在函数类型位置上的 nil（实参、返回值、append 的元素、slice 元素赋值）：运行时核对函数类型，
// nil 字面量通不过，Run 停住；函数变量的零值可以传。
func rejectNilFuncs(fset *token.FileSet, info *gotypes.Info, fn *ast.FuncDecl) error {
	var err error
	check := func(expr ast.Expr, target gotypes.Type) {
		if target == nil || err != nil || !info.Types[expr].IsNil() {
			return
		}
		if _, isFunc := target.Underlying().(*gotypes.Signature); isFunc {
			err = fmt.Errorf("%s: 这里的 nil 是函数类型，Workflow 程序不能直接写；先声明 var f %s，再用 f", fset.Position(expr.Pos()), gotypes.TypeString(target, (*gotypes.Package).Name))
		}
	}
	sliceElem := func(typ gotypes.Type) gotypes.Type {
		if typ == nil {
			return nil
		}
		if slice, ok := typ.Underlying().(*gotypes.Slice); ok {
			return slice.Elem()
		}
		return nil
	}
	var walk func(node ast.Node, results *gotypes.Tuple)
	walk = func(node ast.Node, results *gotypes.Tuple) {
		ast.Inspect(node, func(node ast.Node) bool {
			switch x := node.(type) {
			case *ast.FuncLit:
				if signature, ok := info.TypeOf(x).(*gotypes.Signature); ok {
					walk(x.Body, signature.Results())
				}
				return false
			case *ast.ReturnStmt:
				if results != nil && len(x.Results) == results.Len() {
					for i, expr := range x.Results {
						check(expr, results.At(i).Type())
					}
				}
			case *ast.AssignStmt:
				for i, lhs := range x.Lhs {
					if index, ok := lhs.(*ast.IndexExpr); ok && len(x.Rhs) == len(x.Lhs) {
						check(x.Rhs[i], sliceElem(info.TypeOf(index.X)))
					}
				}
			case *ast.CallExpr:
				if ident, ok := ast.Unparen(x.Fun).(*ast.Ident); ok && info.Uses[ident] == gotypes.Universe.Lookup("append") {
					for _, expr := range x.Args[1:] {
						check(expr, sliceElem(info.TypeOf(x.Args[0])))
					}
					return true
				}
				signature, ok := info.TypeOf(x.Fun).(*gotypes.Signature)
				if !ok || !info.Types[x.Fun].IsValue() || signature.Variadic() || signature.Params().Len() != len(x.Args) || isSDKCall(info, x.Fun) {
					return true
				}
				for i, expr := range x.Args {
					check(expr, signature.Params().At(i).Type())
				}
			}
			return true
		})
	}
	if signature, ok := info.TypeOf(fn.Name).(*gotypes.Signature); ok {
		walk(fn.Body, signature.Results())
	}
	return err
}

// rejectReceiveIntoNilFunc 拒绝把 Channel 的值接收到没有初始值的函数变量：运行时按变量当前的值确定类型，nil 函数
// 没有类型，Run 停住。
func rejectReceiveIntoNilFunc(fset *token.FileSet, info *gotypes.Info, fn *ast.FuncDecl) error {
	unset := map[gotypes.Object]bool{}
	ast.Inspect(fn.Body, func(node ast.Node) bool {
		if spec, ok := node.(*ast.ValueSpec); ok && len(spec.Values) == 0 {
			for _, name := range spec.Names {
				if object := info.Defs[name]; object != nil {
					_, unset[object] = object.Type().Underlying().(*gotypes.Signature)
				}
			}
		}
		return true
	})
	var err error
	ast.Inspect(fn.Body, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok || err != nil || !isSDKCall(info, call.Fun) {
			return err == nil
		}
		if callee := calledFunc(info, ast.Unparen(unwrapTypeArgs(call.Fun))); !strings.HasPrefix(callee.Name(), "Receive") {
			return true
		}
		for _, arg := range call.Args {
			address, ok := ast.Unparen(arg).(*ast.UnaryExpr)
			if !ok || address.Op != token.AND {
				continue
			}
			if target, ok := ast.Unparen(address.X).(*ast.Ident); ok && unset[info.Uses[target]] {
				err = fmt.Errorf("%s: 函数变量 %s 没有初始值，不能接收 Channel 的值；声明时先给它一个函数", fset.Position(arg.Pos()), target.Name)
			}
		}
		return err == nil
	})
	return err
}

// isSDKCall 判断被调用的是不是 SDK 的函数或方法：它们是宿主函数，不核对实参的函数类型。
func isSDKCall(info *gotypes.Info, callee ast.Expr) bool {
	fn := calledFunc(info, ast.Unparen(unwrapTypeArgs(callee)))
	return fn != nil && fn.Pkg() != nil && fn.Pkg().Path() == workflowSDKPath
}

// rejectLoopStructCapture 拒绝闭包捕获三段式 for 里被原地修改的结构体循环变量：Go 每轮复制一个新变量，Workflow
// 程序里各轮的变量指向同一个结构体，闭包会读到别的轮次写入的值，结果与 Go 不同而且没有报错。原地修改指给字段
// 赋值、取地址与调用指针方法；整体赋值的变量不受影响。就地调用的闭包与 SideEffect 的闭包在本轮执行，读到的值正确。
func rejectLoopStructCapture(fset *token.FileSet, info *gotypes.Info, fn *ast.FuncDecl) error {
	var err error
	ast.Inspect(fn.Body, func(node ast.Node) bool {
		loop, ok := node.(*ast.ForStmt)
		if !ok || err != nil {
			return err == nil
		}
		init, ok := loop.Init.(*ast.AssignStmt)
		if !ok {
			return true
		}
		variables := map[gotypes.Object]bool{}
		for _, expr := range init.Lhs {
			if ident, ok := expr.(*ast.Ident); ok && info.Defs[ident] != nil {
				if _, isStruct := info.Defs[ident].Type().Underlying().(*gotypes.Struct); isStruct {
					variables[info.Defs[ident]] = false
				}
			}
		}
		if len(variables) == 0 {
			return true
		}
		// mutated 标记 expr 所在的结构体变量被原地修改。
		mutated := func(expr ast.Expr) {
			for {
				switch x := ast.Unparen(expr).(type) {
				case *ast.SelectorExpr:
					expr = x.X
				case *ast.IndexExpr:
					expr = x.X
				case *ast.Ident:
					if _, ok := variables[info.Uses[x]]; ok {
						variables[info.Uses[x]] = true
					}
					return
				default:
					return
				}
			}
		}
		write := func(expr ast.Expr) {
			if _, whole := ast.Unparen(expr).(*ast.Ident); !whole {
				mutated(expr)
			}
		}
		ast.Inspect(loop, func(node ast.Node) bool {
			switch x := node.(type) {
			case *ast.AssignStmt:
				for _, lhs := range x.Lhs {
					write(lhs)
				}
			case *ast.IncDecStmt:
				write(x.X)
			case *ast.UnaryExpr:
				if x.Op == token.AND {
					mutated(x.X)
				}
			case *ast.SelectorExpr:
				if selection := info.Selections[x]; selection != nil && selection.Kind() == gotypes.MethodVal {
					if _, pointer := selection.Obj().(*gotypes.Func).Signature().Recv().Type().(*gotypes.Pointer); pointer {
						mutated(x.X)
					}
				}
			}
			return true
		})
		immediate := map[*ast.FuncLit]bool{}
		ast.Inspect(loop.Body, func(node ast.Node) bool {
			switch x := node.(type) {
			case *ast.DeferStmt:
				// defer func(){...}() 在函数返回时才执行。
				if literal, ok := ast.Unparen(x.Call.Fun).(*ast.FuncLit); ok {
					immediate[literal] = false
				}
			case *ast.CallExpr:
				if literal, ok := ast.Unparen(x.Fun).(*ast.FuncLit); ok {
					if _, seen := immediate[literal]; !seen {
						immediate[literal] = true
					}
				}
				if isWorkflowFunc(info, x.Fun, "SideEffect") || isWorkflowFunc(info, x.Fun, "MutableSideEffect") {
					for _, arg := range x.Args {
						if literal, ok := ast.Unparen(arg).(*ast.FuncLit); ok {
							immediate[literal] = true
						}
					}
				}
			case *ast.FuncLit:
				if immediate[x] {
					return true
				}
				ast.Inspect(x.Body, func(node ast.Node) bool {
					if ident, ok := node.(*ast.Ident); ok && err == nil && variables[info.Uses[ident]] {
						err = fmt.Errorf("%s: 闭包不能捕获循环里原地修改的结构体循环变量 %s：Workflow 程序里各轮共用一个结构体；在循环体开头复制一份（current := %s），闭包里用副本", fset.Position(ident.Pos()), ident.Name, ident.Name)
					}
					return err == nil
				})
				return false
			}
			return err == nil
		})
		return err == nil
	})
	return err
}

// rejectForeignUse 拒绝程序里不存在的其他包符号：变量、不是直接调用的函数，以及本模块其他包的方法（能搬动的值
// 接收者调用此时已经改成函数调用）。宿主包与标准库按原样处理。
func rejectForeignUse(pkg loadedPackage, sel *ast.SelectorExpr, called bool) error {
	pos := pkg.fset.Position(sel.Pos())
	inModule := func(other *gotypes.Package) bool {
		return other != nil && other.Path() != pkg.path && !slices.Contains(hostPackages, other.Path()) &&
			(other.Path() == pkg.modulePath || strings.HasPrefix(other.Path(), pkg.modulePath+"/"))
	}
	if selection := pkg.info.Selections[sel]; selection != nil {
		// 声明类型的方法由翻译器处理：列出的绑定到宿主函数，没列出的报错并给出可用的名字。
		if named, _ := gotypes.Unalias(derefType(selection.Recv())).(*gotypes.Named); pkg.declared.declares(named) {
			return nil
		}
		if selection.Kind() != gotypes.FieldVal && inModule(selection.Obj().Pkg()) {
			return foreignMethodError(pos, selection.Obj(), methodRefusal(selection, called))
		}
		return nil
	}
	object := pkg.info.Uses[sel.Sel]
	if object == nil || object.Pkg() == nil {
		return nil
	}
	path := object.Pkg().Path()
	if path == pkg.path || slices.Contains(hostPackages, path) || isStdImportPath(path) && !inModule(object.Pkg()) {
		return nil
	}
	name := object.Pkg().Name() + "." + object.Name()
	switch object := object.(type) {
	case *gotypes.Var:
		if !isBoundVar(object) {
			return foreignVariableError(pos, name)
		}
	case *gotypes.Func:
		if !called {
			return foreignFuncValueError(pos, name)
		}
	}
	return nil
}

// rejectFixedArrays 拒绝 workflow 函数（含签名）里类型为定长数组的表达式，包括 [N]T 类型字面量、
// 底层是数组的具名类型与数组字段：Go 的数组赋值与传参是复制，WLang 只有引用语义的 slice，
// 翻译后 b := a 会与 a 共享元素。
func rejectFixedArrays(fset *token.FileSet, info *gotypes.Info, fn *ast.FuncDecl) error {
	var found ast.Expr
	ast.Inspect(fn, func(node ast.Node) bool {
		if found != nil {
			return false
		}
		if expr, ok := node.(ast.Expr); ok {
			if tv, ok := info.Types[expr]; ok && tv.Type != nil {
				if _, isArray := tv.Type.Underlying().(*gotypes.Array); isArray {
					found = expr
				}
			}
		}
		return found == nil
	})
	if found == nil {
		return nil
	}
	return fmt.Errorf("%s: workflow 里不支持定长数组 %s（%s）：Go 的数组赋值与传参是复制，Workflow 程序里只有引用语义的 slice；改用 slice（[]T）",
		fset.Position(found.Pos()), gotypes.ExprString(found), info.Types[found].Type)
}

// sourceTypeErrors 报告包源码里的类型错误。两类错误可能只是生成文件还没生成或已过时，不报：位置在生成文件里的，
// 以及提到未定义名字的（首次生成时的 WorkflowDefinition、其他包的 ExecuteXChild）。被翻译的函数里未定义的名字
// 在桥调用重写之后由 undefinedInWorkflow 报告。
func sourceTypeErrors(files []*ast.File, typeErrors []gotypes.Error) error {
	var errs []error
	for _, e := range typeErrors {
		if undefinedName(e) || slices.ContainsFunc(files, func(file *ast.File) bool {
			return ast.IsGenerated(file) && file.FileStart <= e.Pos && e.Pos < file.FileEnd
		}) {
			continue
		}
		errs = append(errs, e)
	}
	return errors.Join(errs...)
}

func undefinedName(e gotypes.Error) bool {
	return strings.Contains(e.Msg, "undefined") || strings.Contains(e.Msg, "missing method") || strings.Contains(e.Msg, "could not import")
}

// undefinedInWorkflow 报告 fn 里未定义的名字；typeErrors 是桥调用重写之后的类型错误，重写后的源码不再引用
// 生成的桥函数。
func undefinedInWorkflow(fn *ast.FuncDecl, typeErrors []gotypes.Error) error {
	var errs []error
	for _, e := range typeErrors {
		if undefinedName(e) && fn.Pos() <= e.Pos && e.Pos < fn.End() {
			errs = append(errs, e)
		}
	}
	return errors.Join(errs...)
}

// loadedPackage 是一次类型检查的结果。
type loadedPackage struct {
	declared   *DeclaredTypes
	fset       *token.FileSet
	files      []*ast.File
	types      *gotypes.Package
	info       *gotypes.Info
	path       string
	modulePath string // 所在模块；只检查单个文件时为空
	typeErrors []gotypes.Error
}

// loadPackage 加载 filename 所在包的语法树、类型信息与类型错误，files（路径 → 内容）覆盖磁盘上的同名文件。
// dir 为空时只检查 filename 这一个文件，解析不了非标准库的依赖，不返回类型错误。
func (l *packageLoader) loadPackage(files map[string][]byte, filename, dir string) (loadedPackage, error) {
	fset := token.NewFileSet()
	if dir != "" {
		overlay, err := changedFiles(files)
		if err != nil {
			return loadedPackage{}, err
		}
		if pkg, ok := l.load(dir, overlay); ok {
			return pkg, nil
		}
		loaded, err := packages.Load(&packages.Config{
			Dir:     dir,
			Fset:    fset,
			Overlay: overlay,
			Mode: packages.NeedName | packages.NeedFiles | packages.NeedSyntax | packages.NeedTypes | packages.NeedTypesInfo |
				packages.NeedModule,
		}, ".")
		if err == nil && len(loaded) == 1 && loaded[0].TypesInfo != nil {
			pkg := loadedPackage{fset: fset, files: loaded[0].Syntax, types: loaded[0].Types, info: loaded[0].TypesInfo, path: loaded[0].PkgPath, typeErrors: loaded[0].TypeErrors}
			if loaded[0].Module != nil {
				pkg.modulePath = loaded[0].Module.Path
			}
			return pkg, nil
		}
	}
	src := files[filename]
	file, err := parser.ParseFile(fset, filename, src, parser.ParseComments)
	if err != nil {
		return loadedPackage{}, err
	}
	info := &gotypes.Info{
		Defs:       map[*ast.Ident]gotypes.Object{},
		Uses:       map[*ast.Ident]gotypes.Object{},
		Selections: map[*ast.SelectorExpr]*gotypes.Selection{},
		Types:      map[ast.Expr]gotypes.TypeAndValue{},
	}
	config := gotypes.Config{Importer: singleFileImporter{std: importer.Default()}, Error: func(error) {}}
	types, _ := config.Check(file.Name.Name, fset, []*ast.File{file}, info)
	return loadedPackage{fset: fset, files: []*ast.File{file}, types: types, info: info, path: file.Name.Name}, nil
}

// changedFiles 返回 files 里与磁盘内容不同的文件（键为绝对路径），用作 packages.Config.Overlay。
// go/packages 在 Overlay 非空时弃用全部导出数据，把每个依赖（含标准库）从源码做类型检查，一次加载慢一个数量级，
// 与磁盘一致的内容因此不放进去。
func changedFiles(files map[string][]byte) (map[string][]byte, error) {
	changed := make(map[string][]byte, len(files))
	for name, content := range files {
		absolute, err := filepath.Abs(name)
		if err != nil {
			return nil, err
		}
		if disk, err := os.ReadFile(absolute); err == nil && bytes.Equal(disk, content) {
			continue
		}
		changed[absolute] = content
	}
	return changed, nil
}

// singleFileImporter 是单文件检查（GenerateFromSource）用的 importer：标准库取编译器的导出数据；
// sdk/workflow 从源码检查，让 workflow.Now 等调用的结果有类型，time 方法的诊断才能生效。
// 源码 importer 缓存已检查的包，进程内共用一个，由 sdkSourceMu 串行。
type singleFileImporter struct {
	std gotypes.Importer
}

var (
	sdkSourceMu       sync.Mutex
	sdkSourceImporter gotypes.Importer
)

func (i singleFileImporter) Import(path string) (*gotypes.Package, error) {
	if path != workflowSDKPath {
		return i.std.Import(path)
	}
	sdkSourceMu.Lock()
	defer sdkSourceMu.Unlock()
	if sdkSourceImporter == nil {
		sdkSourceImporter = importer.ForCompiler(token.NewFileSet(), "source", nil)
	}
	return sdkSourceImporter.Import(path)
}

// calledDecl 返回调用目标在本包里的声明：普通函数或方法。
func calledDecl(info *gotypes.Info, decls map[gotypes.Object]*ast.FuncDecl, callee ast.Expr, pkgPath string) *ast.FuncDecl {
	var obj gotypes.Object
	switch x := callee.(type) {
	case *ast.Ident:
		obj = info.Uses[x]
	case *ast.SelectorExpr:
		if selection := info.Selections[x]; selection != nil && selection.Kind() == gotypes.MethodVal {
			obj = selection.Obj()
		}
	}
	fn, ok := obj.(*gotypes.Func)
	if !ok || fn.Pkg() == nil || fn.Pkg().Path() != pkgPath {
		return nil
	}
	return decls[fn]
}

// isWorkflowFunc 判断 callee 是否为 sdk/workflow 的 name 函数。
func isWorkflowFunc(info *gotypes.Info, callee ast.Expr, name string) bool {
	selector, ok := callee.(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != name {
		return false
	}
	fn, ok := info.Uses[selector.Sel].(*gotypes.Func)
	if ok && fn.Pkg() != nil {
		return fn.Pkg().Path() == workflowSDKPath
	}
	// 类型信息缺失（单文件检查找不到 SDK）时按包名判断。
	root, ok := selector.X.(*ast.Ident)
	return ok && root.Name == "workflow"
}

// unwrapTypeArgs 去掉泛型实例化 F[T](...) 的类型实参，返回被调用的函数表达式。
func unwrapTypeArgs(expr ast.Expr) ast.Expr {
	switch x := expr.(type) {
	case *ast.IndexExpr:
		return x.X
	case *ast.IndexListExpr:
		return x.X
	case *ast.ParenExpr:
		return unwrapTypeArgs(x.X)
	}
	return expr
}

// funcKey 是 findFuncDecl 使用的名字：函数名，方法为 "Type.Method"。
func funcKey(fn *ast.FuncDecl) string {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return fn.Name.Name
	}
	return receiverTypeName(fn.Recv.List[0].Type) + "." + fn.Name.Name
}

func receiverTypeName(expr ast.Expr) string {
	switch x := expr.(type) {
	case *ast.StarExpr:
		return receiverTypeName(x.X)
	case *ast.IndexExpr:
		return receiverTypeName(x.X)
	case *ast.IndexListExpr:
		return receiverTypeName(x.X)
	case *ast.Ident:
		return x.Name
	}
	return ""
}

func samePath(a, b string) bool {
	absA, errA := filepath.Abs(a)
	absB, errB := filepath.Abs(b)
	return errA == nil && errB == nil && filepath.Clean(absA) == filepath.Clean(absB)
}

// boundTimeMethods 是 Worker 给 workflow 代码里的 time.Time 值绑定的方法（interpreter 的 workflowTime）。
var boundTimeMethods = []string{"Add", "After", "Before", "Equal", "Format", "String", "Sub", "Unix", "UnixMilli"}

// rejectUnboundTimeMethod 拒绝 Worker 没有绑定的 time.Time 方法与全部 time.Duration 方法：
// 这些调用能通过 Go 编译，运行期却找不到方法。time.Duration 在 WLang 里是 int64 纳秒，没有方法。
func rejectUnboundTimeMethod(fset *token.FileSet, sel *ast.SelectorExpr, selection *gotypes.Selection) error {
	if selection.Kind() != gotypes.MethodVal && selection.Kind() != gotypes.MethodExpr {
		return nil
	}
	named, ok := gotypes.Unalias(derefType(selection.Recv())).(*gotypes.Named)
	if !ok || named.Obj().Pkg() == nil || named.Obj().Pkg().Path() != "time" {
		return nil
	}
	method := sel.Sel.Name
	switch named.Obj().Name() {
	case "Time":
		if slices.Contains(boundTimeMethods, method) {
			return nil
		}
		return fmt.Errorf("%s: time.Time 的方法 %s 在 Workflow 里不可用；可用的方法是 %s", fset.Position(sel.Sel.Pos()), method, strings.Join(boundTimeMethods, "、"))
	case "Duration":
		return fmt.Errorf("%s: time.Duration 的方法 %s 在 Workflow 里不可用：time.Duration 在 Workflow 里是 int64 纳秒，没有方法；用整数运算，例如 d / time.Millisecond", fset.Position(sel.Sel.Pos()), method)
	}
	return nil
}

func derefType(t gotypes.Type) gotypes.Type {
	if pointer, ok := t.(*gotypes.Pointer); ok {
		return pointer.Elem()
	}
	return t
}
