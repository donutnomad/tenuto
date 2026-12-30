package sdkgen

import (
	"fmt"
	"go/ast"
	"go/constant"
	"go/token"
	gotypes "go/types"
	"sort"
	"strconv"
	"strings"

	"github.com/donutnomad/wlang/capability"
)

// lowerTyped 在 lowerWorkflowSource 之后、翻译之前，按 Go 类型信息改写源码。两个语义级别都改写直接作为 return
// 结果的 &x 与 &T{...}（见 rewriteReturnedAddress）；其余改写针对 WLang 运算结果与 Go 不同的写法：
//
//   - 一侧静态类型是 any、另一侧不是 nil 的 == / !=：改成 workflow.Equal(a, b)，按 Go 的接口比较规则比较
//     动态类型与值；
//   - slice、map 与 nil 的 == / !=：改成 workflow.IsNil(x)，判断是否为 nil 值（空 slice 与空 map 不是 nil）；
//   - 两侧都是指向 struct 的指针（都不是 nil 字面量）的 == / !=：改成 workflow.SamePointer(a, b)，按地址比较；
//     WLang 的 == 比较指向的内容。其余指针（*[]T、*map、*基础类型）的载体是指向的值本身，没有地址可比，保持按
//     内容比较（go-subset 列为差异）；
//   - tag 或 case 表达式是 any 的 switch：tag 先求值一次存入临时变量，每个 case 用 workflow.Equal 比较；
//   - any 与 nil 的 == / !=：改成 workflow.Equal(x, nil)，按动态类型判断（装着 nil 指针的 any 不等于 nil）；
//   - 类型是 slice 或 map 的 nil（赋值、return、实参、复合字面量的元素与字段）：改成该类型的零值，之后能 append、range。
//
// 上面列出的是 v1 的值语义补偿，v1 输出冻结（内容版本不变）。v2 的解释器自己实现接口比较、nil、指针身份与
// 数值转换，v2 下另外只保留产品规则的检查（Channel 的 Receive 目标、Future 的 Get 目标）。
//
// 改写是 Go 到 Go 的等价变换，写在原来的行上，后续诊断的行号不变。一次类型检查算出全部改写；
// 嵌套的改写（外层改写的操作数里还有改写）在拼外层文本时先应用内层。
func lowerTyped(sources workflowSources, workflowFile, dir string, level capability.Level) ([]errorValue, *gotypes.Package, error) {
	pkg, err := sources.loader.loadPackage(sources.files, workflowFile, dir)
	if err != nil {
		return nil, nil, err
	}
	fset, files, info, pkgPath, typeErrors := pkg.fset, pkg.files, pkg.info, pkg.path, pkg.typeErrors
	rewriters := map[string]*typedRewriter{}
	var errorValues []errorValue
	for _, fn := range sources.funcs {
		rewriter := rewriters[fn.file]
		if rewriter == nil {
			file := fileNamed(fset, files, fn.file)
			if file == nil {
				return nil, nil, fmt.Errorf("%s: 类型检查没有包含这个文件", fn.file)
			}
			rewriter = &typedRewriter{level: level, fset: fset, info: info, file: file, src: sources.files[fn.file], filename: fn.file, pkgPath: pkgPath, imports: importTable(file), singleFile: dir == ""}
			rewriters[fn.file] = rewriter
		}
		decl := findFuncDecl(rewriter.file, fn.key)
		if decl == nil || decl.Body == nil {
			continue
		}
		if err := undefinedInWorkflow(decl, typeErrors); err != nil {
			return nil, nil, err
		}
		rewriter.names = collectNames(decl)
		rewriter.decl = decl
		rewriter.rewrite(decl.Body)
		errorValues = append(errorValues, findErrorValues(fset, info, decl)...)
		if rewriter.err != nil {
			return nil, nil, rewriter.err
		}
	}
	for name, rewriter := range rewriters {
		if len(rewriter.edits) == 0 {
			continue
		}
		if rewriter.needsWorkflowImport && workflowImportAlias(rewriter.file) == "" {
			edit, err := importEdit(fset, rewriter.file, name, "workflow "+strconv.Quote(workflowSDKPath))
			if err != nil {
				return nil, nil, err
			}
			rewriter.edits = append(rewriter.edits, edit)
		}
		sources.files[name] = applyEdits(rewriter.src, rewriter.edits)
	}
	return errorValues, pkg.types, nil
}

func fileNamed(fset *token.FileSet, files []*ast.File, name string) *ast.File {
	for _, file := range files {
		if samePath(fset.Position(file.Pos()).Filename, name) {
			return file
		}
	}
	return nil
}

type typedRewriter struct {
	// level 是程序的语义级别：v2 不做值语义补偿。
	level    capability.Level
	fset     *token.FileSet
	info     *gotypes.Info
	file     *ast.File
	src      []byte
	filename string
	pkgPath  string
	// imports 是本文件的 import 别名 → path，用于在改写里写出其他包的类型名。
	imports map[string]string
	// names 是当前函数里已出现的标识符，用于给临时变量取名。
	names map[string]bool
	// decl 是正在改写的函数，return nil 按它的结果类型改写。
	decl *ast.FuncDecl
	// edits 互不重叠：登记外层改写时，落在它范围内的内层改写已并入它的文本。
	edits               []sourceEdit
	needsWorkflowImport bool
	err                 error
	// singleFile 表示没有包目录、只检查这一个文件（GenerateFromSource 不给 Dir）。这时 go2wlang 的类型检查
	// 解析不了 SDK 等非标准库包，值依赖它们的常量要在这里折叠，见 rewriteOpaqueConst。
	singleFile bool
}

// rewrite 后序遍历函数体：子节点的改写先于父节点登记。
func (r *typedRewriter) rewrite(body *ast.BlockStmt) {
	var stack []ast.Node
	ast.Inspect(body, func(node ast.Node) bool {
		if r.err != nil {
			return false
		}
		if node != nil {
			// 转换检查按先序：外层转换先报（string(rune(x)) 报 string）。
			if call, ok := node.(*ast.CallExpr); ok {
				if r.level != capability.V2 {
					r.checkConversion(call)
				}
				r.checkChannelReceive(call)
				r.checkFutureGetTarget(call)
			}
			if sel, ok := node.(*ast.SelectorExpr); ok {
				r.checkProtocolUse(sel)
			}
			if expr, ok := node.(ast.Expr); ok {
				r.checkCodecError(expr)
			}
			stack = append(stack, node)
			return true
		}
		current := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		var parent ast.Node
		if len(stack) > 0 {
			parent = stack[len(stack)-1]
		}
		if ident, ok := current.(*ast.Ident); ok {
			r.rewriteOpaqueConst(ident)
		}
		if ret, ok := current.(*ast.ReturnStmt); ok {
			r.rewriteReturnedAddress(ret, r.enclosingResults(stack))
		}
		if r.level == capability.V2 {
			return true
		}
		switch x := current.(type) {
		case *ast.BinaryExpr:
			r.rewriteComparison(x)
		case *ast.SwitchStmt:
			r.rewriteSwitch(x, parent)
		case *ast.Ident:
			r.rewriteTypedNil(x, stack)
		}
		return true
	})
}

func (r *typedRewriter) rewriteComparison(x *ast.BinaryExpr) {
	if x.Op != token.EQL && x.Op != token.NEQ {
		return
	}
	negate := ""
	if x.Op == token.NEQ {
		negate = "!"
	}
	xNil, yNil := r.isNil(x.X), r.isNil(x.Y)
	switch {
	case xNil && yNil:
	case xNil || yNil:
		operand := x.X
		if xNil {
			operand = x.Y
		}
		switch operandType := r.typeOf(operand); {
		case isSliceOrMap(operandType):
			r.replace(x.Pos(), x.End(), fmt.Sprintf("%sworkflow.IsNil(%s)", negate, r.text(operand.Pos(), operand.End())))
		case isEmptyInterface(operandType):
			// any 与 nil 比较按动态类型：装着 nil 指针、nil slice 的 any 不等于 nil。
			r.replace(x.Pos(), x.End(), fmt.Sprintf("%sworkflow.Equal(%s, nil)", negate, r.text(operand.Pos(), operand.End())))
		default:
			return
		}
	case isEmptyInterface(r.typeOf(x.X)) || isEmptyInterface(r.typeOf(x.Y)):
		r.replace(x.Pos(), x.End(), fmt.Sprintf("%sworkflow.Equal(%s, %s)", negate,
			r.text(x.X.Pos(), x.X.End()), r.text(x.Y.Pos(), x.Y.End())))
	case isStructPointer(r.typeOf(x.X)) && isStructPointer(r.typeOf(x.Y)):
		r.replace(x.Pos(), x.End(), fmt.Sprintf("%sworkflow.SamePointer(%s, %s)", negate,
			r.text(x.X.Pos(), x.X.End()), r.text(x.Y.Pos(), x.Y.End())))
	default:
		return
	}
	r.needsWorkflowImport = true
}

// rewriteSwitch 把 `switch init; tag { case a, b: ... }` 改成
// `switch zzTag := (tag); { case workflow.Equal(zzTag, a) || workflow.Equal(zzTag, b): ... }`；
// 有 init 时外面套一层 `if true { init; switch zzTag := (tag); { ... } }`：init 声明的变量只在这一层可见。
// go2wlang 把裸块 `{ ... }` 展平到外层作用域，init 里的同名变量会覆盖外层变量；它对带 init 的 switch
// 也用 `if true` 包裹。
func (r *typedRewriter) rewriteSwitch(s *ast.SwitchStmt, parent ast.Node) {
	if s.Tag == nil {
		return
	}
	interfaceCompare := isEmptyInterface(r.typeOf(s.Tag))
	hasCases := false
	for _, raw := range s.Body.List {
		for _, expr := range raw.(*ast.CaseClause).List {
			hasCases = true
			interfaceCompare = interfaceCompare || isEmptyInterface(r.typeOf(expr))
		}
	}
	if !interfaceCompare || !hasCases {
		return
	}
	if _, labeled := parent.(*ast.LabeledStmt); labeled && s.Init != nil {
		r.fail(s, "带标签的 switch 在 tag 是 any 时不能带初始化语句；把 %s 移到 switch 之前", r.text(s.Init.Pos(), s.Init.End()))
		return
	}
	tag := r.freeName("zzTag")
	for _, raw := range s.Body.List {
		clause := raw.(*ast.CaseClause)
		if len(clause.List) == 0 {
			continue
		}
		first, last := clause.List[0], clause.List[len(clause.List)-1]
		conditions := make([]string, 0, len(clause.List))
		for _, expr := range clause.List {
			conditions = append(conditions, fmt.Sprintf("workflow.Equal(%s, %s)", tag, r.text(expr.Pos(), expr.End())))
		}
		r.replace(first.Pos(), last.End(), strings.Join(conditions, " || "))
	}
	header := fmt.Sprintf("switch %s := (%s); ", tag, r.text(s.Tag.Pos(), s.Tag.End()))
	if s.Init != nil {
		header = "if true { " + r.text(s.Init.Pos(), s.Init.End()) + "; " + header
		r.insert(s.End(), " }")
	}
	r.replace(s.Switch, s.Body.Lbrace, header)
	r.needsWorkflowImport = true
}

// rewriteReturnedAddress 改写直接作为 return 结果的取址：go2wlang 只在调用实参里接受取址，指针经一次函数调用传出。
//
//   - `&x`、`&x.F`（x 是局部变量或参数）改成 `func(p *T) *T { return p }(&x)`；
//   - `&T{...}` 改成 `func() *T { v := T{...}; return func(p *T) *T { return p }(&v) }()`：整个结果是一次调用，
//     字面量里的函数调用与其他结果按 Go 的顺序从左到右求值。
//
// 其他取址形态（`&xs[i]` 等）保持原样，由 go2wlang 报诊断。指向非结构体的指针（运行期按指向的值处理）、非空接口
// 结果与具名结果变量（解释器里指针与 return 赋给它的值脱钩）在这里拒绝。
func (r *typedRewriter) rewriteReturnedAddress(s *ast.ReturnStmt, results *gotypes.Tuple) {
	if results == nil || results.Len() != len(s.Results) {
		return
	}
	for i, result := range s.Results {
		address, ok := unparen(result).(*ast.UnaryExpr)
		if !ok || address.Op != token.AND {
			continue
		}
		operand := unparen(address.X)
		_, literal := operand.(*ast.CompositeLit)
		if !literal && !isOutOperand(operand) {
			continue
		}
		source := r.text(address.Pos(), address.End())
		if !literal {
			root := r.pathRoot(operand)
			if root == nil {
				r.fail(address, "return %s 只支持局部变量、参数和它们的字段；先把值赋给局部变量", source)
				return
			}
			if r.isNamedResult(root) {
				r.fail(address, "不能 return %s：%s 是具名结果变量；改用局部变量保存值，再 return 它的地址", source, root.Name())
				return
			}
		}
		elem := r.typeOf(operand)
		if _, isStruct := elem.Underlying().(*gotypes.Struct); !isStruct {
			r.fail(address, "workflow 里只能返回指向结构体的指针，%s 指向 %s；改为返回值本身，或把它放进结构体字段后返回结构体指针", source, elem)
			return
		}
		if want := results.At(i).Type(); gotypes.IsInterface(want) && !isEmptyInterface(want) {
			r.fail(address, "结果类型是 %s 时不能 return %s；结果类型写成指向结构体的指针，或返回结构体值", want, source)
			return
		}
		name, ok := r.typeText(elem)
		if !ok {
			r.fail(address, "这里的取址需要写出类型 %s，但本文件没有导入它所在的包；先导入该包", elem)
			return
		}
		pointer := func(value string) string {
			param := r.freeName("zzPtr")
			return fmt.Sprintf("func(%s *%s) *%s { return %s }(&%s)", param, name, name, param, value)
		}
		var text string
		if literal {
			value := r.freeName("zzValue")
			text = fmt.Sprintf("func() *%s { %s := %s; return %s }()", name, value, r.text(operand.Pos(), operand.End()), pointer(value))
		} else {
			text = pointer(r.text(operand.Pos(), operand.End()))
		}
		r.replace(result.Pos(), result.End(), text)
	}
}

// pathRoot 返回变量或字段路径 expr 起点的变量；起点不是函数内声明的变量（含参数）时返回 nil。
func (r *typedRewriter) pathRoot(expr ast.Expr) *gotypes.Var {
	switch x := unparen(expr).(type) {
	case *ast.Ident:
		if variable, ok := r.info.Uses[x].(*gotypes.Var); ok && variable.Pkg() != nil && variable.Parent() != variable.Pkg().Scope() {
			return variable
		}
	case *ast.SelectorExpr:
		if selection := r.info.Selections[x]; selection != nil && selection.Kind() == gotypes.FieldVal {
			return r.pathRoot(x.X)
		}
	}
	return nil
}

// isNamedResult 报告 variable 是否是当前函数或其中某个函数字面量的具名结果。
func (r *typedRewriter) isNamedResult(variable *gotypes.Var) bool {
	found := false
	ast.Inspect(r.decl, func(node ast.Node) bool {
		if signature, ok := node.(*ast.FuncType); ok && signature.Results != nil {
			for _, field := range signature.Results.List {
				for _, name := range field.Names {
					found = found || r.info.Defs[name] == variable
				}
			}
		}
		return !found
	})
	return found
}

// checkProtocolUse 限定 Workflow 代码对 protocol 包的使用：运行时只绑定了 workflow.Info（protocol.WorkflowInfo 的别名）的
// 标量字段与方法。原因列表的元素是具名类型，解释器取不了它的 len、不能遍历，运行时才失败会让 Run 停住。
func (r *typedRewriter) checkProtocolUse(sel *ast.SelectorExpr) {
	if selection := r.info.Selections[sel]; selection != nil {
		name := selection.Obj().Name()
		if pkg := selection.Obj().Pkg(); pkg != nil && pkg.Path() == protocolPath && (name == "ContinueAsNewReasons" || name == "GetContinueAsNewReasons") {
			r.fail(sel, "workflow 里读不了 %s；判断是否该 Continue-As-New 用 GetContinueAsNewSuggested()", name)
		}
		return
	}
	if fn, ok := r.info.Uses[sel.Sel].(*gotypes.Func); ok && fn.Pkg() != nil && fn.Pkg().Path() == protocolPath {
		r.fail(sel, "workflow 里不能调用 protocol.%s；放进 Activity", fn.Name())
	}
}

// checkChannelReceive 拒绝 Receive 到接口类型的目标（`var v any; ch.Receive(ctx, &v)`）：Channel 在内存里传递
// 值的载体，接口目标得不到值原来的 WLang 类型。目标写成发送方的具体类型（string、结构体、map 等）。
func (r *typedRewriter) checkChannelReceive(call *ast.CallExpr) {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Receive" || len(call.Args) != 2 {
		return
	}
	named, ok := r.info.TypeOf(sel.X).(*gotypes.Named)
	if !ok || named.Obj().Pkg() == nil || named.Obj().Pkg().Path() != workflowSDKPath || named.Obj().Name() != "Channel" {
		return
	}
	target, ok := unparen(call.Args[1]).(*ast.UnaryExpr)
	if !ok || target.Op != token.AND {
		return
	}
	if targetType := r.info.TypeOf(target.X); targetType != nil && gotypes.IsInterface(targetType) {
		r.fail(call.Args[1], "Channel 的 Receive 目标不能是接口类型 %s；workflow 里 Channel 传递的值不带 Go 类型，目标写成发送方的具体类型（string、结构体、map 等）", targetType)
	}
}

// objectResultFutures 是结果按对象（map[string]any 载体）交给 Get 的 Future：Activity、Signal 与子 Workflow 的结果。
var objectResultFutures = map[string]bool{"ActivityFuture": true, "SignalFuture": true, "ChildWorkflowFuture": true, "ExternalWorkflowFuture": true}

// checkFutureGetTarget 拒绝 Activity、Signal、子 Workflow Future 的 Get 目标是基础类型（含具名基础类型）、slice、
// 指向非 struct 的指针或元素是基础类型的 map：这些结果在解释器里按对象载体解进目标，上述目标在第一次执行到 Get 时报
// E_TYPE（`out ... cannot initialize map[string]interface {}`），没有能运行的形态。目标写成结构体或 map[string]any。
func (r *typedRewriter) checkFutureGetTarget(call *ast.CallExpr) {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Get" || len(call.Args) != 2 {
		return
	}
	named, ok := r.info.TypeOf(sel.X).(*gotypes.Named)
	if !ok || named.Obj().Pkg() == nil || named.Obj().Pkg().Path() != workflowSDKPath || !objectResultFutures[named.Obj().Name()] {
		return
	}
	target, ok := unparen(call.Args[1]).(*ast.UnaryExpr)
	if !ok || target.Op != token.AND {
		return
	}
	targetType := r.info.TypeOf(target.X)
	// 自带 JSON 编码的类型与有方法的接口原样接收，写出的是不是 object 由发送方在运行时核对。
	if targetType == nil || opaqueObject(targetType) {
		return
	}
	unsupported := false
	switch underlying := targetType.Underlying().(type) {
	case *gotypes.Basic, *gotypes.Slice:
		unsupported = true
	case *gotypes.Pointer:
		_, isStruct := underlying.Elem().Underlying().(*gotypes.Struct)
		unsupported = !isStruct
	case *gotypes.Map:
		_, unsupported = underlying.Elem().Underlying().(*gotypes.Basic)
	}
	if unsupported {
		r.fail(call.Args[1], "workflow.%s 的 Get 目标不能是 %s：Activity、Signal 与子 Workflow 的结果按对象解码，目标写成结构体或 map[string]any（单个值包进结构体字段）", named.Obj().Name(), targetType)
	}
}

// checkConversion 拒绝改变值表示、转换目标不是 int 与 int64 的基础类型转换（float64(n)、string(65)、int32(x)）：
// WLang 的数值运算要求两侧类型一致，没有对应的转换。表示不变的转换照常翻译成原值：具名基础类型与其底层类型
// 互转（string(status)、Status("paid")、float64(amount)）。目标是 int、int64 的转换由 go2wlang 判断。
func (r *typedRewriter) checkConversion(call *ast.CallExpr) {
	tv, ok := r.info.Types[call.Fun]
	if !ok || !tv.IsType() || len(call.Args) != 1 {
		return
	}
	target, ok := tv.Type.Underlying().(*gotypes.Basic)
	if !ok || target.Kind() == gotypes.Int || target.Kind() == gotypes.Int64 {
		return
	}
	argType := r.info.TypeOf(call.Args[0])
	if argType == nil {
		return
	}
	source, ok := argType.Underlying().(*gotypes.Basic)
	if !ok {
		return
	}
	if source.Info()&gotypes.IsUntyped != 0 {
		source = gotypes.Default(source).(*gotypes.Basic)
	}
	if sameBasicRepresentation(source.Kind(), target.Kind()) {
		return
	}
	r.fail(call, "workflow 里不支持类型转换 %s(...)；WLang 的数值运算要求两侧类型一致，int 与 int64、具名基础类型与其底层类型可以互转，其余转换放进 Activity", r.text(call.Fun.Pos(), call.Fun.End()))
}

func sameBasicRepresentation(a, b gotypes.BasicKind) bool {
	integer := func(kind gotypes.BasicKind) bool { return kind == gotypes.Int || kind == gotypes.Int64 }
	return a == b || integer(a) && integer(b)
}

// rewriteTypedNil 把类型是 slice 或 map 的 nil 改成该类型的零值 `func() T { var zz T; return zz }()`。WLang 把
// nil 译成类型为 null 的值：赋给变量后变量的类型就成了 null，append 与 range 报 E_TYPE。零值带元素类型名与规范的
// nil 载体，与 `var xs []T` 相同，len 为 0，workflow.IsNil 为 true。和 nil 的比较由 rewriteComparison 处理，不改。
func (r *typedRewriter) rewriteTypedNil(x *ast.Ident, stack []ast.Node) {
	if !r.isNil(x) || len(stack) == 0 {
		return
	}
	target := r.nilContextType(x, stack)
	if target == nil || !isSliceOrMap(target) {
		return
	}
	text, ok := r.typeText(target)
	if !ok {
		r.fail(x, "这里的 nil 需要写出类型 %s，但本文件没有导入它所在的包；先导入该包", target)
		return
	}
	zero := r.freeName("zzNil")
	r.replace(x.Pos(), x.End(), fmt.Sprintf("func() %s { var %s %s; return %s }()", text, zero, text, zero))
}

// nilContextType 返回 nil 在所处位置被赋予的类型：赋值与变量声明的左侧、return 对应的结果、实参对应的形参、
// 复合字面量的元素、字段或 map 值。其他位置返回 nil。
func (r *typedRewriter) nilContextType(x ast.Expr, stack []ast.Node) gotypes.Type {
	switch p := stack[len(stack)-1].(type) {
	case *ast.AssignStmt:
		if len(p.Lhs) == len(p.Rhs) {
			for i, rhs := range p.Rhs {
				if rhs == x {
					return r.info.TypeOf(p.Lhs[i])
				}
			}
		}
	case *ast.ValueSpec:
		if len(p.Names) == len(p.Values) {
			for i, value := range p.Values {
				if value == x {
					return r.info.TypeOf(p.Names[i])
				}
			}
		}
	case *ast.ReturnStmt:
		results := r.enclosingResults(stack)
		if results != nil && results.Len() == len(p.Results) {
			for i, result := range p.Results {
				if result == x {
					return results.At(i).Type()
				}
			}
		}
	case *ast.CallExpr:
		signature, ok := r.info.TypeOf(p.Fun).(*gotypes.Signature)
		if !ok {
			return nil
		}
		params := signature.Params()
		for i, arg := range p.Args {
			if arg != x {
				continue
			}
			if signature.Variadic() && i >= params.Len()-1 {
				last := params.At(params.Len() - 1).Type()
				if p.Ellipsis.IsValid() {
					return last
				}
				if slice, ok := last.Underlying().(*gotypes.Slice); ok {
					return slice.Elem()
				}
				return nil
			}
			if i < params.Len() {
				return params.At(i).Type()
			}
		}
	case *ast.CompositeLit:
		return compositeElem(r.info.TypeOf(p), "")
	case *ast.KeyValueExpr:
		if p.Value != x || len(stack) < 2 {
			return nil
		}
		lit, ok := stack[len(stack)-2].(*ast.CompositeLit)
		if !ok {
			return nil
		}
		field := ""
		if key, ok := p.Key.(*ast.Ident); ok {
			field = key.Name
		}
		return compositeElem(r.info.TypeOf(lit), field)
	}
	return nil
}

// enclosingResults 返回 return 所在函数（最内层的函数字面量，否则是正在改写的函数）的结果列表。
func (r *typedRewriter) enclosingResults(stack []ast.Node) *gotypes.Tuple {
	for i := len(stack) - 1; i >= 0; i-- {
		if lit, ok := stack[i].(*ast.FuncLit); ok {
			if signature, ok := r.info.TypeOf(lit).(*gotypes.Signature); ok {
				return signature.Results()
			}
			return nil
		}
	}
	if object := r.info.Defs[r.decl.Name]; object != nil {
		if signature, ok := object.Type().(*gotypes.Signature); ok {
			return signature.Results()
		}
	}
	return nil
}

// compositeElem 返回复合字面量 t 里元素的类型：slice、数组与 map 是元素类型，struct 是名为 field 的字段类型。
func compositeElem(t gotypes.Type, field string) gotypes.Type {
	if t == nil {
		return nil
	}
	switch current := t.Underlying().(type) {
	case *gotypes.Slice:
		return current.Elem()
	case *gotypes.Array:
		return current.Elem()
	case *gotypes.Map:
		return current.Elem()
	case *gotypes.Struct:
		for i := 0; i < current.NumFields(); i++ {
			if current.Field(i).Name() == field {
				return current.Field(i).Type()
			}
		}
	case *gotypes.Pointer:
		return compositeElem(current.Elem(), field)
	}
	return nil
}

// typeOf 返回 expr 的类型。类型检查没有得到它的类型时（包有类型错误、导入解析失败，或包加载失败后只检查了
// 单个文件）生成失败：改写与否取决于类型，按缺省处理会静默生成与 Go 语义不同的程序。
func (r *typedRewriter) typeOf(expr ast.Expr) gotypes.Type {
	if tv, ok := r.info.Types[expr]; ok && tv.Type != nil && !containsInvalid(tv.Type) {
		return tv.Type
	}
	r.fail(expr, "类型检查没有得到 %s 的类型，生成器无法判断这里的比较、switch 或 map 读取要不要按 Go 语义改写；修正包里的编译错误（含无法解析的导入）后重新生成", r.text(expr.Pos(), expr.End()))
	return gotypes.Typ[gotypes.Invalid]
}

// containsInvalid 报告 t 本身或它的元素、键类型是否是无效类型。
func containsInvalid(t gotypes.Type) bool {
	switch x := t.(type) {
	case *gotypes.Basic:
		return x.Kind() == gotypes.Invalid
	case *gotypes.Map:
		return containsInvalid(x.Key()) || containsInvalid(x.Elem())
	case *gotypes.Slice:
		return containsInvalid(x.Elem())
	case *gotypes.Pointer:
		return containsInvalid(x.Elem())
	}
	return false
}

func (r *typedRewriter) isNil(expr ast.Expr) bool {
	tv, ok := r.info.Types[expr]
	return ok && tv.IsNil()
}

func isEmptyInterface(t gotypes.Type) bool {
	iface, ok := t.Underlying().(*gotypes.Interface)
	return ok && iface.Empty()
}

// isStructPointer 报告 t 是否是指向 struct 的指针：解释器里它的载体是共享的 *types.Record，可以按地址比较。
func isStructPointer(t gotypes.Type) bool {
	pointer, ok := t.Underlying().(*gotypes.Pointer)
	if !ok {
		return false
	}
	_, isStruct := pointer.Elem().Underlying().(*gotypes.Struct)
	return isStruct
}

func isSliceOrMap(t gotypes.Type) bool {
	switch t.Underlying().(type) {
	case *gotypes.Slice, *gotypes.Map:
		return true
	}
	return false
}

// typeText 是 t 在本文件里的写法：本包类型不带包名，其他包的类型用本文件的 import 名（显式别名，或被导入
// 包的真实包名：目录名与包名可以不同）。
func (r *typedRewriter) typeText(t gotypes.Type) (string, bool) {
	aliases := map[string]string{}
	for _, spec := range r.file.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			continue
		}
		if spec.Name != nil {
			aliases[path] = spec.Name.Name
		} else if pkg, ok := r.info.Implicits[spec].(*gotypes.PkgName); ok {
			aliases[path] = pkg.Name()
		} else {
			for alias, imported := range r.imports {
				if imported == path {
					aliases[path] = alias
				}
			}
		}
	}
	missing := false
	text := gotypes.TypeString(t, func(pkg *gotypes.Package) string {
		if pkg.Path() == r.pkgPath {
			return ""
		}
		alias, ok := aliases[pkg.Path()]
		if !ok {
			missing = true
		}
		return alias
	})
	return text, !missing
}

// errorValueHint 是两种 error 值拒绝共用的说明。
const errorValueHint = "Workflow 里建不出它的值；在 Activity 里返回它，Workflow 里用 workflow.NewApplicationError"

// checkCodecError 拒绝 Workflow 里自带编码的 error 类型：error 在 Workflow 里不是数据，它的值建不出来，
// 运行时才报类型没有登记。
func (r *typedRewriter) checkCodecError(expr ast.Expr) {
	literal, ok := expr.(*ast.CompositeLit)
	if !ok {
		return
	}
	named, ok := gotypes.Unalias(r.info.TypeOf(literal)).(*gotypes.Named)
	errorType := gotypes.Universe.Lookup("error").Type().Underlying().(*gotypes.Interface)
	if ok && hasCodec(named) && gotypes.Implements(gotypes.NewPointer(named), errorType) {
		r.fail(literal, "error 类型 %s 自带 JSON 或文本编码，"+errorValueHint, named.Obj().Name())
	}
}

// errorValue 是 Workflow 里一处要在运行期建出结构体 error 值的写法。error 在 Workflow 里不是数据，这个类型只有
// 因为别处（结构体字段）登记进了类型表才建得出来，翻译之后才能判断。
type errorValue struct {
	typeID, name string
	pos          token.Position
}

// findErrorValues 找出 decl 里的结构体 error 复合字面量、不带初值的变量与非空 make。
func findErrorValues(fset *token.FileSet, info *gotypes.Info, decl *ast.FuncDecl) []errorValue {
	var found []errorValue
	errorType := gotypes.Universe.Lookup("error").Type().Underlying().(*gotypes.Interface)
	add := func(node ast.Node, typ gotypes.Type) {
		prefix := ""
		if pointer, ok := gotypes.Unalias(typ).(*gotypes.Pointer); ok {
			prefix, typ = "*", pointer.Elem()
		}
		named, ok := gotypes.Unalias(typ).(*gotypes.Named)
		if !ok || !isStruct(named) || !gotypes.Implements(gotypes.NewPointer(named), errorType) || hasCodec(named) || named.Obj().Pkg() == nil {
			return
		}
		found = append(found, errorValue{typeID: prefix + named.Obj().Pkg().Path() + "." + named.Obj().Name(), name: named.Obj().Name(), pos: fset.Position(node.Pos())})
	}
	ast.Inspect(decl.Body, func(node ast.Node) bool {
		switch x := node.(type) {
		case *ast.CompositeLit:
			add(x, info.TypeOf(x))
		case *ast.ValueSpec:
			if len(x.Values) > 0 || x.Type == nil {
				break
			}
			typ := info.TypeOf(x.Type)
			if m, ok := typ.Underlying().(*gotypes.Map); ok {
				typ = m.Elem()
			}
			add(x, typ)
		case *ast.CallExpr:
			if ident, ok := x.Fun.(*ast.Ident); !ok || ident.Name != "make" || len(x.Args) < 2 {
				break
			}
			slice, ok := info.TypeOf(x).Underlying().(*gotypes.Slice)
			if length := info.Types[x.Args[1]].Value; ok && (length == nil || length.String() != "0") {
				add(x, slice.Elem())
			}
		}
		return true
	})
	return found
}

func (r *typedRewriter) fail(node ast.Node, format string, args ...any) {
	if r.err == nil {
		r.err = fmt.Errorf("%s: %s", r.fset.Position(node.Pos()), fmt.Sprintf(format, args...))
	}
}

func (r *typedRewriter) freeName(prefix string) string {
	for index := 1; ; index++ {
		candidate := fmt.Sprintf("%s%d", prefix, index)
		if !r.names[candidate] {
			r.names[candidate] = true
			return candidate
		}
	}
}

func (r *typedRewriter) offset(pos token.Pos) int {
	return r.fset.File(pos).Offset(pos)
}

// text 是 [from, to) 的源码，已登记的内层改写应用在内。
func (r *typedRewriter) text(from, to token.Pos) string {
	start, end := r.offset(from), r.offset(to)
	inner := r.editsWithin(start, end)
	var out strings.Builder
	cursor := start
	for _, edit := range inner {
		out.Write(r.src[cursor:edit.start])
		out.WriteString(edit.text)
		cursor = edit.end
	}
	out.Write(r.src[cursor:end])
	return out.String()
}

func (r *typedRewriter) editsWithin(start, end int) []sourceEdit {
	var inner []sourceEdit
	for _, edit := range r.edits {
		if start <= edit.start && edit.end <= end && !(edit.start == edit.end && (edit.start == start || edit.start == end)) {
			inner = append(inner, edit)
		}
	}
	sort.Slice(inner, func(i, j int) bool { return inner[i].start < inner[j].start })
	return inner
}

// replace 用 text 替换 [from, to)；范围内已登记的改写已由调用方经 text 并入，这里移除。
func (r *typedRewriter) replace(from, to token.Pos, text string) {
	start, end := r.offset(from), r.offset(to)
	kept := r.edits[:0]
	for _, edit := range r.edits {
		if start <= edit.start && edit.end <= end && !(edit.start == edit.end && (edit.start == start || edit.start == end)) {
			continue
		}
		kept = append(kept, edit)
	}
	r.edits = append(kept, sourceEdit{start: start, end: end, text: text})
}

func (r *typedRewriter) insert(at token.Pos, text string) {
	offset := r.offset(at)
	r.edits = append(r.edits, sourceEdit{start: offset, end: offset, text: text})
}

// rewriteOpaqueConst 处理单文件生成里本包常量的使用：常量的类型或值依赖非标准库的包（如
// const notFound = workflow.ErrorTypeExternalWorkflowNotFound）时，go2wlang 的单文件类型检查算不出它的值，
// 会把它译成运行时不存在的变量引用。这里按本包的类型检查结果改写使用处：
//
//   - 值就是一个 SDK 常量（经本包常量链）、声明不带类型或类型相同：改成那个 SDK 常量，与直接写 workflow.X 相同；
//   - 类型是基础类型或本包的具名类型：改成字面量（带类型时写成 T(字面量)）；
//   - 其余形态（类型是其他包的具名类型、复数）：报错，不留到运行时。
//
// 给出包目录时 go2wlang 自己加载整个包，能折叠任何常量，这里不改。
func (r *typedRewriter) rewriteOpaqueConst(ident *ast.Ident) {
	if !r.singleFile {
		return
	}
	obj, ok := r.info.Uses[ident].(*gotypes.Const)
	if !ok || obj.Pkg() == nil || obj.Pkg().Path() != r.pkgPath || !r.constNeedsImports(obj, map[*gotypes.Const]bool{}) {
		return
	}
	if name := r.constSDKSelector(obj); name != "" {
		if alias := r.importAlias(workflowSDKPath); alias != "" {
			r.replace(ident.Pos(), ident.End(), alias+"."+name)
			return
		}
	}
	samePackage := func(named *gotypes.TypeName) (string, bool) {
		return "", named.Pkg() != nil && named.Pkg().Path() == r.pkgPath
	}
	if text, ok := constLiteralText(obj, samePackage); ok {
		r.replace(ident.Pos(), ident.End(), text)
		return
	}
	r.fail(ident, "常量 %s 的类型 %s 来自其他包，单文件生成算不出它的值；直接写 SDK 常量（如 workflow.ErrorTypeUnknownUpdate）或写成字面量", ident.Name, obj.Type())
}

// constSpec 返回声明常量 obj 的类型与值表达式（iota 组里省略的值沿用上一项）。
func (r *typedRewriter) constSpec(obj *gotypes.Const) (typ, value ast.Expr, found bool) {
	ast.Inspect(r.file, func(node ast.Node) bool {
		if found {
			return false
		}
		decl, ok := node.(*ast.GenDecl)
		if !ok || decl.Tok != token.CONST {
			return true
		}
		var lastType ast.Expr
		var lastValues []ast.Expr
		for _, raw := range decl.Specs {
			spec := raw.(*ast.ValueSpec)
			if len(spec.Values) > 0 {
				lastType, lastValues = spec.Type, spec.Values
			}
			for index, name := range spec.Names {
				if r.info.Defs[name] == obj {
					typ, found = lastType, true
					if index < len(lastValues) {
						value = lastValues[index]
					}
					return false
				}
			}
		}
		return false
	})
	return typ, value, found
}

// constNeedsImports 判断常量的类型或值是否（经本包其他常量）引用了非标准库的包。
func (r *typedRewriter) constNeedsImports(obj *gotypes.Const, seen map[*gotypes.Const]bool) bool {
	if seen[obj] {
		return false
	}
	seen[obj] = true
	typ, value, found := r.constSpec(obj)
	if !found {
		return false
	}
	needs := false
	for _, expr := range []ast.Expr{typ, value} {
		if expr == nil {
			continue
		}
		ast.Inspect(expr, func(node ast.Node) bool {
			ident, ok := node.(*ast.Ident)
			if !ok || needs {
				return !needs
			}
			switch used := r.info.Uses[ident].(type) {
			case *gotypes.PkgName:
				needs = !isStdImportPath(used.Imported().Path())
			case *gotypes.Const:
				if used.Pkg() != nil && used.Pkg().Path() == r.pkgPath {
					needs = r.constNeedsImports(used, seen)
				}
			}
			return true
		})
	}
	return needs
}

// constSDKSelector 返回常量（经本包常量链）原样取的 SDK 常量名：值就是 SDK 常量，声明不带类型或类型与它相同。
// 其他情况返回空串。
func (r *typedRewriter) constSDKSelector(obj *gotypes.Const) string {
	for range 64 {
		typ, value, found := r.constSpec(obj)
		if !found || value == nil || typ != nil && !gotypes.Identical(r.info.TypeOf(value), obj.Type()) {
			return ""
		}
		switch x := unparen(value).(type) {
		case *ast.SelectorExpr:
			root, ok := x.X.(*ast.Ident)
			if !ok {
				return ""
			}
			pkg, ok := r.info.Uses[root].(*gotypes.PkgName)
			if !ok || pkg.Imported().Path() != workflowSDKPath {
				return ""
			}
			return x.Sel.Name
		case *ast.Ident:
			next, ok := r.info.Uses[x].(*gotypes.Const)
			if !ok || next.Pkg() == nil || next.Pkg().Path() != r.pkgPath {
				return ""
			}
			obj = next
		default:
			return ""
		}
	}
	return ""
}

// constLiteralText 把常量写成字面量：类型是基础类型时写值本身（带类型时写成 T(值)），具名类型写成
// qualifier+Name(值)。qualifier 对写不出的具名类型返回 false；复数常量返回 false。
func constLiteralText(obj *gotypes.Const, qualifier func(*gotypes.TypeName) (string, bool)) (string, bool) {
	value := obj.Val()
	var literal string
	switch value.Kind() {
	case constant.String:
		literal = strconv.Quote(constant.StringVal(value))
	case constant.Int:
		literal = value.ExactString()
	case constant.Float:
		f, _ := constant.Float64Val(value)
		literal = strconv.FormatFloat(f, 'g', -1, 64)
	case constant.Bool:
		literal = strconv.FormatBool(constant.BoolVal(value))
	default:
		return "", false
	}
	// 整数值的浮点常量保留小数点：无类型常量按写法取默认类型。
	if basic, ok := obj.Type().Underlying().(*gotypes.Basic); ok && basic.Info()&gotypes.IsFloat != 0 && !strings.ContainsAny(literal, ".eEn") {
		literal += ".0"
	}
	switch typ := obj.Type().(type) {
	case *gotypes.Basic:
		if typ.Info()&gotypes.IsUntyped != 0 {
			return literal, true
		}
		return typ.Name() + "(" + literal + ")", true
	case *gotypes.Named:
		if prefix, ok := qualifier(typ.Obj()); ok {
			return prefix + typ.Obj().Name() + "(" + literal + ")", true
		}
	}
	return "", false
}

// importAlias 返回本文件导入 path 用的名字；没有导入时返回空串。
func (r *typedRewriter) importAlias(path string) string {
	for alias, imported := range r.imports {
		if imported == path {
			return alias
		}
	}
	return ""
}

// isStdImportPath 判断是不是标准库的 import path：首段不含点。
func isStdImportPath(path string) bool {
	first, _, _ := strings.Cut(path, "/")
	return !strings.Contains(first, ".")
}
