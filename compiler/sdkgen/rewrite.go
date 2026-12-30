package sdkgen

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	gotypes "go/types"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// workflowSDKPath 是 workflow 编排 SDK 的 import path。
const workflowSDKPath = "github.com/donutnomad/tenuto/sdk/workflow"

const protocolPath = "github.com/donutnomad/tenuto/protocol"

// rewriteResult 是一次工作流函数体重写的结果。
type rewriteResult struct {
	Source []byte
	// Used 是按出现顺序去重后的被调用契约；只有这些符号进入 Program.Activities。
	Used []Contract
}

// rewriteWorkflowCalls 把 workflow 函数体里对生成桥 CallXXX 的调用改写成
// `workflow.ExecuteActivity(ctx, marker, in, opts...).Get(ctx, &out)`，对子 Workflow 桥 ExecuteXxxChild 的调用改写成
// `workflow.ExecuteChildWorkflow(ctx, "<type>", in, opts...).Get(ctx, &out)`。
//
// 只改内存中的源码副本；支持的语句形态固定为
//
//	out, err := pkg.CallX(ctx, in [, opts])
//	out, err = pkg.CallX(ctx, in [, opts])
//	return pkg.CallX(ctx, in [, opts])
//
// 其他形态（嵌在任意表达式、多返回值重组、丢弃返回值）报 file:line 明确错误。
// 绑定参数的桥 FuncX 可以出现在任意表达式位置，先由 rewriteBoundCalls 展开成内部 `return pkg.CallX(...)` 的闭包。
func rewriteWorkflowCalls(src []byte, filename, funcName string, ownImportPath string, byImportPath map[string][]Contract, options contextOptions) (rewriteResult, error) {
	src, err := rewriteBoundCalls(src, filename, funcName, ownImportPath, byImportPath, options)
	if err != nil {
		return rewriteResult{}, err
	}
	rewriter, fn, err := newRewriter(src, filename, funcName, ownImportPath, byImportPath, options)
	if err != nil {
		return rewriteResult{}, err
	}
	rewriter.walkStmts(fn.Body.List)
	if rewriter.err != nil {
		return rewriteResult{}, rewriter.err
	}
	// 兜底：任何没被上面三种形态覆盖的桥调用都必须报错，不能猜。
	ast.Inspect(fn.Body, func(node ast.Node) bool {
		if rewriter.err != nil {
			return false
		}
		call, ok := node.(*ast.CallExpr)
		if !ok || rewriter.rewritten[call] {
			return true
		}
		// 直接写的 workflow.ExecuteActivity(ctx, marker, ...)：marker 带 @Activity 注解时
		// 记为已使用的契约，Generate 据此写出与 CallX 桥相同的 activity ref。
		if rewriter.isWorkflowMarkerCall(call, "ExecuteActivity") && len(call.Args) >= 2 {
			rewriter.rewriteDirectExecute(call)
			return true
		}
		if rewriter.isWorkflowMarkerCall(call, "SetUpdateHandler") {
			rewriter.rejectWaitForSelf(call)
			return true
		}
		if contract, _, ok := rewriter.matchBridge(call); ok {
			forms := "`out, err := ...`、`out, err = ...`"
			if contract.errorOnly() {
				forms = "`err := ...`、`err = ...`"
			}
			rewriter.err = fmt.Errorf("%s: %s 只能用作 %s 或 `return ...` 的完整右值", rewriter.position(call.Pos()), rewriter.callText(call), forms)
			return false
		}
		// 直调 @Activity 实现函数无法调度：Go 能编译时（例如传 context.Background()）
		// 也必须明确报错，不能把它当普通函数内联进 WLang 而静默丢掉 activity 派发。
		if contract, _, ok := rewriter.matchImplementation(call); ok {
			rewriter.err = fmt.Errorf("%s: %s 直接调用了 @Activity 实现 %s；activity 只能通过生成的桥 %s 调度", rewriter.position(call.Pos()), rewriter.callText(call), contract.Type, contract.CallName)
			return false
		}
		return true
	})
	if rewriter.err != nil {
		return rewriteResult{}, rewriter.err
	}
	out, err := rewriter.applyEdits()
	if err != nil {
		return rewriteResult{}, err
	}
	return rewriteResult{Source: out, Used: rewriter.usedOrder}, nil
}

// newRewriter 解析 src，找到函数 funcName，按文件的导入索引可见的契约。
func newRewriter(src []byte, filename, funcName, ownImportPath string, byImportPath map[string][]Contract, options contextOptions) (*rewriter, *ast.FuncDecl, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, filename, src, parser.ParseComments)
	if err != nil {
		return nil, nil, err
	}
	fn := findFuncDecl(file, funcName)
	if fn == nil {
		return nil, nil, fmt.Errorf("%s: 找不到函数 %s", filename, funcName)
	}
	rewriter := &rewriter{
		src:       src,
		fset:      fset,
		file:      file,
		filename:  filename,
		info:      fileObjects(fset, file),
		fn:        fn,
		options:   options,
		used:      map[string]Contract{},
		rewritten: map[*ast.CallExpr]bool{},
	}
	rewriter.pathAlias = map[string]string{}
	rewriter.local = indexContracts(byImportPath[ownImportPath])
	rewriter.localImpls = indexActivityImplementations(byImportPath[ownImportPath])
	rewriter.localMarkers = indexMarkers(byImportPath[ownImportPath])
	rewriter.localBinds = indexBinds(byImportPath[ownImportPath])
	rewriter.importedBinds = map[string]map[string]Contract{}
	rewriter.imported = map[string]map[string]Contract{}
	rewriter.importedImpls = map[string]map[string]Contract{}
	rewriter.importedMarkers = map[string]map[string]Contract{}
	for _, spec := range file.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			continue
		}
		contracts := byImportPath[path]
		if len(contracts) == 0 {
			continue
		}
		alias := importAlias(spec, contracts)
		rewriter.pathAlias[path] = alias
		rewriter.imported[alias] = indexContracts(contracts)
		rewriter.importedMarkers[alias] = indexMarkers(contracts)
		rewriter.importedBinds[alias] = indexBinds(contracts)
		if impls := indexActivityImplementations(contracts); len(impls) > 0 {
			rewriter.importedImpls[alias] = impls
		}
	}
	rewriter.wfAlias, err = rewriter.workflowAlias()
	if err != nil {
		return nil, nil, err
	}
	rewriter.names = collectNames(fn)
	return rewriter, fn, nil
}

// applyEdits 返回应用全部改写后的源码副本；改写引用了 workflow 包而文件没有导入它时补上导入。
func (w *rewriter) applyEdits() ([]byte, error) {
	edits := w.edits
	if w.wfAlias == "" && len(edits) > 0 {
		importEdit, err := w.injectWorkflowImport()
		if err != nil {
			return nil, err
		}
		edits = append(edits, importEdit)
	}
	return applySourceEdits(w.src, edits)
}

// applySourceEdits 从后往前应用改写；同一位置先替换、后插入，插入的文字留在替换结果之前。重叠的改写会拼出错误的源码，
// 报错而不应用：同一段源码被改写了两次，是生成器的缺陷。
func applySourceEdits(src []byte, edits []sourceEdit) ([]byte, error) {
	sort.SliceStable(edits, func(i, j int) bool {
		if edits[i].start != edits[j].start {
			return edits[i].start > edits[j].start
		}
		return edits[i].end > edits[j].end
	})
	out := append([]byte(nil), src...)
	for i, edit := range edits {
		if i > 0 && edit.end > edits[i-1].start {
			return nil, fmt.Errorf("生成器内部错误：两处改写重叠：%q 与 %q", src[edit.start:edit.end], src[edits[i-1].start:edits[i-1].end])
		}
		out = append(out[:edit.start], append([]byte(edit.text), out[edit.end:]...)...)
	}
	return out, nil
}

// rewriteBoundCalls 把函数体里的 `pkg.FuncX(ctx, in, opts)` 改写成立即调用的函数字面量
//
//	func() func() (Out, error) {
//		c, i, o := ctx, in, opts
//		return func() (Out, error) { return pkg.CallX(c, i, o) }
//	}()
//
// 实参与 Go 里一样在调用 FuncX 时求值并复制一次。改写不写出输入类型，实参留在原来的行上。
func rewriteBoundCalls(src []byte, filename, funcName, ownImportPath string, byImportPath map[string][]Contract, options contextOptions) ([]byte, error) {
	w, fn, err := newRewriter(src, filename, funcName, ownImportPath, byImportPath, options)
	if err != nil {
		return nil, err
	}
	called := map[ast.Expr]bool{}
	ast.Inspect(fn.Body, func(node ast.Node) bool {
		if w.err != nil {
			return false
		}
		switch x := node.(type) {
		case *ast.CallExpr:
			if contract, qualifier, ok := w.matchIn(x.Fun, w.localBinds, w.importedBinds); ok {
				called[x.Fun] = true
				w.rewriteBoundCall(x, contract, qualifier)
			} else if _, _, ok := w.matchBridge(x); ok {
				w.rejectBindInArgs(x)
			}
		case *ast.SelectorExpr:
			// 同包 FuncX 当值使用由 workflowHelpers 报错。
			if _, _, ok := w.matchIn(x, w.localBinds, w.importedBinds); ok && !called[x] {
				w.err = fmt.Errorf("%s: 函数 %s 不能作为值使用；需要函数值时写 %s(ctx, in, options)", w.position(x.Pos()), w.source(x), w.source(x))
			}
		}
		return w.err == nil
	})
	if w.err != nil {
		return nil, w.err
	}
	return w.applyEdits()
}

// Args 写法的实参放进 `pkg.XArgs{...}` 求值，内层调用传它的字段：无类型常量与 nil 由此取得参数类型。
func (w *rewriter) rewriteBoundCall(call *ast.CallExpr, contract Contract, qualifier string) {
	count := contract.paramCount()
	if !w.checkArgCount(call, contract) {
		return
	}
	if call.Ellipsis.IsValid() {
		// 内层调用与 CallX 一样改写成 ExecuteActivity，翻译器不支持其中的展开。
		w.err = fmt.Errorf("%s: %s 不支持用 ... 展开选项；直接传入 %s.ActivityOptions", w.position(call.Pos()), w.callText(call), w.workflowPackageName())
		return
	}
	if !w.checkActivityTimeouts(call, call.Args[1+count:]) {
		return
	}
	result := "func() error"
	if !contract.errorOnly() {
		outputType, err := w.qualifyType(contract.OutputExpr, contract, qualifier)
		if err != nil {
			w.err = err
			return
		}
		result = "func() (" + outputType + ", error)"
	}
	names := []string{w.freeName("bridgeCtx")}
	passed := []string{names[0]}
	if count > 0 {
		in := w.freeName("bridgeIn")
		names = append(names, in)
		if contract.ArgsName == "" {
			passed = append(passed, in)
		}
		for _, param := range contract.Args {
			passed = append(passed, in+"."+param.field())
		}
	}
	for range call.Args[1+count:] {
		name := w.freeName("bridgeOpts")
		names, passed = append(names, name), append(passed, name)
	}
	callName, argsName := contract.CallName, contract.ArgsName
	if qualifier != "" {
		callName, argsName = qualifier+"."+callName, qualifier+"."+argsName
	}
	// 实参原样留在原处：只替换左括号之前与末个实参之后的部分，后者可能带尾随逗号与换行。
	open := sourceEdit{start: w.fset.Position(call.Pos()).Offset, end: w.fset.Position(call.Lparen).Offset + 1}
	open.text = "func() " + result + " { " + strings.Join(names, ", ") + " := "
	end := sourceEdit{start: w.fset.Position(call.Args[len(call.Args)-1].End()).Offset, end: w.fset.Position(call.End()).Offset}
	end.text = fmt.Sprintf(";%s return %s { return %s(%s) } }()",
		strings.Repeat("\n", bytes.Count(w.src[end.start:end.end], []byte("\n"))), result, callName, strings.Join(passed, ", "))
	if contract.ArgsName != "" && count > 0 {
		params := call.Args[1 : 1+count]
		for i, param := range contract.Args {
			start := w.fset.Position(params[i].Pos()).Offset
			edit := sourceEdit{start: start, end: start, text: param.field() + ": "}
			if isNil(params[i]) {
				// 省略这个字段（见 argsLiteral）：连同后面的逗号删掉，换行留下，行号不变。
				edit.end = w.fset.Position(params[i].End()).Offset
				if i+1 < count {
					edit.end = w.fset.Position(params[i+1].Pos()).Offset
				}
				edit.text = strings.Repeat("\n", bytes.Count(w.src[edit.start:edit.end], []byte("\n")))
			}
			if i == 0 {
				edit.text = argsName + "{" + edit.text
			}
			w.edits = append(w.edits, edit)
		}
		// 末个参数后面没有选项时，右花括号并进替换尾部的改写，两处改写不共用一个位置。
		if len(call.Args) == 1+count {
			end.text = "}" + end.text
		} else {
			w.insertAt(call.Args[count].End(), "}")
		}
	}
	w.edits = append(w.edits, open, end)
}

// rejectBindInArgs 拒绝写在桥调用实参里的 FuncX：桥调用按实参原文整句改写。
func (w *rewriter) rejectBindInArgs(bridge *ast.CallExpr) {
	for _, arg := range bridge.Args {
		ast.Inspect(arg, func(node ast.Node) bool {
			if call, ok := node.(*ast.CallExpr); ok && w.err == nil {
				if _, _, matched := w.matchIn(call.Fun, w.localBinds, w.importedBinds); matched {
					w.err = fmt.Errorf("%s: %s 不能写在 %s 的实参里；先赋值给变量", w.position(call.Pos()), w.callText(call), w.source(bridge.Fun))
				}
			}
			return w.err == nil
		})
	}
}

// findFuncDecl 按 funcKey 查找函数：函数名，方法写成 "Type.Method"。
func findFuncDecl(file *ast.File, key string) *ast.FuncDecl {
	for _, declaration := range file.Decls {
		if fn, ok := declaration.(*ast.FuncDecl); ok && funcKey(fn) == key {
			return fn
		}
	}
	return nil
}

// importAlias 取 import 别名：显式别名优先，否则用契约包的真实包名。
func importAlias(spec *ast.ImportSpec, contracts []Contract) string {
	if spec.Name != nil {
		return spec.Name.Name
	}
	if len(contracts) > 0 && contracts[0].PkgName != "" {
		return contracts[0].PkgName
	}
	return ""
}

func indexContracts(contracts []Contract) map[string]Contract {
	out := make(map[string]Contract, len(contracts))
	for _, contract := range contracts {
		out[contract.CallName] = contract
	}
	return out
}

func indexBinds(contracts []Contract) map[string]Contract {
	out := make(map[string]Contract, len(contracts))
	for _, contract := range contracts {
		if contract.BindName != "" {
			out[contract.BindName] = contract
		}
	}
	return out
}

// indexActivityImplementations 按实现名（函数名，方法为 "Type.Method"）索引本地 @Activity，
// 用于识别“直调实现函数”这种无法调度的写法。remote 契约的 marker 是生成函数，
// 用户直调不属于 activity 调用，不索引。
func indexActivityImplementations(contracts []Contract) map[string]Contract {
	out := make(map[string]Contract, len(contracts))
	for _, contract := range contracts {
		if key := contract.implementationKey(); key != "" {
			out[key] = contract
		}
	}
	return out
}

// indexMarkers 按 marker 名索引契约：本地实现的函数名，或 remote 契约的标记函数名。
func indexMarkers(contracts []Contract) map[string]Contract {
	out := make(map[string]Contract, len(contracts))
	for _, contract := range contracts {
		if contract.MarkerName != "" {
			out[contract.MarkerName] = contract
		}
	}
	return out
}

type sourceEdit struct {
	start int
	end   int
	text  string
}

type rewriter struct {
	src      []byte
	fset     *token.FileSet
	file     *ast.File
	filename string
	wfAlias  string
	// local 是同包契约（不带限定符）。
	local map[string]Contract
	// imported 是 import 别名 → 该包契约。
	imported map[string]map[string]Contract
	// localImpls/importedImpls 是本地 @Activity 实现函数名 → 契约，用于拒绝直调。
	localImpls    map[string]Contract
	importedImpls map[string]map[string]Contract
	// localMarkers/importedMarkers 是 marker 名 → 契约，用于识别直接写的 ExecuteActivity。
	localMarkers    map[string]Contract
	importedMarkers map[string]map[string]Contract
	// localBinds/importedBinds 是绑定参数的桥 FuncX → 契约。
	localBinds    map[string]Contract
	importedBinds map[string]map[string]Contract
	// pathAlias 是 import path → 本文件使用的别名，跨包限定类型时用。
	pathAlias map[string]string
	// used 按注解位置去重记录被调用契约。
	used      map[string]Contract
	usedOrder []Contract
	// names 是函数体里已出现的标识符，用于给临时变量取名。
	names map[string]bool
	// info 是文件里标识符的声明与引用；决定重写后该用 := 还是 =，以及实参是否引用外层同名变量。
	info      *gotypes.Info
	fn        *ast.FuncDecl
	options   contextOptions
	rewritten map[*ast.CallExpr]bool
	edits     []sourceEdit
	err       error
	// inElseIf 标记当前语句是上一级 if 的 else-if；该位置不能插入临时变量声明
	//（`else tmp := ...; if ...` 不是合法 Go），因此直接报明确错误。
	inElseIf bool
}

// fileObjects 返回文件里标识符的声明与引用（go/types 的 Defs 与 Uses）。
//
// 为什么需要 Defs：`out, err := Call(...)` 重写成 `var out T; <call>` 后，赋值运算符不能
// 再无条件用 `:=`——Go 要求 `:=` 左侧至少有一个新变量。第二个 `out, err :=`（err 已在
// 作用域里）重写后就是 `no new variables on left side of :=`，整包类型检查失败（下游
// 翻译会因此看不到同包其它文件的包级函数，marker 退化成变量）。
//
// 单文件类型检查就够：局部变量是否由本语句新建只取决于本文件的词法作用域。跨文件包级
// 符号解析失败不影响 Defs 记录，因此这里忽略所有类型错误。
func fileObjects(fset *token.FileSet, file *ast.File) *gotypes.Info {
	info := &gotypes.Info{Defs: map[*ast.Ident]gotypes.Object{}, Uses: map[*ast.Ident]gotypes.Object{}}
	conf := gotypes.Config{Error: func(error) {}}
	_, _ = conf.Check(file.Name.Name, fset, []*ast.File{file}, info)
	return info
}

// walkStmts 递归处理语句列表；容器语句（if/for/switch）的 Init 在 Go 语法里不允许
// 出现 var 声明，所以这类位置通过 prefix 把临时变量声明提到容器语句之前。
func (w *rewriter) walkStmts(stmts []ast.Stmt) {
	for _, stmt := range stmts {
		w.walkScoped(stmt)
	}
}

// walkScoped 处理一条语句；它的 if/for/switch 初始化里提升出的 var 声明连同语句本身包进一个块，
// 提升的变量与 Go 源码里 init 变量的作用域相同：不与同一块里的同名变量冲突，也不遮蔽语句之后的代码。
func (w *rewriter) walkScoped(stmt ast.Stmt) {
	var hoisted []string
	w.walkStmt(stmt, func(decl string) { hoisted = append(hoisted, decl) }, false)
	if len(hoisted) == 0 || w.err != nil {
		return
	}
	w.insertBefore(stmt, "{ "+strings.Join(hoisted, "; ")+"; ")
	w.insertAt(stmt.End(), " }")
}

// walkStmt 处理一条语句，并递归进入它包含的语句列表与闭包体。
func (w *rewriter) walkStmt(stmt ast.Stmt, prefix func(string), inInit bool) {
	if w.err != nil || stmt == nil {
		return
	}
	w.walkFuncLits(stmt)
	switch s := stmt.(type) {
	case *ast.AssignStmt:
		if len(s.Rhs) == 1 {
			if call, ok := s.Rhs[0].(*ast.CallExpr); ok {
				if contract, qualifier, matched := w.matchBridge(call); matched {
					w.rewritten[call] = true
					if contract.errorOnly() {
						w.rewriteErrorAssign(s, call, contract, qualifier)
					} else {
						w.rewriteAssign(s, call, contract, qualifier, prefix, inInit)
					}
					return
				}
			}
		}
	case *ast.ReturnStmt:
		if len(s.Results) == 1 {
			if call, ok := s.Results[0].(*ast.CallExpr); ok {
				if contract, qualifier, matched := w.matchBridge(call); matched {
					w.rewritten[call] = true
					if contract.errorOnly() {
						w.rewriteErrorCall(call, contract, qualifier)
					} else {
						w.rewriteReturn(s, call, contract, qualifier)
					}
					return
				}
			}
		} else if len(s.Results) > 1 {
			// return out, CallX(...)：只返回 error 的桥写在 error 的位置上。
			if call, ok := s.Results[len(s.Results)-1].(*ast.CallExpr); ok {
				if contract, qualifier, matched := w.matchBridge(call); matched && contract.errorOnly() {
					w.rewritten[call] = true
					w.rewriteErrorCall(call, contract, qualifier)
					return
				}
			}
		}
	case *ast.ExprStmt:
		if call, ok := s.X.(*ast.CallExpr); ok {
			if contract, _, matched := w.matchBridge(call); matched {
				form := "out, err := ..."
				if contract.errorOnly() {
					form = "err := ..."
				}
				w.err = fmt.Errorf("%s: %s 的返回值被丢弃；必须写成 `%s` 或 `return ...`", w.position(call.Pos()), w.callText(call), form)
				return
			}
		}
	case *ast.IfStmt:
		// else-if 标记只作用于本 if 的条件；它的 body 里不再是 else-if 位置。
		elseIf := w.inElseIf
		w.inElseIf = false
		w.hoistApplicationErrorGuard(s, elseIf)
		w.walkStmt(s.Init, prefix, true)
		w.walkStmts(s.Body.List)
		if s.Else != nil {
			_, elseIf := s.Else.(*ast.IfStmt)
			previous := w.inElseIf
			w.inElseIf = elseIf
			w.walkScoped(s.Else)
			w.inElseIf = previous
		}
	case *ast.ForStmt:
		w.walkStmt(s.Init, prefix, true)
		w.walkStmt(s.Post, prefix, true)
		w.rejectApplicationErrorInCondition(s.Cond, "for")
		w.walkStmts(s.Body.List)
	case *ast.RangeStmt:
		w.walkStmts(s.Body.List)
	case *ast.SwitchStmt:
		w.walkStmt(s.Init, prefix, true)
		w.rejectApplicationErrorInCondition(s.Tag, "switch")
		w.walkCaseBodies(s.Body)
	case *ast.TypeSwitchStmt:
		w.walkStmt(s.Init, prefix, true)
		w.walkFuncLits(s.Assign)
		w.walkCaseBodies(s.Body)
	case *ast.BlockStmt:
		w.walkStmts(s.List)
	case *ast.LabeledStmt:
		w.walkStmt(s.Stmt, prefix, false)
	}
}

// walkCaseBodies 遍历 switch/type-switch 的 case 语句体。
func (w *rewriter) walkCaseBodies(body *ast.BlockStmt) {
	if body == nil {
		return
	}
	for _, raw := range body.List {
		switch clause := raw.(type) {
		case *ast.CaseClause:
			for _, expr := range clause.List {
				w.walkFuncLits(expr)
			}
			w.walkStmts(clause.Body)
		case *ast.CommClause:
			w.walkStmts(clause.Body)
		}
	}
}

// walkFuncLits 递归处理语句或表达式里内联闭包（如 workflow.Go(ctx, func(...){...})）的语句体，
// 但不深入子语句（if/for/switch 的 Init、Post、语句体，标签语句的目标）——那些由 walkStmt 逐层处理，
// 这里再进入会把同一个闭包重写两次。
func (w *rewriter) walkFuncLits(root ast.Node) {
	ast.Inspect(root, func(node ast.Node) bool {
		if node == root {
			return true
		}
		if _, ok := node.(ast.Stmt); ok {
			return false
		}
		literal, ok := node.(*ast.FuncLit)
		if !ok {
			return true
		}
		w.walkStmts(literal.Body.List)
		return false
	})
}

// rewriteAssign 处理 `out, err := Call` / `out, err = Call`。
func (w *rewriter) rewriteAssign(stmt *ast.AssignStmt, call *ast.CallExpr, contract Contract, qualifier string, prefix func(string), inInit bool) {
	if len(stmt.Lhs) != 2 {
		w.err = fmt.Errorf("%s: %s 必须赋值给两个变量 (out, err)，实际 %d 个", w.position(stmt.Pos()), w.callText(call), len(stmt.Lhs))
		return
	}
	outName := w.nameOf(stmt.Lhs[0])
	if w.err != nil {
		return
	}
	errName := w.nameOf(stmt.Lhs[1])
	if w.err != nil {
		return
	}
	if outName == "_" && errName == "_" {
		w.err = fmt.Errorf("%s: %s 的输出与错误都被丢弃；必须接收 err", w.position(stmt.Pos()), w.callText(call))
		return
	}
	outputType, err := w.qualifyType(contract.OutputExpr, contract, qualifier)
	if err != nil {
		w.err = err
		return
	}
	define := stmt.Tok == token.DEFINE
	// `var` 只在本条 := 真正新建变量时补：变量已在作用域里时再声明会重复声明。
	declaredOut := define && w.shortVarNew(stmt.Lhs[0])
	declaredErr := define && w.shortVarNew(stmt.Lhs[1])
	assignOp := "="
	if errName != "_" && declaredErr {
		assignOp = ":="
	}
	if declaredOut && w.readsOuter(call, outName) {
		// 实参引用外层的同名变量：新变量在调用之后才声明，否则实参读到它的零值。
		receiver, result := w.freeName("bridgeOut"), w.freeName("bridgeErr")
		before := []string{
			"var " + receiver + " " + outputType,
			result + " := " + w.executeBridge(call, contract, qualifier, "&"+receiver),
			outName + " := " + receiver,
		}
		if inInit {
			for _, statement := range before {
				prefix(statement)
			}
			before = nil
		}
		w.recordUse(contract, qualifier)
		w.replace(stmt, strings.Join(append(before, errName+" "+assignOp+" "+result), "; "))
		return
	}
	var parts []string
	receiver := outName
	switch {
	case outName == "_":
		receiver = w.freeName("bridgeOut")
		if inInit {
			prefix("var " + receiver + " " + outputType)
		} else {
			parts = append(parts, "var "+receiver+" "+outputType)
		}
	case declaredOut:
		if inInit {
			prefix("var " + outName + " " + outputType)
		} else {
			parts = append(parts, "var "+outName+" "+outputType)
		}
	}
	parts = append(parts, errName+" "+assignOp+" "+w.executeBridge(call, contract, qualifier, "&"+receiver))
	w.recordUse(contract, qualifier)
	w.replace(stmt, strings.Join(parts, "; "))
}

// rewriteErrorAssign 处理只返回 error 的 `err := Call` / `err = Call`。
func (w *rewriter) rewriteErrorAssign(stmt *ast.AssignStmt, call *ast.CallExpr, contract Contract, qualifier string) {
	if len(stmt.Lhs) != 1 {
		w.err = fmt.Errorf("%s: %s 只返回 error，必须赋值给一个变量 (err)，实际 %d 个", w.position(stmt.Pos()), w.callText(call), len(stmt.Lhs))
		return
	}
	name := w.nameOf(stmt.Lhs[0])
	if w.err != nil {
		return
	}
	if name == "_" {
		w.err = fmt.Errorf("%s: %s 的错误被丢弃；必须接收 err", w.position(stmt.Pos()), w.callText(call))
		return
	}
	w.rewriteErrorCall(call, contract, qualifier)
}

// rewriteErrorCall 把只返回 error 的桥调用原地换成 ExecuteActivity(...).Get(ctx, nil)。
func (w *rewriter) rewriteErrorCall(call *ast.CallExpr, contract Contract, qualifier string) {
	text := w.executeBridge(call, contract, qualifier, "nil")
	w.recordUse(contract, qualifier)
	w.replace(call, text)
}

// readsOuter 报告调用里是否引用了在调用之外声明的 name；字段名、方法名与闭包自己的同名变量不算。
func (w *rewriter) readsOuter(call *ast.CallExpr, name string) bool {
	found := false
	selected := map[*ast.Ident]bool{}
	ast.Inspect(call, func(node ast.Node) bool {
		switch x := node.(type) {
		case *ast.SelectorExpr:
			selected[x.Sel] = true
		case *ast.Ident:
			if x.Name != name || selected[x] || w.info.Defs[x] != nil {
				break
			}
			object := w.info.Uses[x]
			variable, _ := object.(*gotypes.Var)
			field := variable != nil && variable.IsField()
			inner := object != nil && call.Pos() <= object.Pos() && object.Pos() < call.End()
			found = found || !field && !inner
		}
		return !found
	})
	return found
}

// shortVarNew 报告 id 是否由当前这条 `:=` 语句新建（go/types 的 Defs 结果）。
func (w *rewriter) shortVarNew(id ast.Expr) bool {
	ident, ok := id.(*ast.Ident)
	if !ok || ident == nil {
		return false
	}
	return w.info.Defs[ident] != nil
}

// rewriteReturn 处理 `return Call`：临时变量接收输出后原样返回。
func (w *rewriter) rewriteReturn(stmt *ast.ReturnStmt, call *ast.CallExpr, contract Contract, qualifier string) {
	outputType, err := w.qualifyType(contract.OutputExpr, contract, qualifier)
	if err != nil {
		w.err = err
		return
	}
	outName := w.freeName("bridgeOut")
	errName := w.freeName("bridgeErr")
	parts := []string{
		"var " + outName + " " + outputType,
		errName + " := " + w.executeBridge(call, contract, qualifier, "&"+outName),
		"return " + outName + ", " + errName,
	}
	w.recordUse(contract, qualifier)
	w.replace(stmt, strings.Join(parts, "; "))
}

// executeBridge 生成桥调用的改写：Activity 桥见 executeActivity，子 Workflow 桥是
// `workflow.ExecuteChildWorkflow(ctx, "<type>", in, opts...).Get(ctx, out)`，与手写的 ExecuteChildWorkflow 相同。
func (w *rewriter) executeBridge(call *ast.CallExpr, contract Contract, qualifier, outArg string) string {
	if !contract.Child {
		return w.executeActivity(call, contract, qualifier, outArg)
	}
	if len(call.Args) < 2 {
		w.err = fmt.Errorf("%s: %s 至少需要 (ctx, in) 两个参数", w.position(call.Pos()), w.callText(call))
		return ""
	}
	var rest strings.Builder
	for i, arg := range call.Args[1:] {
		rest.WriteString(", ")
		rest.WriteString(w.take(arg))
		if call.Ellipsis.IsValid() && i == len(call.Args[1:])-1 {
			rest.WriteString("...")
		}
	}
	return w.withContext(call.Args[0], func(ctx string) string {
		return fmt.Sprintf("%s.ExecuteChildWorkflow(%s, %s%s).Get(%s, %s)",
			w.wfAlias, ctx, strconv.Quote(contract.Type), rest.String(), ctx, outArg)
	})
}

// withContext 渲染一次用到两遍 ctx 的调用。ctx 不是变量时先求值成闭包的参数：Go 只求值一次，并且先于其他实参。
func (w *rewriter) withContext(ctx ast.Expr, render func(ctx string) string) string {
	if _, ok := ast.Unparen(ctx).(*ast.Ident); ok {
		return render(w.source(ctx))
	}
	name := w.freeName("bridgeCtx")
	return fmt.Sprintf("func(%s %s.Context) error { return %s }(%s)", name, w.wfAlias, render(name), w.take(ctx))
}

// executeActivity 生成 `workflow.ExecuteActivity(ctx, marker, in, opts...).Get(ctx, out)`。
func (w *rewriter) executeActivity(call *ast.CallExpr, contract Contract, qualifier, outArg string) string {
	if !w.checkArgCount(call, contract) {
		return ""
	}
	args := call.Args
	count := contract.paramCount()
	var inExpr string
	argsName := contract.ArgsName
	if qualifier != "" {
		argsName = qualifier + "." + argsName
	}
	if contract.ArgsName == "" {
		inExpr = w.take(args[1])
	} else {
		inExpr = w.argsLiteral(contract, argsName, args[1:1+count])
	}
	rest := args[1+count:]
	if !w.checkActivityTimeouts(call, rest) {
		return ""
	}
	var opts strings.Builder
	for i, arg := range rest {
		opts.WriteString(", ")
		opts.WriteString(w.take(arg))
		if call.Ellipsis.IsValid() && i == len(rest)-1 {
			opts.WriteString("...")
		}
	}
	return w.withContext(args[0], func(ctx string) string {
		return fmt.Sprintf("%s.ExecuteActivity(%s, %s, %s%s).Get(%s, %s)",
			w.wfAlias, ctx, contract.activityExpr(qualifier), inExpr, opts.String(), ctx, outArg)
	})
}

// argsLiteral 渲染 `XArgs{Field: arg, ...}`。直接写的 nil 是字段零值，字段整个省略：参数类型的包没有导入时
// 翻译器写不出 nil 的类型。
func (w *rewriter) argsLiteral(contract Contract, argsName string, args []ast.Expr) string {
	var fields []string
	for i, param := range contract.Args {
		if !isNil(args[i]) {
			fields = append(fields, param.field()+": "+w.take(args[i]))
		}
	}
	return argsName + "{" + strings.Join(fields, ", ") + "}"
}

// isNil 判断实参是不是直接写的 nil。
func isNil(expr ast.Expr) bool {
	ident, ok := expr.(*ast.Ident)
	return ok && ident.Name == "nil"
}

// checkArgCount 要求桥调用至少写齐 ctx 与全部参数。返回 false 时 w.err 已写入。
func (w *rewriter) checkArgCount(call *ast.CallExpr, contract Contract) bool {
	if len(call.Args) >= 1+contract.paramCount() {
		return true
	}
	names := []string{"ctx", "in"}
	if contract.ArgsName != "" {
		names = names[:1]
		for _, param := range contract.Args {
			names = append(names, param.Name)
		}
	}
	w.err = fmt.Errorf("%s: %s 至少需要 %d 个参数 (%s)", w.position(call.Pos()), w.callText(call), len(names), strings.Join(names, ", "))
	return false
}

// isPredeclaredTypeName 判断预声明类型名（不能加包限定）。
func isPredeclaredTypeName(name string) bool {
	switch name {
	case "bool", "string", "int", "int8", "int16", "int32", "int64",
		"uint", "uint8", "uint16", "uint32", "uint64", "uintptr",
		"byte", "rune", "float32", "float64", "complex64", "complex128",
		"any", "error":
		return true
	}
	return false
}

// qualifyType 把契约包里的类型表达式渲染到 workflow 包里：
// 裸标识符补上契约包别名，已带包限定的类型要求 workflow 文件已 import 同一路径（契约包或普通的类型包，
// 如只放输入输出类型的 dto 包），用 workflow 文件里的导入名。expr 属于契约文件，报错时按 AST 复原写法。
func (w *rewriter) qualifyType(expr ast.Expr, contract Contract, qualifier string) (string, error) {
	render := func(node ast.Expr) (string, error) { return w.qualifyType(node, contract, qualifier) }
	switch x := expr.(type) {
	case *ast.Ident:
		if qualifier == "" || isPredeclaredTypeName(x.Name) {
			return x.Name, nil
		}
		return qualifier + "." + x.Name, nil
	case *ast.StarExpr:
		elem, err := render(x.X)
		return "*" + elem, err
	case *ast.ArrayType:
		elem, err := render(x.Elt)
		if err != nil {
			return "", err
		}
		if x.Len != nil {
			length, err := strconv.Atoi(gotypes.ExprString(x.Len))
			if err != nil {
				return "", fmt.Errorf("%s: %s %s 的类型 %s 使用了非常量长度", contract.Pos, contract.kindName(), contract.Type, gotypes.ExprString(expr))
			}
			return fmt.Sprintf("[%d]%s", length, elem), nil
		}
		return "[]" + elem, nil
	case *ast.MapType:
		key, err := render(x.Key)
		if err != nil {
			return "", err
		}
		value, err := render(x.Value)
		return "map[" + key + "]" + value, err
	case *ast.SelectorExpr:
		prefix, ok := x.X.(*ast.Ident)
		if !ok {
			return "", fmt.Errorf("%s: %s %s 的类型 %s 形态不支持，请在契约包里使用裸类型名", contract.Pos, contract.kindName(), contract.Type, gotypes.ExprString(expr))
		}
		path, ok := contract.Imports[prefix.Name]
		if !ok {
			return "", fmt.Errorf("%s: %s %s 的类型 %s 引用了未知包 %s", contract.Pos, contract.kindName(), contract.Type, gotypes.ExprString(expr), prefix.Name)
		}
		alias, ok := w.pathAlias[path]
		if !ok {
			alias, ok = w.fileImportName(path)
		}
		if !ok {
			return "", fmt.Errorf("%s: %s %s 的类型 %s 来自 %s，workflow 文件必须 import 该包", contract.Pos, contract.kindName(), contract.Type, gotypes.ExprString(expr), path)
		}
		return alias + "." + x.Sel.Name, nil
	}
	return "", fmt.Errorf("%s: %s %s 的类型 %s 形态不支持", contract.Pos, contract.kindName(), contract.Type, gotypes.ExprString(expr))
}

// fileImportName 返回 workflow 文件导入 path 时用的名字：显式别名，或被导入包的真实包名。
func (w *rewriter) fileImportName(path string) (string, bool) {
	for _, spec := range w.file.Imports {
		specPath, err := strconv.Unquote(spec.Path.Value)
		if err != nil || specPath != path {
			continue
		}
		if spec.Name != nil {
			if spec.Name.Name == "_" || spec.Name.Name == "." {
				return "", false
			}
			return spec.Name.Name, true
		}
		return resolvePackageNames(filepath.Dir(w.filename), []string{path})[path], true
	}
	return "", false
}

// matchBridge 判断调用是不是生成的桥：同包不加限定符，跨包按 import 别名。
func (w *rewriter) matchBridge(call *ast.CallExpr) (Contract, string, bool) {
	switch target := call.Fun.(type) {
	case *ast.Ident:
		contract, ok := w.local[target.Name]
		return contract, "", ok
	case *ast.SelectorExpr:
		root, ok := target.X.(*ast.Ident)
		if !ok {
			return Contract{}, "", false
		}
		contract, ok := w.imported[root.Name][target.Sel.Name]
		return contract, root.Name, ok
	}
	return Contract{}, "", false
}

// matchImplementation 判断调用是否是本地 @Activity 实现函数（而非生成的桥）。
func (w *rewriter) matchImplementation(call *ast.CallExpr) (Contract, string, bool) {
	switch target := call.Fun.(type) {
	case *ast.Ident:
		contract, ok := w.localImpls[target.Name]
		return contract, "", ok
	case *ast.SelectorExpr:
		root, ok := target.X.(*ast.Ident)
		if !ok {
			return Contract{}, "", false
		}
		contract, ok := w.importedImpls[root.Name][target.Sel.Name]
		return contract, root.Name, ok
	}
	return Contract{}, "", false
}

// matchIn 在索引里查表达式指向的契约（marker 名或 FuncX）：同包裸标识符，跨包带 import 别名。
func (w *rewriter) matchIn(expr ast.Expr, local map[string]Contract, imported map[string]map[string]Contract) (Contract, string, bool) {
	switch target := expr.(type) {
	case *ast.Ident:
		contract, ok := local[target.Name]
		return contract, "", ok
	case *ast.SelectorExpr:
		root, ok := target.X.(*ast.Ident)
		if !ok {
			return Contract{}, "", false
		}
		contract, ok := imported[root.Name][target.Sel.Name]
		return contract, root.Name, ok
	}
	return Contract{}, "", false
}

// rewriteDirectExecute 处理作者直接写的 workflow.ExecuteActivity(ctx, marker, in, ...)：marker 带 @Activity 注解时
// 记为已使用的契约。输入原样传递：struct 值以 record 交给 Worker，按类型表编码成 JSON。
func (w *rewriter) rewriteDirectExecute(call *ast.CallExpr) {
	if len(call.Args) >= 3 && !w.checkActivityTimeouts(call, call.Args[3:]) {
		return
	}
	if contract, qualifier, annotated := w.matchIn(call.Args[1], w.localMarkers, w.importedMarkers); annotated {
		w.recordUse(contract, qualifier)
	}
}

// contextOptions 说明一个函数的 ctx 形参在这条 Workflow 里可能带有什么 Activity 选项。
type contextOptions int

const (
	// noContextOptions：这条 Workflow 没有用到 WithActivityOptions，任何 ctx 都不带选项。
	noContextOptions contextOptions = iota
	// entryContext：Workflow 函数，它的 ctx 由运行时传入，不带选项。
	entryContext
	// helperContext：辅助函数，它的 ctx 由调用方传入，带不带选项在这个函数里看不出。
	helperContext
)

// checkActivityTimeouts 要求 Activity 调用设置 StartToCloseTimeout 或 ScheduleToCloseTimeout：attempt 开始后它的存活只由
// 超时判定。超时来自调用点的 ActivityOptions 实参 opts，或者 ctx（call 的第一个实参）上的 WithActivityOptions；看不出有没有
// 设置时放行，由 Server 在调度时校验。返回 false 时 w.err 已写入。
func (w *rewriter) checkActivityTimeouts(call *ast.CallExpr, opts []ast.Expr) bool {
	if setsTimeout(opts) || w.options != noContextOptions && w.contextSetsTimeout(call.Args[0], map[gotypes.Object]bool{}) {
		return true
	}
	pkg := w.workflowPackageName()
	w.err = fmt.Errorf("%s: %s 没有设置 StartToCloseTimeout 或 ScheduleToCloseTimeout；传入 %s.ActivityOptions{StartToCloseTimeout: 30 * time.Second}，或先用 %s.WithActivityOptions 设置在这个 ctx 上（Update Handler 的 ctx 不带主流程设置的选项）",
		w.position(call.Pos()), w.callText(call), pkg, pkg)
	return false
}

// setsTimeout 报告 opts 里的 ActivityOptions 是否设置了关闭超时；其中有变量或展开时选项的值在生成期不可知，返回 true。
func setsTimeout(opts []ast.Expr) bool {
	for _, opt := range opts {
		literal, ok := opt.(*ast.CompositeLit)
		if !ok || !isActivityOptionsType(literal.Type) {
			return true
		}
		for _, element := range literal.Elts {
			field, ok := element.(*ast.KeyValueExpr)
			if !ok {
				continue
			}
			key, ok := field.Key.(*ast.Ident)
			if !ok || (key.Name != "StartToCloseTimeout" && key.Name != "ScheduleToCloseTimeout") {
				continue
			}
			if value, ok := field.Value.(*ast.BasicLit); ok && value.Value == "0" {
				continue
			}
			return true
		}
	}
	return false
}

// contextSetsTimeout 报告 ctx 表达式上是否可能有 WithActivityOptions 设置的关闭超时，看不出时返回 true。变量沿本函数里给它
// 赋过的值追溯，不区分赋值的先后；seen 是追溯中的变量。
func (w *rewriter) contextSetsTimeout(ctx ast.Expr, seen map[gotypes.Object]bool) bool {
	switch x := ast.Unparen(ctx).(type) {
	case *ast.CallExpr:
		if w.isWorkflowMarkerCall(x, "WithActivityOptions") && len(x.Args) == 2 {
			return setsTimeout(x.Args[1:]) || w.contextSetsTimeout(x.Args[0], seen)
		}
		if (w.isWorkflowMarkerCall(x, "WithCancel") || w.isWorkflowMarkerCall(x, "NewDisconnectedContext")) && len(x.Args) == 1 {
			return w.contextSetsTimeout(x.Args[0], seen)
		}
	case *ast.Ident:
		variable := w.info.ObjectOf(x)
		if variable == nil {
			return true
		}
		if seen[variable] {
			return false
		}
		seen[variable] = true
		return w.variableSetsTimeout(variable, seen)
	}
	return true
}

func (w *rewriter) variableSetsTimeout(variable gotypes.Object, seen map[gotypes.Object]bool) bool {
	sets, traced := false, false
	callers := map[*ast.FuncLit]bool{} // 看得出收到哪个 ctx 的闭包
	assigned := func(names, values []ast.Expr) {
		for i, name := range names {
			if ident, ok := name.(*ast.Ident); ok && w.info.ObjectOf(ident) == variable {
				traced = true
				// 多返回值调用只有一个右值；`var c workflow.Context` 没有右值。
				sets = sets || len(values) > 0 && w.contextSetsTimeout(values[min(i, len(values)-1)], seen)
			}
		}
	}
	ast.Inspect(w.fn, func(node ast.Node) bool {
		switch x := node.(type) {
		case *ast.AssignStmt:
			assigned(x.Lhs, x.Rhs)
		case *ast.ValueSpec:
			names := make([]ast.Expr, len(x.Names))
			for i, name := range x.Names {
				names[i] = name
			}
			assigned(names, x.Values)
		case *ast.FuncDecl:
			if w.hasParam(x.Type, variable) {
				traced, sets = true, sets || w.options == helperContext
			}
		case *ast.CallExpr:
			lane := w.startsLane(x)
			if !lane && !w.isWorkflowMarkerCall(x, "SetUpdateHandler") {
				break
			}
			for _, arg := range x.Args {
				if literal, ok := arg.(*ast.FuncLit); ok && w.hasParam(literal.Type, variable) {
					callers[literal], traced = true, true
					// Go 把自己的 ctx 传给闭包；Update Handler 的 ctx 不带选项。
					sets = sets || lane && w.contextSetsTimeout(x.Args[0], seen)
				}
			}
		case *ast.FuncLit:
			// 其他闭包收到什么 ctx 由调用它的地方决定。
			sets = sets || !callers[x] && w.hasParam(x.Type, variable)
		}
		return true
	})
	return sets || !traced
}

// startsLane 报告 call 是否为 workflow.Go，或 workflow.NewWaitGroup 得到的变量的 Go；其他值上名叫 Go 的方法不是。
func (w *rewriter) startsLane(call *ast.CallExpr) bool {
	if w.isWorkflowMarkerCall(call, "Go") {
		return true
	}
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != "Go" {
		return false
	}
	group, ok := selector.X.(*ast.Ident)
	if !ok {
		return false
	}
	found := false
	ast.Inspect(w.fn, func(node ast.Node) bool {
		assign, ok := node.(*ast.AssignStmt)
		if !ok || len(assign.Lhs) != len(assign.Rhs) {
			return !found
		}
		for i, value := range assign.Rhs {
			name, isName := assign.Lhs[i].(*ast.Ident)
			created, isCall := value.(*ast.CallExpr)
			found = found || isName && isCall && w.isWorkflowMarkerCall(created, "NewWaitGroup") && w.info.ObjectOf(name) == w.info.ObjectOf(group)
		}
		return !found
	})
	return found
}

func (w *rewriter) hasParam(fn *ast.FuncType, variable gotypes.Object) bool {
	for _, field := range fn.Params.List {
		for _, name := range field.Names {
			if w.info.Defs[name] == variable {
				return true
			}
		}
	}
	return false
}

// rejectWaitForSelf 拒绝 Update Handler 调用 AllHandlersFinished：这个 Handler 自己还没有返回，结果恒为 false，等它变成 true
// 的 Handler 永远不会完成。只看 Handler 自己的语句与 Await 的条件：其他闭包可能由 Go 启动，在 Handler 返回之后继续运行。
func (w *rewriter) rejectWaitForSelf(call *ast.CallExpr) {
	for _, arg := range call.Args {
		literal, ok := arg.(*ast.FuncLit)
		if !ok {
			continue
		}
		conditions := map[ast.Node]bool{}
		ast.Inspect(literal.Body, func(node ast.Node) bool {
			if _, ok := node.(*ast.FuncLit); ok {
				return conditions[node]
			}
			inner, ok := node.(*ast.CallExpr)
			if !ok || w.err != nil {
				return w.err == nil
			}
			if w.isWorkflowMarkerCall(inner, "Await") {
				for _, arg := range inner.Args {
					conditions[arg] = true
				}
			}
			if w.isWorkflowMarkerCall(inner, "AllHandlersFinished") {
				w.err = fmt.Errorf("%s: Update Handler 里的 %s 恒为 false，因为这个 Handler 自己还没有返回；在主流程返回之前调用它",
					w.position(inner.Pos()), w.callText(inner))
			}
			return w.err == nil
		})
	}
}

func isActivityOptionsType(expr ast.Expr) bool {
	switch typ := expr.(type) {
	case *ast.Ident:
		return typ.Name == "ActivityOptions"
	case *ast.SelectorExpr:
		return typ.Sel.Name == "ActivityOptions"
	}
	return false
}

// workflowPackageName 是错误提示里 workflow 包的写法：源码导入了它时用导入名。
func (w *rewriter) workflowPackageName() string {
	if w.wfAlias != "" {
		return w.wfAlias
	}
	return "workflow"
}

func (w *rewriter) recordUse(contract Contract, qualifier string) {
	// 子 Workflow 桥不是 Activity：不进入 Program 的 activities 与契约指纹。
	if contract.Child {
		return
	}
	if _, exists := w.used[contract.Pos]; exists {
		return
	}
	contract.Qualifier = qualifier
	w.used[contract.Pos] = contract
	w.usedOrder = append(w.usedOrder, contract)
}

// nameOf 取赋值左侧的标识符名；不是标识符时报错。
func (w *rewriter) nameOf(expr ast.Expr) string {
	ident, ok := expr.(*ast.Ident)
	if !ok {
		w.err = fmt.Errorf("%s: %s 的赋值左侧必须是标识符", w.position(expr.Pos()), exprString(expr))
		return "_"
	}
	return ident.Name
}

// freeName 取一个函数体内未被占用的临时变量名。
func (w *rewriter) freeName(prefix string) string {
	for index := 1; ; index++ {
		candidate := fmt.Sprintf("%s%d", prefix, index)
		if !w.names[candidate] {
			w.names[candidate] = true
			return candidate
		}
	}
}

// insertBefore 在语句之前插入文本（用于把 var 声明提到 if/for 的初始化之前）。
func (w *rewriter) insertBefore(node ast.Node, text string) {
	w.insertAt(node.Pos(), text)
}

// insertAt 在源码位置 pos 插入文本。
func (w *rewriter) insertAt(pos token.Pos, text string) {
	file := w.fset.File(pos)
	if file == nil {
		w.err = fmt.Errorf("%s: 无法定位插入位置", w.position(pos))
		return
	}
	offset := file.Offset(pos)
	w.edits = append(w.edits, sourceEdit{start: offset, end: offset, text: text})
}

// take 返回 node 的原文，并应用已经排在这段原文里的改写（实参里的闭包先于外层语句改写），随后移除它们：外层整句
// 替换时用它取实参，两处改写不重叠。
func (w *rewriter) take(node ast.Node) string {
	start, end := w.fset.Position(node.Pos()).Offset, w.fset.Position(node.End()).Offset
	var inner, outer []sourceEdit
	for _, edit := range w.edits {
		if start <= edit.start && edit.end <= end {
			edit.start, edit.end = edit.start-start, edit.end-start
			inner = append(inner, edit)
		} else {
			outer = append(outer, edit)
		}
	}
	w.edits = outer
	text, err := applySourceEdits(w.src[start:end], inner)
	if err != nil && w.err == nil {
		w.err = fmt.Errorf("%s: %w", w.position(node.Pos()), err)
	}
	return string(text)
}

func (w *rewriter) replace(node ast.Node, text string) {
	file := w.fset.File(node.Pos())
	if file == nil {
		w.err = fmt.Errorf("%s: 无法定位重写区间", w.position(node.Pos()))
		return
	}
	w.edits = append(w.edits, sourceEdit{start: file.Offset(node.Pos()), end: file.Offset(node.End()), text: text})
}

// position 输出 file:line（不带列号，便于直接对照源码）。
func (w *rewriter) position(pos token.Pos) string {
	position := w.fset.Position(pos)
	if position.Filename == "" {
		return w.filename
	}
	return fmt.Sprintf("%s:%d", position.Filename, position.Line)
}

func (w *rewriter) source(node ast.Node) string {
	file := w.fset.File(node.Pos())
	if file == nil {
		return ""
	}
	start, end := file.Offset(node.Pos()), file.Offset(node.End())
	if start < 0 || end > len(w.src) || start >= end {
		return ""
	}
	return string(w.src[start:end])
}

// callText 复原调用原文，用于错误信息里的实际形态。
func (w *rewriter) callText(call *ast.CallExpr) string {
	if text := w.source(call); text != "" {
		return text
	}
	return exprString(call.Fun)
}

// workflowAlias 取文件里 sdk/workflow 的导入别名；未导入时返回空串。
func (w *rewriter) workflowAlias() (string, error) {
	alias := workflowImportAlias(w.file)
	if alias == "_" || alias == "." {
		return "", fmt.Errorf("%s: workflow 包以 %q 别名导入，无法用于生成的桥调用重写", w.filename, alias)
	}
	return alias, nil
}

// injectWorkflowImport 给没有导入 workflow 包的文件补一条别名 import。
func (w *rewriter) injectWorkflowImport() (sourceEdit, error) {
	w.wfAlias = "workflow"
	return importEdit(w.fset, w.file, w.filename, "workflow "+strconv.Quote(workflowSDKPath))
}

// importEdit 返回给 file 补 import 的改写，specs 是 `alias "path"`。import 写在已有 import 或 package 子句的
// 同一行，后续诊断的行号不变。
func importEdit(fset *token.FileSet, file *ast.File, filename string, specs ...string) (sourceEdit, error) {
	separate := "; import " + strings.Join(specs, "; import ")
	for _, declaration := range file.Decls {
		gen, ok := declaration.(*ast.GenDecl)
		if !ok || gen.Tok != token.IMPORT {
			continue
		}
		tokenFile := fset.File(gen.Pos())
		if tokenFile == nil {
			return sourceEdit{}, fmt.Errorf("%s: 无法定位 import 块", filename)
		}
		if gen.Lparen.IsValid() {
			offset := tokenFile.Offset(gen.Lparen) + 1
			return sourceEdit{start: offset, end: offset, text: strings.Join(specs, ";") + ";"}, nil
		}
		offset := tokenFile.Offset(gen.End())
		return sourceEdit{start: offset, end: offset, text: separate}, nil
	}
	tokenFile := fset.File(file.Name.End())
	if tokenFile == nil {
		return sourceEdit{}, fmt.Errorf("%s: 无法定位 package 子句", filename)
	}
	offset := tokenFile.Offset(file.Name.End())
	return sourceEdit{start: offset, end: offset, text: separate}, nil
}

// collectNames 收集函数定义里出现的所有标识符，供临时变量避让。
func collectNames(fn *ast.FuncDecl) map[string]bool {
	names := map[string]bool{}
	ast.Inspect(fn, func(node ast.Node) bool {
		if ident, ok := node.(*ast.Ident); ok {
			names[ident.Name] = true
		}
		return true
	})
	return names
}

// hoistApplicationErrorGuard 把 `if workflow.IsApplicationError(err, "Type")` 的判定下沉成
// 临时变量声明，守卫改读该变量。
//
// 目的：wlang 的 if 守卫只接受有限表达式形态（比较/布尔组合），函数调用不能直接当守卫。
// 作者仍写自然的 `if workflow.IsApplicationError(...)` 或 `!workflow.IsApplicationError(...)`；
// 这里只在既有 AST 重写层做最小适配，不扩展通用函数表达式框架。
//
// 求值位置与次数不变：临时变量声明插在 if 语句之前，守卫只读变量；else 分支不受影响。
// 组合条件（&&、||、混入其它表达式）不在支持范围内，直接报明确错误，不猜语义。
func (w *rewriter) hoistApplicationErrorGuard(stmt *ast.IfStmt, elseIf bool) {
	if w.err != nil || stmt == nil || stmt.Cond == nil {
		return
	}
	call, negated := w.applicationErrorGuardCall(stmt.Cond)
	if call == nil {
		if mixed := w.findApplicationErrorCall(stmt.Cond); mixed != nil {
			w.err = fmt.Errorf("%s: workflow.IsApplicationError 只支持完整 if 条件（可用 ! 取反）；"+
				"与其它条件组合时请先赋值给变量，再在 if 中使用该变量", w.position(mixed.Pos()))
		}
		return
	}
	if elseIf {
		w.err = fmt.Errorf("%s: workflow.IsApplicationError 守卫暂不支持 else-if 形态；"+
			"请写成 `else { if workflow.IsApplicationError(...) { ... } }` 或先给判定赋值变量", w.position(call.Pos()))
		return
	}
	if stmt.Init != nil {
		w.err = fmt.Errorf("%s: workflow.IsApplicationError 守卫不能与 if 初始化语句同时使用"+
			"（初始化声明的变量在条件里可见，提前到 if 之前会改变作用域）；请把初始化语句移到 if 之前", w.position(call.Pos()))
		return
	}
	name := w.freeName("applicationError")
	w.insertBefore(stmt, fmt.Sprintf("%s := %s; ", name, w.callText(call)))
	if negated {
		w.replace(stmt.Cond, "!"+name)
		return
	}
	w.replace(stmt.Cond, name)
}

// rejectApplicationErrorInCondition 给 for/switch 条件里的 IsApplicationError 诊断。
//
// 这些位置没有「提前声明临时变量」的等价插入点：for 条件每轮求值、switch 标签在选择时
// 求值，提升到语句之前会改变求值时机/次数。因此保持有限变换（只处理 if 条件），要求作者
// 先把判定赋值给变量，再用变量作条件。
func (w *rewriter) rejectApplicationErrorInCondition(cond ast.Expr, keyword string) {
	if w.err != nil || cond == nil {
		return
	}
	call := w.findApplicationErrorCall(cond)
	if call == nil {
		return
	}
	w.err = fmt.Errorf("%s: workflow.IsApplicationError 只支持 if 条件（可用 ! 取反）或先赋值给变量；"+
		"不能直接写在 %s 条件里，请先把判定赋值给变量", w.position(call.Pos()), keyword)
}

// applicationErrorGuardCall 识别 `workflow.IsApplicationError(...)` 与其 `!` 取反形态。
func (w *rewriter) applicationErrorGuardCall(cond ast.Expr) (*ast.CallExpr, bool) {
	negated := false
	if unary, ok := cond.(*ast.UnaryExpr); ok && unary.Op == token.NOT {
		negated = true
		cond = unary.X
	}
	call, ok := cond.(*ast.CallExpr)
	if !ok || !w.isWorkflowMarkerCall(call, "IsApplicationError") {
		return nil, false
	}
	return call, negated
}

// findApplicationErrorCall 在条件表达式里找 workflow.IsApplicationError 调用（用于给组合条件报错）。
func (w *rewriter) findApplicationErrorCall(cond ast.Expr) *ast.CallExpr {
	var found *ast.CallExpr
	ast.Inspect(cond, func(node ast.Node) bool {
		if found != nil {
			return false
		}
		call, ok := node.(*ast.CallExpr)
		if ok && w.isWorkflowMarkerCall(call, "IsApplicationError") {
			found = call
			return false
		}
		return true
	})
	return found
}

// isWorkflowMarkerCall 判断调用是否为 workflow 包（按本文件导入别名）的指定 marker。
func (w *rewriter) isWorkflowMarkerCall(call *ast.CallExpr, name string) bool {
	if call == nil || w.wfAlias == "" {
		return false
	}
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != name {
		return false
	}
	ident, ok := selector.X.(*ast.Ident)
	if !ok {
		return false
	}
	return ident.Name == w.wfAlias
}
