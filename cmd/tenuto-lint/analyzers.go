package main

import (
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"
	"reflect"
	"strings"
	"time"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/ast/astutil"
)

// analyzers 是需要类型信息的规则，由 go vet -vettool 逐包运行。每条规则对应一类改过又重犯的错误，
// 来历与正确写法见 AGENTS.md「反复出现的错误」。
//
// 确有理由的例外在那一行或上一行写 //lint:allow <规则名> <理由>；没有理由的不生效。
var analyzers = []*analysis.Analyzer{gsqlFindAnalyzer, jsonNumberAnalyzer, txReplayAnalyzer, parallelTimeAnalyzer, freePortAnalyzer, testWaitAnalyzer}

var gsqlFindAnalyzer = &analysis.Analyzer{
	Name: "gsqlfind",
	Doc:  "gsql 的 Find 在没有读到行时丢掉数据库错误，列表查询用 infradb.Find",
	Run: func(pass *analysis.Pass) (any, error) {
		inspectCalls(pass, func(call *ast.CallExpr) {
			if fn := calledMethod(pass, call); fn != nil && fn.Name() == "Find" && fn.Pkg().Path() == "github.com/donutnomad/gsql" {
				report(pass, call.Pos(), "gsql 的 Find 在没有读到行时丢掉数据库错误；改用 infradb.Find(db, query)")
			}
		})
		return nil, nil
	},
}

var jsonNumberAnalyzer = &analysis.Analyzer{
	Name: "jsonnumber",
	Doc:  "encoding/json 把 any 里的整数解成 float64，超过 2^53 丢精度",
	Run: func(pass *analysis.Pass) (any, error) {
		// 示例与集群压测工具不处理用户的载荷。
		if path := pass.Pkg.Path(); strings.Contains(path, "/docs/") || strings.Contains(path, "/cmd/tenuto-cluster") {
			return nil, nil
		}
		for _, file := range pass.Files {
			if isTestFile(pass, file) {
				continue
			}
			for _, decl := range file.Decls {
				useNumber := false
				ast.Inspect(decl, func(n ast.Node) bool {
					if call, ok := n.(*ast.CallExpr); ok && isJSONFunc(pass, call, "UseNumber") {
						useNumber = true
					}
					return true
				})
				ast.Inspect(decl, func(n ast.Node) bool {
					call, ok := n.(*ast.CallExpr)
					if !ok {
						return true
					}
					var target ast.Expr
					switch {
					case isJSONFunc(pass, call, "Unmarshal"):
						target = call.Args[1]
					case isJSONFunc(pass, call, "Decode") && !useNumber:
						target = call.Args[0]
					default:
						return true
					}
					if path, lossy := untypedPart(pass.TypesInfo.TypeOf(target), nil); lossy {
						report(pass, call.Pos(), "解码目标%s 是 any，超过 2^53 的整数会丢精度；改用 internal/jsonvalue 的 Unmarshal / Decode", path)
					}
					return true
				})
			}
		}
		return nil, nil
	},
}

// untypedPart 找出 JSON 会以 any 解码的位置，path 是到它的字段路径。自带 UnmarshalJSON 的类型自己负责解码；
// WLangProgram 的整数常量是字符串，不丢精度。
func untypedPart(typ types.Type, seen []types.Type) (path string, found bool) {
	for _, previous := range seen {
		if types.Identical(previous, typ) {
			return "", false
		}
	}
	seen = append(seen, typ)
	if named, ok := typ.(*types.Named); ok && named.Obj().Name() == "WLangProgram" {
		return "", false
	}
	if method, _, _ := types.LookupFieldOrMethod(typ, true, nil, "UnmarshalJSON"); method != nil {
		if _, isInterface := typ.Underlying().(*types.Interface); !isInterface {
			return "", false
		}
	}
	switch t := typ.Underlying().(type) {
	case *types.Interface:
		_, isParam := typ.(*types.TypeParam)
		return "", t.Empty() && !isParam
	case *types.Pointer:
		return untypedPart(t.Elem(), seen)
	case *types.Slice:
		return untypedPart(t.Elem(), seen)
	case *types.Array:
		return untypedPart(t.Elem(), seen)
	case *types.Map:
		return untypedPart(t.Elem(), seen)
	case *types.Struct:
		for i := range t.NumFields() {
			field := t.Field(i)
			if !field.Exported() && !field.Embedded() || reflect.StructTag(t.Tag(i)).Get("json") == "-" {
				continue
			}
			if inner, ok := untypedPart(field.Type(), seen); ok {
				return "的字段 " + field.Name() + strings.Replace(inner, "的字段 ", ".", 1), true
			}
		}
	}
	return "", false
}

// replayedCallers 是会把闭包整体再执行一次的函数：死锁重放，或 current Run 换了之后重试 lease。
var replayedCallers = map[string]bool{"RunInTx": true, "runInTx": true, "inTx": true, "withWorkflowLease": true}

var txReplayAnalyzer = &analysis.Analyzer{
	Name: "txreplay",
	Doc:  "事务闭包在死锁后整体重放，写到外层的变量要在闭包开头重置",
	Run: func(pass *analysis.Pass) (any, error) {
		inspectCalls(pass, func(call *ast.CallExpr) {
			if len(call.Args) == 0 || !replayedCallers[calleeName(call)] {
				return
			}
			if closure, ok := call.Args[len(call.Args)-1].(*ast.FuncLit); ok {
				checkReplayedClosure(pass, closure)
			}
		})
		return nil, nil
	},
}

// checkReplayedClosure 逐条看闭包的顶层语句：外层变量的第一次写入必须无条件执行，并且排在任何 return nil 之前。
// 否则重放走了另一条分支时，变量留着上一次尝试的值。
func checkReplayedClosure(pass *analysis.Pass, closure *ast.FuncLit) {
	reset, reported := map[types.Object]bool{}, map[types.Object]bool{}
	mayReturn := false
	flag := func(object types.Object, pos token.Pos) {
		if !reset[object] && !reported[object] {
			reported[object] = true
			report(pass, pos, "%s 在外层声明，闭包重放时会留着上一次尝试的值；在闭包开头先重置它", object.Name())
		}
	}
	outer := func(expr ast.Expr) (object types.Object, whole bool) {
		whole = true
		for {
			switch x := expr.(type) {
			case *ast.ParenExpr:
				expr = x.X
				continue
			case *ast.SelectorExpr:
				if _, isStruct := pass.TypesInfo.TypeOf(x.X).Underlying().(*types.Struct); !isStruct {
					return nil, false
				}
				expr, whole = x.X, false
				continue
			case *ast.Ident:
				variable, ok := pass.TypesInfo.Uses[x].(*types.Var)
				if !ok || variable.Pkg() != pass.Pkg || variable.Parent() == pass.Pkg.Scope() || closure.Pos() <= variable.Pos() && variable.Pos() < closure.End() {
					return nil, false
				}
				return variable, whole
			}
			return nil, false
		}
	}
	// assign 处理一条无条件执行的语句。
	assign := func(stmt ast.Stmt) {
		assignment, ok := stmt.(*ast.AssignStmt)
		if !ok {
			return
		}
		for _, left := range assignment.Lhs {
			object, whole := outer(left)
			if object == nil {
				continue
			}
			readsItself := assignment.Tok != token.ASSIGN
			for _, right := range assignment.Rhs {
				readsItself = readsItself || mentions(pass, right, object)
			}
			if whole && !readsItself && !mayReturn {
				reset[object] = true
			}
			flag(object, left.Pos())
		}
	}
	for _, stmt := range closure.Body.List {
		assign(stmt)
		skip := stmt
		if branch, ok := stmt.(*ast.IfStmt); ok && branch.Init != nil {
			assign(branch.Init)
			skip = branch.Init
		}
		ast.Inspect(stmt, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.AssignStmt:
				if x == skip {
					return true
				}
				for _, left := range x.Lhs {
					if object, _ := outer(left); object != nil {
						flag(object, left.Pos())
					}
				}
			case *ast.IncDecStmt:
				if object, _ := outer(x.X); object != nil {
					flag(object, x.Pos())
				}
			}
			return true
		})
		mayReturn = mayReturn || returnsNil(stmt)
	}
}

func mentions(pass *analysis.Pass, node ast.Node, object types.Object) bool {
	found := false
	ast.Inspect(node, func(n ast.Node) bool {
		if ident, ok := n.(*ast.Ident); ok && pass.TypesInfo.Uses[ident] == object {
			found = true
		}
		return !found
	})
	return found
}

// returnsNil 报告 stmt 里（不含嵌套的函数）有没有 return ..., nil。
func returnsNil(stmt ast.Stmt) bool {
	found := false
	ast.Inspect(stmt, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.FuncLit:
			return false
		case *ast.ReturnStmt:
			if len(x.Results) > 0 {
				ident, ok := x.Results[len(x.Results)-1].(*ast.Ident)
				found = found || ok && ident.Name == "nil"
			}
		}
		return !found
	})
	return found
}

// slowLimit 以上的时间上限只用来发现卡死，与别的测试抢 CPU 也到不了。
const slowLimit = 10 * time.Second

var parallelTimeAnalyzer = &analysis.Analyzer{
	Name: "paralleltime",
	Doc:  "断言耗时上限的测试与别的测试并行时，机器忙就会失败",
	Run: func(pass *analysis.Pass) (any, error) {
		for _, file := range pass.Files {
			if !isTestFile(pass, file) {
				continue
			}
			ast.Inspect(file, func(n ast.Node) bool {
				var body *ast.BlockStmt
				switch fn := n.(type) {
				case *ast.FuncDecl:
					body = fn.Body
				case *ast.FuncLit:
					body = fn.Body
				}
				if body == nil || !callsParallel(pass, body) {
					return true
				}
				checkTimeLimits(pass, body)
				return false
			})
		}
		return nil, nil
	},
}

func callsParallel(pass *analysis.Pass, body *ast.BlockStmt) bool {
	for _, stmt := range body.List {
		if expr, ok := stmt.(*ast.ExprStmt); ok {
			if call, ok := expr.X.(*ast.CallExpr); ok {
				if fn := calledMethod(pass, call); fn != nil && fn.Name() == "Parallel" && fn.Pkg().Path() == "testing" {
					return true
				}
			}
		}
	}
	return false
}

func checkTimeLimits(pass *analysis.Pass, body *ast.BlockStmt) {
	elapsed := map[types.Object]bool{}
	isSince := func(expr ast.Expr) bool {
		if ident, ok := expr.(*ast.Ident); ok {
			return elapsed[pass.TypesInfo.Uses[ident]]
		}
		call, ok := expr.(*ast.CallExpr)
		if !ok {
			return false
		}
		fn, ok := pass.TypesInfo.Uses[calleeIdent(call)].(*types.Func)
		return ok && fn.FullName() == "time.Since"
	}
	ast.Inspect(body, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.AssignStmt:
			if x.Tok == token.DEFINE && len(x.Lhs) == 1 && len(x.Rhs) == 1 && isSince(x.Rhs[0]) {
				elapsed[pass.TypesInfo.Defs[x.Lhs[0].(*ast.Ident)]] = true
			}
		case *ast.BinaryExpr:
			if x.Op != token.GTR && x.Op != token.GEQ || !isSince(x.X) {
				return true
			}
			if limit := pass.TypesInfo.Types[x.Y].Value; limit != nil {
				if value, ok := constant.Int64Val(constant.ToInt(limit)); ok && time.Duration(value) >= slowLimit {
					return true
				}
			}
			report(pass, x.Pos(), "并行的测试断言耗时上限，机器忙时会失败；去掉 t.Parallel()，或把上限放到 %s 以上", slowLimit)
		}
		return true
	})
}

var freePortAnalyzer = &analysis.Analyzer{
	Name: "freeport",
	Doc:  "测试先取空闲端口、放开后再让被测程序监听，中间端口会被并行的测试占用",
	Run: func(pass *analysis.Pass) (any, error) {
		for _, file := range pass.Files {
			if !isTestFile(pass, file) {
				continue
			}
			ast.Inspect(file, func(n ast.Node) bool {
				switch fn := n.(type) {
				case *ast.FuncDecl:
					if fn.Body != nil {
						checkReleasedPorts(pass, fn.Body)
					}
				case *ast.FuncLit:
					checkReleasedPorts(pass, fn.Body)
				}
				return true
			})
		}
		return nil, nil
	},
}

// checkReleasedPorts 报告 body 里从 net.Listen(..., ":0") 得到、当场关闭的监听器；defer 与闭包里的关闭是清理。
func checkReleasedPorts(pass *analysis.Pass, body *ast.BlockStmt) {
	listeners := map[types.Object]bool{}
	ast.Inspect(body, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.FuncLit, *ast.DeferStmt:
			return false
		case *ast.AssignStmt:
			if len(x.Rhs) != 1 || len(x.Lhs) != 2 {
				return true
			}
			call, ok := x.Rhs[0].(*ast.CallExpr)
			if !ok || len(call.Args) != 2 {
				return true
			}
			fn, ok := pass.TypesInfo.Uses[calleeIdent(call)].(*types.Func)
			if !ok || fn.FullName() != "net.Listen" {
				return true
			}
			address := pass.TypesInfo.Types[call.Args[1]].Value
			if ident, ok := x.Lhs[0].(*ast.Ident); ok && address != nil && strings.HasSuffix(constant.StringVal(address), ":0") {
				listeners[pass.TypesInfo.ObjectOf(ident)] = true
			}
		case *ast.CallExpr:
			selector, ok := x.Fun.(*ast.SelectorExpr)
			if !ok || selector.Sel.Name != "Close" {
				return true
			}
			if ident, ok := selector.X.(*ast.Ident); ok && listeners[pass.TypesInfo.ObjectOf(ident)] {
				report(pass, x.Pos(), "放开的端口在被测程序监听之前可能被并行的测试占用；把监听器直接交给它，或监听 :0 后读取实际地址")
			}
		}
		return true
	})
}

// waitLimit 是测试等待条件成立的最短上限：条件成立就继续，放宽上限不增加耗时。
const waitLimit = 30 * time.Second

// testLimit 是管整个用例的 context 的最短期限：编译 Workflow、启动 Server 与每一次等待都从里面扣。
const testLimit = time.Minute

var testWaitAnalyzer = &analysis.Analyzer{
	Name: "testwait",
	Doc:  "测试等待应当成立的条件，上限只有几秒时，机器忙就会失败",
	Run: func(pass *analysis.Pass) (any, error) {
		for _, file := range pass.Files {
			if isTestFile(pass, file) {
				checkWaitLimits(pass, file)
			}
		}
		return nil, nil
	},
}

// checkWaitLimits 报告五种写法里过短的常量时长，前四种不足 waitLimit，最后一种不足 testLimit：
//   - deadline := time.Now().Add(d)，再与 time.Now() 比较；
//   - select 的 <-time.After(d) 分支让测试失败；
//   - waitForX(..., d)；
//   - context.WithTimeout(ctx, d) 之后第一次使用它的调用出错时让测试失败；
//   - context.WithTimeout(ctx, d) 的 cancel 交给 t.Cleanup，期限管到用例结束。
func checkWaitLimits(pass *analysis.Pass, file *ast.File) {
	calls := func(expr ast.Expr, name string) *ast.CallExpr {
		call, ok := expr.(*ast.CallExpr)
		if !ok || calleeIdent(call) == nil {
			return nil
		}
		if fn, ok := pass.TypesInfo.Uses[calleeIdent(call)].(*types.Func); !ok || fn.FullName() != name {
			return nil
		}
		return call
	}
	shorter := func(limit ast.Expr, least time.Duration) (time.Duration, bool) {
		value := pass.TypesInfo.Types[limit].Value
		if value == nil {
			return 0, false
		}
		d, ok := constant.Int64Val(constant.ToInt(value))
		return time.Duration(d), ok && time.Duration(d) < least
	}
	check := func(limit ast.Expr) {
		if d, short := shorter(limit, waitLimit); short {
			report(pass, limit.Pos(), "等待应当成立的条件只给 %s，机器忙时会失败；上限写 %s 以上", d, waitLimit)
		}
	}
	// timeouts 是 context.WithTimeout 返回的 cancel 与它的期限。
	timeouts := map[types.Object]ast.Expr{}
	// limits 是保存期限的变量：time.Now().Add(d) 与 time.After(d) 的 d。
	limits := map[types.Object]ast.Expr{}
	limitOf := func(expr ast.Expr) ast.Expr {
		if ident, ok := expr.(*ast.Ident); ok {
			return limits[pass.TypesInfo.Uses[ident]]
		}
		if call := calls(expr, "time.After"); call != nil {
			return call.Args[0]
		}
		return nil
	}
	ast.Inspect(file, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.AssignStmt:
			if len(x.Lhs) == 2 && len(x.Rhs) == 1 {
				if cancel, ok := x.Lhs[1].(*ast.Ident); ok {
					if call := calls(x.Rhs[0], "context.WithTimeout"); call != nil {
						timeouts[pass.TypesInfo.ObjectOf(cancel)] = call.Args[1]
					}
				}
			}
			if len(x.Lhs) != 1 || len(x.Rhs) != 1 {
				return true
			}
			ident, ok := x.Lhs[0].(*ast.Ident)
			if !ok {
				return true
			}
			if call := calls(x.Rhs[0], "(time.Time).Add"); call != nil && calls(call.Fun.(*ast.SelectorExpr).X, "time.Now") != nil {
				limits[pass.TypesInfo.ObjectOf(ident)] = call.Args[0]
			} else if call := calls(x.Rhs[0], "time.After"); call != nil {
				limits[pass.TypesInfo.ObjectOf(ident)] = call.Args[0]
			}
		case *ast.CallExpr:
			for _, name := range []string{"(time.Time).Before", "(time.Time).After"} {
				if call := calls(x, name); call != nil && calls(call.Fun.(*ast.SelectorExpr).X, "time.Now") != nil {
					if limit := limitOf(call.Args[0]); limit != nil {
						check(limit)
					}
				}
			}
			if calleeName(x) == "Cleanup" && len(x.Args) == 1 {
				if cancel, ok := x.Args[0].(*ast.Ident); ok {
					if limit := timeouts[pass.TypesInfo.Uses[cancel]]; limit != nil {
						if d, short := shorter(limit, testLimit); short {
							report(pass, limit.Pos(), "整个用例共用的期限只有 %s，机器忙时会用完；写 %s 以上", d, testLimit)
						}
					}
				}
			}
			if name := strings.ToLower(calleeName(x)); strings.HasPrefix(name, "wait") && name != "wait" {
				for _, arg := range x.Args {
					if typ := pass.TypesInfo.TypeOf(arg); typ != nil && typ.String() == "time.Duration" {
						check(arg)
					}
				}
			}
		case *ast.CommClause:
			if expr, ok := x.Comm.(*ast.ExprStmt); ok && failsTest(x.Body) {
				if receive, ok := expr.X.(*ast.UnaryExpr); ok && receive.Op == token.ARROW {
					if limit := limitOf(receive.X); limit != nil {
						check(limit)
					}
				}
			}
		case *ast.BlockStmt:
			for i, stmt := range x.List {
				assign, ok := stmt.(*ast.AssignStmt)
				if !ok || len(assign.Rhs) != 1 || len(assign.Lhs) != 2 {
					continue
				}
				call := calls(assign.Rhs[0], "context.WithTimeout")
				if ctx, ok := assign.Lhs[0].(*ast.Ident); ok && call != nil && mustSucceed(pass, x.List[i+1:], pass.TypesInfo.ObjectOf(ctx)) {
					check(call.Args[1])
				}
			}
		}
		return true
	})
}

// mustSucceed 报告 stmts 里第一次使用 ctx 的调用是不是出错就让测试失败。
func mustSucceed(pass *analysis.Pass, stmts []ast.Stmt, ctx types.Object) bool {
	for i, stmt := range stmts {
		if !usesObject(pass, stmt, ctx) {
			continue
		}
		check, ok := stmt.(*ast.IfStmt)
		for _, next := range stmts[i+1:] {
			if ok {
				break
			}
			check, ok = next.(*ast.IfStmt)
		}
		if !ok || !failsTest(check.Body.List) {
			return false
		}
		failed := false
		ast.Inspect(check.Cond, func(n ast.Node) bool {
			if x, ok := n.(*ast.BinaryExpr); ok && x.Op == token.NEQ && types.ExprString(x.Y) == "nil" {
				failed = true
			}
			return true
		})
		return failed
	}
	return false
}

func usesObject(pass *analysis.Pass, node ast.Node, object types.Object) (found bool) {
	ast.Inspect(node, func(n ast.Node) bool {
		if ident, ok := n.(*ast.Ident); ok && pass.TypesInfo.Uses[ident] == object {
			found = true
		}
		return !found
	})
	return found
}

// failsTest 报告语句里有没有直接让测试失败的调用。
func failsTest(stmts []ast.Stmt) (found bool) {
	for _, stmt := range stmts {
		ast.Inspect(stmt, func(n ast.Node) bool {
			if call, ok := n.(*ast.CallExpr); ok {
				switch calleeName(call) {
				case "Fatal", "Fatalf", "Error", "Errorf", "FailNow":
					found = true
				}
			}
			return !found
		})
	}
	return found
}

func inspectCalls(pass *analysis.Pass, visit func(*ast.CallExpr)) {
	for _, file := range pass.Files {
		if isTestFile(pass, file) {
			continue
		}
		ast.Inspect(file, func(n ast.Node) bool {
			if call, ok := n.(*ast.CallExpr); ok {
				visit(call)
			}
			return true
		})
	}
}

func isTestFile(pass *analysis.Pass, file *ast.File) bool {
	return strings.HasSuffix(pass.Fset.Position(file.Package).Filename, "_test.go")
}

func calleeIdent(call *ast.CallExpr) *ast.Ident {
	switch fun := astutil.Unparen(call.Fun).(type) {
	case *ast.Ident:
		return fun
	case *ast.SelectorExpr:
		return fun.Sel
	}
	return nil
}

func calleeName(call *ast.CallExpr) string {
	if ident := calleeIdent(call); ident != nil {
		return ident.Name
	}
	return ""
}

func calledMethod(pass *analysis.Pass, call *ast.CallExpr) *types.Func {
	selector, ok := astutil.Unparen(call.Fun).(*ast.SelectorExpr)
	if !ok || pass.TypesInfo.Selections[selector] == nil {
		return nil
	}
	fn, ok := pass.TypesInfo.Selections[selector].Obj().(*types.Func)
	if !ok || fn.Pkg() == nil {
		return nil
	}
	return fn
}

func isJSONFunc(pass *analysis.Pass, call *ast.CallExpr, name string) bool {
	ident := calleeIdent(call)
	if ident == nil || ident.Name != name {
		return false
	}
	fn, ok := pass.TypesInfo.Uses[ident].(*types.Func)
	return ok && fn.Pkg() != nil && fn.Pkg().Path() == "encoding/json"
}

// report 报告一处违反；那一行或上一行写了带理由的 //lint:allow 时跳过。
func report(pass *analysis.Pass, pos token.Pos, format string, args ...any) {
	position := pass.Fset.Position(pos)
	for _, file := range pass.Files {
		if file.FileStart > pos || pos > file.FileEnd {
			continue
		}
		for _, group := range file.Comments {
			for _, comment := range group.List {
				line := pass.Fset.Position(comment.Pos()).Line
				if (line == position.Line || line == position.Line-1) && allows(comment.Text, pass.Analyzer.Name) {
					return
				}
			}
		}
	}
	pass.Reportf(pos, format, args...)
}

// allows 报告一段注释是不是放行 rule 并写了理由。
func allows(text, rule string) bool {
	_, directive, ok := strings.Cut(text, "lint:allow ")
	name, reason, _ := strings.Cut(directive, " ")
	return ok && name == rule && strings.TrimSpace(reason) != ""
}
