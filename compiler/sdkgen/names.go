package sdkgen

import (
	"context"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	gotypes "go/types"
	"path"
	"reflect"
	"regexp"
	"slices"
	"strings"

	programpkg "github.com/donutnomad/tenuto/program"
	wlast "github.com/donutnomad/wlang/ast"
	"github.com/donutnomad/wlang/capability"
	wlcompiler "github.com/donutnomad/wlang/compiler"
	wlruntime "github.com/donutnomad/wlang/runtime"
	wltypes "github.com/donutnomad/wlang/types"
	"github.com/donutnomad/wlang/wflang"

	"github.com/donutnomad/tenuto/internal/boundtypes"
)

// checkProgramNames 拒绝运行时解析不了的名字：变量要在程序里声明过，符号要是 Activity 或宿主名字，类型要有描述符
// 并且运行时造得出来。少一样，Worker 执行到那里才报 E_SYMBOL 或 E_TYPE，Run 一直停在 running。
func checkProgramNames(sources workflowSources, checked *gotypes.Package, workflow *programpkg.WorkflowConfig) error {
	raw, err := json.Marshal(workflow.Program)
	if err != nil {
		return err
	}
	level := capability.LevelOf(workflow.Program.Lang)
	program, err := wlcompiler.ParseProgramAt(level, raw)
	if err != nil {
		// Worker 同样解析不了这份程序。
		return fmt.Errorf("%s: %w", findBadKey(sources, err), err)
	}
	// 类型的登记方式与 Worker 执行 Program 时相同。
	registry := wflang.DefaultRegistry()
	if err := registry.BindDescriptorsAt(level, program.Types); err != nil {
		return err
	}
	if err := boundtypes.BindChecks(registry); err != nil {
		return err
	}
	executor := wlruntime.NewExecutor(context.Background(), wlruntime.NewScope(), registry, registry.PackageNames(), wlruntime.Budget{})
	executor.SetLevel(level)
	// Worker 把 time.Time 与 workflow 包的类型绑定成宿主类型，这里用空类型占位。
	bound := map[string]bool{}
	bindHostTypes := func(typeName string) error {
		for _, name := range splitTypeName(typeName) {
			isHost := name == "time.Time" || strings.HasPrefix(name, "workflow.") && !slices.Contains(unnamedHostTypes, name)
			if isHost && !bound[name] {
				bound[name] = true
				if err := registry.BindType(name, reflect.TypeFor[struct{}](), wflang.BindOptions{}); err != nil {
					return err
				}
			}
		}
		return nil
	}
	packages := registry.PackageNames()
	described := map[string]bool{}
	for _, descriptor := range workflow.Program.Types {
		described[descriptor.LanguageName] = true
	}
	// ctx 与 input 由 Worker 绑定。
	declared := map[string]bool{"ctx": true, "input": true, workflow.Program.Entry.InputVar: true}
	walkNodes(reflect.ValueOf(program.Body), func(node any) {
		switch x := node.(type) {
		case *wlast.FuncLit:
			for _, param := range x.Params {
				declared[param.Name] = true
			}
		case *wlast.Let:
			for _, binding := range x.Bindings {
				declared[binding.Name] = true
			}
			if x.Destructure != nil {
				for _, name := range x.Destructure.Names {
					declared[name] = true
				}
			}
		case *wlast.Foreach:
			declared[x.As], declared[x.Index] = true, true
		case *wlast.Fori:
			declared[x.Var] = true
		case *wlast.SelectStmt:
			for _, arm := range x.Cases {
				declared[arm.BindVal], declared[arm.BindOK] = true, true
			}
		}
	})

	var failure error
	fail := func(name, reason string) {
		if failure == nil {
			failure = fmt.Errorf("%s: %s", findName(sources, name), reason)
		}
	}
	checkType := func(typeName string) {
		for _, name := range splitTypeName(typeName) {
			if !described[name] && !isHostName(name) && !isBuiltinType(name) {
				fail(name, undescribedType(name))
			}
		}
	}
	// checkContained 拒绝放进容器、指针或闭包签名的 unnamedHostTypes。
	checkContained := func(typeName string) {
		for _, name := range splitTypeName(typeName) {
			if slices.Contains(unnamedHostTypes, name) {
				fail(name, fmt.Sprintf("%s 不能作闭包或函数的参数、返回值，也不能放进 slice、map 或指针：让闭包直接捕获外层的变量", name))
			}
		}
	}
	// checkEmpty 检查空容器的类型。元素类型没有描述也能运行：元素造不出来时容器一直是空的。具名函数类型的值能由
	// 闭包得到，追加时才失败，仍然拒绝。
	checkEmpty := func(typeName string) {
		if slices.ContainsFunc(splitTypeName(typeName), func(name string) bool { return !described[name] && mayBeFunc(checked, name) }) {
			checkType(typeName)
		}
	}
	// create 让运行时把类型造一次。
	create := func(typeName string, expr wlast.Node) {
		_, zero := expr.(*wlast.Zero)
		if zero && (strings.HasPrefix(typeName, "array<") || strings.HasPrefix(typeName, "map<")) {
			checkEmpty(typeName)
		} else {
			checkType(typeName)
		}
		if typeName != strings.Join(splitTypeName(typeName), "") {
			checkContained(typeName)
		}
		if failure != nil {
			return
		}
		if err := bindHostTypes(typeName); err != nil {
			failure = err
			return
		}
		if _, err := executor.Eval(expr); err != nil {
			if elem, isPointer := strings.CutPrefix(typeName, "*"); isPointer {
				failure = fmt.Errorf("%s: Workflow 程序不能声明这个指针变量（%s）：改用值，或指向自己结构体的指针", findPointer(sources, elem), typeName)
				return
			}
			if slices.Contains(unnamedHostTypes, typeName) {
				fail(typeName, fmt.Sprintf("Workflow 程序不能先声明再赋值 %s：声明时直接赋值，例如 wg := workflow.NewWaitGroup(ctx)", typeName))
				return
			}
			name := typeName
			if names := splitTypeName(typeName); len(names) > 0 {
				name = names[len(names)-1]
			}
			fail(name, fmt.Sprintf("Workflow 程序不能创建 %s：map 的键用字符串或整数类型，值用基础类型、slice 或自己的结构体（%v）", typeName, err))
		}
	}
	checkVar := func(name string) {
		if root, _, _ := strings.Cut(name, "."); !declared[root] {
			fail(root, undeclaredName(root))
		}
	}
	walkNodes(reflect.ValueOf(program.Body), func(node any) {
		switch x := node.(type) {
		case *wlast.Zero:
			create(x.TypeName, x)
		case *wlast.StructLit:
			create(x.TypeName, &wlast.StructLit{TypeName: x.TypeName})
		case *wlast.MapLit:
			create("map<"+x.KeyType+","+x.ValType+">", &wlast.MapLit{KeyType: x.KeyType, ValType: x.ValType})
		case *wlast.Array:
			if len(x.Items) == 0 {
				checkEmpty(x.Elem)
			} else {
				checkType(x.Elem)
			}
			checkContained(x.Elem)
		case *wlast.Call:
			if x.Op != "ptr.new" && x.Op != "arr.make" || len(x.Args) == 0 {
				return
			}
			literal, ok := x.Args[0].(*wlast.Literal)
			if !ok {
				return
			}
			name, _ := literal.Value.Go().(string)
			call := &wlast.Call{Op: x.Op, Args: []wlast.Node{literal}}
			if x.Op == "arr.make" {
				checkContained(name)
				call.Args = append(call.Args, &wlast.Literal{Value: wltypes.NewValue(wltypes.TInt64, int64(1))})
			} else if name == "time.Time" {
				fail(name, "Workflow 里不能用 new(time.Time)：指向 time.Time 的指针没有方法；用 var t time.Time")
			}
			create(name, call)
		case *wlast.FuncLit:
			var signature []string
			for _, param := range x.Params {
				signature = append(signature, param.Type)
			}
			for _, typeName := range append(signature, x.Returns...) {
				checkContained(typeName)
				checkType(typeName)
				// 函数类型整体登记；指针形参接收实参或 nil，不造零值。
				if len(splitTypeName(typeName)) > 0 && !strings.HasPrefix(typeName, "*") {
					create(typeName, &wlast.Zero{TypeName: typeName})
				}
			}
		case *wlast.Var:
			checkVar(x.Name)
		case *wlast.Set:
			checkVar(x.Name)
		case *wlast.Out:
			checkVar(x.Name)
		case *wlast.Pkg:
			// 按目录生成时，内置数值类型与声明类型的宿主包写成完整的 import 路径；不带目录时没有绑定，只剩包名。
			if packages[x.Name] == nil && !isHostName(x.Name) && !strings.Contains(x.Name, "/") {
				fail(x.Name, fmt.Sprintf("Workflow 程序里没有包 %s：GenerateFromSource 要在 Options.Dir 里给出包目录", x.Name))
			}
		case *wlast.Symbol:
			// 带 "/" 的是内置数值类型与声明类型的宿主函数。
			if _, ok := workflow.Activities[x.Name]; !ok && !isHostName(x.Name) && !strings.Contains(x.Name, "/") {
				fail(x.Name, undeclaredName(x.Name))
			}
		}
	})
	return failure
}

// unnamedHostTypes 是 Worker 创建值时不按这个名字标类型的 SDK 类型：闭包形参与容器元素核对类型名，对不上。
var unnamedHostTypes = []string{"workflow.Selector", "workflow.SideEffectFuture", "workflow.WaitGroup"}

// mayBeFunc 判断程序里的类型名 name 是否可能是函数类型：在入口包与它导入的包里找不到时按可能处理。
func mayBeFunc(checked *gotypes.Package, name string) bool {
	if isBuiltinType(name) || isHostName(name) {
		return false
	}
	qualifier, typeName, qualified := strings.Cut(name, ".")
	if !qualified || checked == nil {
		return true
	}
	for _, pkg := range append([]*gotypes.Package{checked}, checked.Imports()...) {
		if pkg.Name() != qualifier {
			continue
		}
		if object, ok := pkg.Scope().Lookup(typeName).(*gotypes.TypeName); ok {
			_, isFunc := object.Type().Underlying().(*gotypes.Signature)
			return isFunc
		}
	}
	return true
}

// undescribedType 返回类型 name 没有描述符时的错误文本。
func undescribedType(name string) string {
	if name == "Context" || strings.HasSuffix(name, ".Context") {
		return fmt.Sprintf("Workflow 里不能用名为 Context 的类型 %s：Workflow 程序把它当作 context；改一个类型名", name)
	}
	return fmt.Sprintf("Workflow 程序里没有类型 %s 的描述：具名的函数类型改成直接写 func(...)，点导入的包改成按包名导入", name)
}

// splitTypeName 拆出容器类型 array<T>、map<K,V> 与指针里的类型名；函数类型不拆，返回空。
func splitTypeName(typeName string) []string {
	if strings.Contains(typeName, "(") {
		return nil
	}
	return strings.FieldsFunc(typeName, func(r rune) bool { return strings.ContainsRune("*<>,", r) })
}

// isBuiltinType 判断不带包名的类型名是否是内建类型。本包里没有描述符的类型在闭包签名里也不带包名（Fn、Context）。
func isBuiltinType(name string) bool {
	return gotypes.Universe.Lookup(name) != nil || slices.Contains([]string{"array", "map", "tuple", "null", wltypes.TBoolean, wltypes.TJSON}, name)
}

// undeclaredName 返回程序里没有变量或符号 name 时的错误文本。
func undeclaredName(name string) string {
	return fmt.Sprintf("Workflow 程序里没有 %s：其他包的变量读不到，函数不能作为值使用，点导入的包改成按包名导入", name)
}

// isHostName 判断带包名的 name 是否属于 Worker 绑定的宿主包。
func isHostName(name string) bool {
	qualifier, _, _ := strings.Cut(name, ".")
	return slices.ContainsFunc(hostPackages, func(host string) bool { return path.Base(host) == qualifier })
}

// walkNodes 访问 WLang 语法树里的每个节点。
func walkNodes(value reflect.Value, visit func(node any)) {
	switch value.Kind() {
	case reflect.Interface:
		walkNodes(value.Elem(), visit)
	case reflect.Pointer:
		if !value.IsNil() {
			visit(value.Interface())
			walkNodes(value.Elem(), visit)
		}
	case reflect.Slice:
		for i := range value.Len() {
			walkNodes(value.Index(i), visit)
		}
	case reflect.Struct:
		if value.Type() == reflect.TypeFor[wltypes.Value]() {
			return
		}
		for i := range value.NumField() {
			walkNodes(value.Field(i), visit)
		}
	}
}

// findBadKey 返回解析错误 err 指的 map 键类型第一次写出的位置；是别的错误时返回入口文件名。
func findBadKey(sources workflowSources, err error) string {
	key := badKeyPattern.FindStringSubmatch(err.Error())
	return findNode(sources, func(node ast.Node) (found, descend bool) {
		m, ok := node.(*ast.MapType)
		if !ok || key == nil {
			return false, true
		}
		name := exprString(m.Key)
		return name == key[1] || name == "bool" && key[1] == wltypes.TBoolean, true
	})
}

var badKeyPattern = regexp.MustCompile(`map key type "([^"]+)"`)

// findName 返回 name 在参与翻译的函数里第一次出现的位置。由推断得来、源码里没有写出时返回入口文件名。
func findName(sources workflowSources, name string) string {
	last := name[strings.LastIndex(name, ".")+1:]
	return findNode(sources, func(node ast.Node) (found, descend bool) {
		switch x := node.(type) {
		case *ast.SelectorExpr:
			if isHostName(exprString(x)) {
				return exprString(x) == name, false
			}
		case *ast.Ident:
			return x.Name == last, true
		}
		return false, true
	})
}

// findPointer 返回指针类型 *elem 第一次写出的位置，elem 是程序里的类型名（int 在 wflang/v1 是 int64）。
func findPointer(sources workflowSources, elem string) string {
	return findNode(sources, func(node ast.Node) (found, descend bool) {
		star, ok := node.(*ast.StarExpr)
		if !ok {
			return false, true
		}
		switch x := star.X.(type) {
		case *ast.ArrayType:
			return strings.HasPrefix(elem, "array<"), true
		case *ast.MapType:
			return strings.HasPrefix(elem, "map<"), true
		case *ast.Ident:
			return x.Name == elem || elem == wltypes.TBoolean && x.Name == "bool" || elem == wltypes.TInt64 && x.Name == "int", true
		}
		return exprString(star.X) == elem, true
	})
}

// findNode 返回参与翻译的函数里第一个符合 match 的节点的位置；没有时返回入口文件名。
func findNode(sources workflowSources, match func(ast.Node) (found, descend bool)) string {
	for _, fn := range sources.funcs {
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, fn.file, sources.files[fn.file], parser.SkipObjectResolution)
		if err != nil {
			continue
		}
		var found token.Pos
		for _, declaration := range file.Decls {
			decl, ok := declaration.(*ast.FuncDecl)
			if !ok || funcKey(decl) != fn.key {
				continue
			}
			ast.Inspect(decl, func(node ast.Node) bool {
				if node == nil || found.IsValid() {
					return false
				}
				matched, descend := match(node)
				if matched {
					found = node.Pos()
				}
				return descend && !matched
			})
		}
		if found.IsValid() {
			return fset.Position(found).String()
		}
	}
	return sources.funcs[0].file
}
