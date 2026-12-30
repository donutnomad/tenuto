package sdkgen

import (
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// activityParam 是 Activity 在 ctx 之后的一个参数。
type activityParam struct {
	Name string // 源码里的参数名，也是 Args 结构体的 JSON 字段名；没有名字时为空
	Type string // 类型的源码文本
	Expr ast.Expr
	Pos  string // file:line
}

// field 是参数在 Args 结构体里的字段名：参数名首字母大写。
func (p activityParam) field() string {
	first, size := utf8.DecodeRuneInString(p.Name)
	return string(unicode.ToUpper(first)) + p.Name[size:]
}

// activityParams 取签名里 ctx 之后的参数。
func activityParams(fset *token.FileSet, src []byte, fields *ast.FieldList) []activityParam {
	var out []activityParam
	for _, field := range fields.List {
		param := activityParam{Type: sourceOf(fset, src, field.Type), Expr: field.Type}
		position := fset.Position(field.Pos())
		param.Pos = fmt.Sprintf("%s:%d", position.Filename, position.Line)
		if len(field.Names) == 0 {
			out = append(out, param)
		}
		for _, name := range field.Names {
			param.Name = name.Name
			out = append(out, param)
		}
	}
	return out[1:]
}

// resolveInput 决定契约的输入形态。唯一参数是 struct 或 map[string]any 时它就是输入；其他情况输入是生成的
// <X>Args 结构体，X 是桥名去掉 Call。
func resolveInput(contract *Contract, types *typeLookup) error {
	subject := fmt.Sprintf("%s type=%q", contract.annotationName(), contract.Type)
	for _, param := range contract.Args {
		switch param.Expr.(type) {
		case *ast.Ellipsis:
			return fmt.Errorf("%s: %s 的参数 %s 是可变参数；改成切片类型 []T", param.Pos, subject, paramLabel(param))
		case *ast.StarExpr:
			return pointerParamError(subject, param)
		}
	}
	if len(contract.Args) == 1 {
		param := contract.Args[0]
		shape := types.shape(typeRef{contract.PkgDir, contract.Imports, param.Expr}, false, 0)
		switch shape {
		case shapePointer:
			return pointerParamError(subject, param)
		case shapeUnknown:
			// 查不到类型声明时按类型写法判断。
			if err := requireObjectType(*contract, "输入", param.Type, param.Expr); err != nil {
				return err
			}
		}
		if shape != shapeValue {
			contract.Input, contract.InputExpr, contract.Args = param.Type, param.Expr, nil
			return nil
		}
	}
	for i, param := range contract.Args {
		if param.Name == "" || param.Name == "_" {
			return fmt.Errorf("%s: %s 有没有名字或名为 _ 的参数；参数名是 JSON 字段名，给每个参数命名", param.Pos, subject)
		}
		if !token.IsExported(param.field()) {
			return fmt.Errorf("%s: %s 的参数名 %s 首字母不能大写，生成不出导出字段；改成以字母开头的名字", param.Pos, subject, param.Name)
		}
		for _, previous := range contract.Args[:i] {
			if strings.EqualFold(previous.Name, param.Name) {
				return fmt.Errorf("%s: %s 的参数名 %s 与 %s 只差大小写，字段名冲突；改其中一个参数名", param.Pos, subject, previous.Name, param.Name)
			}
		}
		if reason := types.unsupported(typeRef{contract.PkgDir, contract.Imports, param.Expr}, false, 0); reason != "" {
			return fmt.Errorf("%s: %s 的参数 %s 的类型 %s 不支持：%s", param.Pos, subject, param.Name, param.Type, reason)
		}
	}
	contract.ArgsName = strings.TrimPrefix(contract.CallName, "Call") + "Args"
	contract.Input, contract.InputExpr = contract.ArgsName, ast.NewIdent(contract.ArgsName)
	return nil
}

// paramLabel 是错误信息里对参数的称呼：参数名，没有名字时写类型。
func paramLabel(param activityParam) string {
	if param.Name == "" {
		return param.Type
	}
	return param.Name
}

func pointerParamError(subject string, param activityParam) error {
	return fmt.Errorf("%s: %s 的参数 %s 是指针类型 %s；改成值类型", param.Pos, subject, paramLabel(param), param.Type)
}

type paramShape int

const (
	shapeUnknown paramShape = iota // 查不到类型声明
	shapeObject                    // struct 或 map[string]any
	shapePointer
	shapeValue // 其他类型
)

// typeLookup 按源码查类型声明，一次 scanContracts 内缓存读过的包。
type typeLookup struct {
	module   moduleInfo
	packages map[string]map[string]typeDecl // 目录 → 类型名 → 声明
	codecs   map[string]map[string][]string // 目录 → 类型名 → 它声明的 JSON 与文本编码方法
	external map[string]string              // 模块外的 import path → 目录
}

type typeDecl struct {
	spec *ast.TypeSpec
	file *ast.File
}

// typeRef 是写在 dir 里某个文件中的类型表达式，imports 是那个文件的导入名 → import path。
type typeRef struct {
	dir     string
	imports map[string]string
	expr    ast.Expr
}

// declaration 返回 ref 这个类型名的声明与它所在的目录；ref 不是类型名或查不到声明时 ok 为 false。
func (l *typeLookup) declaration(ref typeRef) (decl typeDecl, dir string, ok bool) {
	switch x := ref.expr.(type) {
	case *ast.Ident:
		decl, ok = l.types(ref.dir)[x.Name]
		return decl, ref.dir, ok
	case *ast.SelectorExpr:
		root, isName := x.X.(*ast.Ident)
		if !isName || ref.imports[root.Name] == "" {
			return typeDecl{}, "", false
		}
		path := ref.imports[root.Name]
		dir, ok = l.module.dirForImport(path)
		if !ok {
			// 模块外的包要问一次 go 命令。
			if dir, ok = l.external[path]; !ok {
				dir = externalPackageDirs(ref.dir, []string{path})[path]
				l.external[path] = dir
			}
		}
		if dir != "" {
			decl, ok = l.types(dir)[x.Sel.Name]
			return decl, dir, ok
		}
	}
	return typeDecl{}, "", false
}

// definition 是类型声明右边的类型表达式。
func (d typeDecl) definition(dir string) typeRef {
	ref := typeRef{dir: dir, expr: d.spec.Type}
	if len(typeRoots(d.spec.Type)) > 0 {
		ref.imports = fileImportAliases(d.file, dir)
	}
	return ref
}

// shape 沿具名类型与别名找到 ref 的实际类型。named 表示已经经过了具名类型，这时 map 不再是 map[string]any 本身。
func (l *typeLookup) shape(ref typeRef, named bool, depth int) paramShape {
	if depth > maxTypeDepth {
		return shapeUnknown
	}
	if decl, dir, ok := l.declaration(ref); ok {
		if decl.spec.TypeParams != nil {
			return shapeUnknown
		}
		// 自带编码的类型写出来的不一定是 JSON object，单个参数也包进 Args。
		if l.codecSet(ref) != 0 && !l.isTimeTime(l.unalias(ref, 0)) {
			return shapeValue
		}
		return l.shape(decl.definition(dir), named || !decl.spec.Assign.IsValid(), depth+1)
	}
	switch x := ref.expr.(type) {
	case *ast.ParenExpr:
		return l.shape(typeRef{ref.dir, ref.imports, x.X}, named, depth)
	case *ast.StarExpr:
		return shapePointer
	case *ast.StructType:
		// 签名里直接写的匿名结构体按类型写法判断。
		if depth > 0 {
			return shapeObject
		}
	case *ast.MapType:
		value := x.Value
		if empty, ok := value.(*ast.InterfaceType); ok && len(empty.Methods.List) == 0 {
			value = ast.NewIdent("any")
		}
		if !named && isStringAnyMap(&ast.MapType{Key: x.Key, Value: value}) {
			return shapeObject
		}
		return shapeValue
	case *ast.ArrayType, *ast.InterfaceType, *ast.FuncType, *ast.ChanType:
		return shapeValue
	case *ast.Ident:
		if isPredeclaredTypeName(x.Name) {
			return shapeValue
		}
	}
	return shapeUnknown
}

const maxTypeDepth = 20

// unsupported 说明 ref 为什么不能作 Args 的字段，可以时返回空串。规则与 Worker 登记时 activity.ContractOf 对 Go 类型的
// 检查相同，在生成时报出，不等到 Worker 启动。结构体的字段与单个结构体输入一样，由 Workflow 的生成与登记检查。
// defined 表示 ref 是一个新具名类型的定义：type B C 不继承 C 的方法，C 自带的编码与 B 无关。
func (l *typeLookup) unsupported(ref typeRef, defined bool, depth int) string {
	if depth > maxTypeDepth {
		return ""
	}
	if decl, dir, ok := l.declaration(ref); ok {
		// 自带编码的类型与有方法的接口在 Workflow 里是原样传递的 json 值。error 与接收 context 的接口由翻译器拒绝。
		if l.codecSet(ref) != 0 {
			if l.isTimeTime(l.unalias(ref, 0)) {
				return "它自带 JSON 或文本编码；改成 string、int64 等类型，在 Activity 里转换"
			}
			return ""
		}
		if iface, isInterface := decl.spec.Type.(*ast.InterfaceType); isInterface && len(iface.Methods.List) > 0 {
			return ""
		}
		return l.unsupported(decl.definition(dir), defined || !decl.spec.Assign.IsValid(), depth+1)
	}
	part := func(expr ast.Expr) typeRef { return typeRef{ref.dir, ref.imports, expr} }
	switch x := ref.expr.(type) {
	case *ast.ParenExpr:
		return l.unsupported(part(x.X), defined, depth)
	case *ast.StarExpr:
		return l.unsupported(part(x.X), false, depth)
	case *ast.ArrayType:
		if elem := l.basicName(part(x.Elt), 0); x.Len == nil && (elem == "byte" || elem == "uint8") {
			return "[]byte 不能放进 JSON 载荷；改成 string，例如 base64 文本"
		}
		return l.unsupported(part(x.Elt), false, depth)
	case *ast.MapType:
		if l.basicName(part(x.Key), 0) != "string" {
			return "map 的键必须是 string"
		}
		return l.unsupported(part(x.Value), false, depth)
	case *ast.InterfaceType:
		if len(x.Methods.List) > 0 {
			return "匿名的有方法的接口不能从 JSON 还原；给接口起名字，或改成具体类型"
		}
	case *ast.FuncType, *ast.ChanType:
		return "函数与 channel 不能放进 JSON 载荷"
	case *ast.Ident:
		switch x.Name {
		case "error":
			return "error 不能从 JSON 还原；改成 string，传 err.Error()"
		case "uint", "uintptr":
			return "它的宽度取决于平台；改成 uint64 或 int64"
		case "complex64", "complex128":
			return "复数不能放进 JSON 载荷"
		}
	}
	return ""
}

// isTimeTime 报告 ref 写的是不是标准库的 time.Time。
func (l *typeLookup) isTimeTime(ref typeRef) bool {
	selector, ok := ref.expr.(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != "Time" {
		return false
	}
	root, ok := selector.X.(*ast.Ident)
	return ok && ref.imports[root.Name] == "time"
}

// basicName 沿具名类型找到 ref 的预声明类型名；底层不是预声明类型时返回空串。
func (l *typeLookup) basicName(ref typeRef, depth int) string {
	if decl, dir, ok := l.declaration(ref); ok && depth <= maxTypeDepth {
		return l.basicName(decl.definition(dir), depth+1)
	}
	if ident, ok := ref.expr.(*ast.Ident); ok && isPredeclaredTypeName(ident.Name) {
		return ident.Name
	}
	return ""
}

func (l *typeLookup) types(dir string) map[string]typeDecl {
	if decls, ok := l.packages[dir]; ok {
		return decls
	}
	decls := map[string]typeDecl{}
	codecs := map[string][]string{}
	l.packages[dir], l.codecs[dir] = decls, codecs
	entries, err := os.ReadDir(dir)
	if err != nil {
		return decls
	}
	fset := token.NewFileSet()
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || IsGeneratedFileName(name) {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, parser.SkipObjectResolution)
		if err != nil {
			continue
		}
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv != nil {
				if receiver, ok := derefExpr(fn.Recv.List[0].Type).(*ast.Ident); ok && codecOf(fn.Name.Name) != 0 {
					codecs[receiver.Name] = append(codecs[receiver.Name], fn.Name.Name)
				}
			}
			if gen, ok := decl.(*ast.GenDecl); ok && gen.Tok == token.TYPE {
				for _, spec := range gen.Specs {
					typeSpec := spec.(*ast.TypeSpec)
					decls[typeSpec.Name.Name] = typeDecl{spec: typeSpec, file: file}
				}
			}
		}
	}
	return decls
}

// renderArgs 渲染 Args 结构体；types 是各参数类型在生成文件里的写法。
func renderArgs(contract Contract, types []string) string {
	source := "type " + contract.ArgsName + " struct{}\n"
	if len(contract.Args) > 0 {
		source = "type " + contract.ArgsName + " struct {\n"
		for i, param := range contract.Args {
			source += param.field() + " " + types[i] + " `json:" + strconv.Quote(param.Name) + "`\n"
		}
		source += "}\n"
	}
	formatted, err := format.Source([]byte(source))
	if err != nil {
		return "\n" + source
	}
	return "\n" + string(formatted)
}

// signatureNames 是桥函数签名里的参数名：与桥体用到的名字（局部变量、导入名、被调用的符号、输出类型里的
// 标识符）相同的参数在签名里改名，JSON 字段名不变。
func signatureNames(contract Contract, imported []string) []string {
	taken := map[string]bool{"nil": true, "error": true, "receiver": true, contract.CallName: true, contract.ArgsName: true, contract.MarkerName: true}
	for _, name := range slices.Concat(bridgeLocalNames, imported) {
		taken[name] = true
	}
	if contract.OutputExpr != nil {
		ast.Inspect(contract.OutputExpr, func(node ast.Node) bool {
			if ident, ok := node.(*ast.Ident); ok {
				taken[ident.Name] = true
			}
			return true
		})
	}
	own := map[string]bool{}
	for _, param := range contract.Args {
		own[param.Name] = true
	}
	names := make([]string, len(contract.Args))
	for i, param := range contract.Args {
		name := param.Name
		if taken[name] {
			for n := 2; taken[name] || own[name]; n++ {
				name = param.Name + strconv.Itoa(n)
			}
			taken[name] = true
		}
		names[i] = name
	}
	return names
}

// derefExpr 去掉类型表达式外面的指针。
func derefExpr(expr ast.Expr) ast.Expr {
	if star, ok := expr.(*ast.StarExpr); ok {
		return star.X
	}
	return expr
}
