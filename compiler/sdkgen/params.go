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
		shape := shapeObject
		// 本包直接声明的结构体不用再读源码。
		if ident, ok := param.Expr.(*ast.Ident); !ok || !contract.Structs[ident.Name] {
			shape = types.shape(contract.PkgDir, contract.Imports, param.Expr, false, 0)
		}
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
	external map[string]string              // 模块外的 import path → 目录
}

type typeDecl struct {
	spec *ast.TypeSpec
	file *ast.File
}

// shape 沿具名类型与别名找到 expr 的实际类型。dir 与 imports 属于写着 expr 的文件；named 表示已经经过了具名
// 类型，这时 map 不再是 map[string]any 本身。
func (l *typeLookup) shape(dir string, imports map[string]string, expr ast.Expr, named bool, depth int) paramShape {
	if depth > 20 {
		return shapeUnknown
	}
	follow := func(dir, name string) (paramShape, bool) {
		decl, ok := l.types(dir)[name]
		if !ok || decl.spec.TypeParams != nil {
			return shapeUnknown, ok
		}
		var declImports map[string]string
		if len(typeRoots(decl.spec.Type)) > 0 {
			declImports = fileImportAliases(decl.file, dir)
		}
		return l.shape(dir, declImports, decl.spec.Type, named || !decl.spec.Assign.IsValid(), depth+1), true
	}
	switch x := expr.(type) {
	case *ast.ParenExpr:
		return l.shape(dir, imports, x.X, named, depth)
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
		if shape, found := follow(dir, x.Name); found {
			return shape
		}
		if isPredeclaredTypeName(x.Name) {
			return shapeValue
		}
	case *ast.SelectorExpr:
		root, ok := x.X.(*ast.Ident)
		if !ok || imports[root.Name] == "" {
			return shapeUnknown
		}
		path := imports[root.Name]
		target, ok := l.module.dirForImport(path)
		if !ok {
			// 模块外的包要问一次 go 命令。
			if target, ok = l.external[path]; !ok {
				target = externalPackageDirs(dir, []string{path})[path]
				l.external[path] = target
			}
		}
		if target != "" {
			shape, _ := follow(target, x.Sel.Name)
			return shape
		}
	}
	return shapeUnknown
}

func (l *typeLookup) types(dir string) map[string]typeDecl {
	if decls, ok := l.packages[dir]; ok {
		return decls
	}
	decls := map[string]typeDecl{}
	l.packages[dir] = decls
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
