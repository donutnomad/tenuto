package sdkgen

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	gotypes "go/types"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	"golang.org/x/tools/go/packages"
)

// Contract 是源码里一条 `@Activity` 注解解析出的 activity 契约。
//
// 本地实现用实现函数本身作稳定 marker（Symbol = pkg.Charge）；remote 契约与结构体方法用生成器
// 产出的标记函数（Symbol = pkg.ChargeRemoteActivity、pkg.ChargeActivityMarker）。它们的 Type/Queue
// 完全来自注解，不再从函数名猜测。
type Contract struct {
	PkgDir     string // 契约所在包目录（绝对路径）
	PkgName    string // Go 包名
	ImportPath string // 模块内 import path
	Type       string // 注解 type，如 payments.charge
	Queue      string // 注解 queue；空表示定义不声明队列，由 Server 按 Worker 的登记选路
	Remote     bool   // @RemoteActivity：契约是命名函数类型，实现在别的进程
	Input      string // 输入类型的源码文本（契约包内的写法，如 ChargeInput）
	Output     string // 输出类型的源码文本
	// InputExpr/OutputExpr 是同一类型的 AST，跨包重写时用于按 import 别名重新限定。
	InputExpr  ast.Expr
	OutputExpr ast.Expr
	// Imports 是契约文件里的 import 别名 → path，跨包限定类型时用。
	Imports map[string]string
	// Structs 是契约包里声明的结构体类型名，用于核对输入输出是 JSON object。
	Structs    map[string]bool
	CallName   string // 生成的桥名，如 CallCharge；子 Workflow 桥如 ExecuteTransferChild
	MarkerName string // 稳定 marker 名：实现函数名、remote 契约的 <Type>Activity 或方法的 <X>ActivityMarker 标记函数；子 Workflow 桥为空
	Pos        string // file:line
	// Receiver、Method 是实现为方法时的结构体名与方法名，普通函数为空；PointerReceiver 表示接收者是指针。
	Receiver        string
	Method          string
	PointerReceiver bool
	// Qualifier 是调用处引用契约包用的 import 别名，同包时为空；只在重写结果里设置。
	Qualifier string
	// BindName 是绑定参数的桥名，如 FuncCharge；包里已声明同名标识符时为空，BindWarning 说明原因。子 Workflow 桥没有。
	BindName    string
	BindWarning string
	// Child 表示这是 @Workflow 的子 Workflow 桥：Type 是 Workflow Type，FuncName 是 Workflow 函数名。
	// 调用点改写成 workflow.ExecuteChildWorkflow(ctx, Type, in, opts...).Get(ctx, &out)，不进入 Program 的 activities。
	Child    bool
	FuncName string
	// External 表示契约包在当前模块之外（只读）：桥由那个模块自己生成，这里不写它的文件。
	External bool
}

// annotationName 是声明这个契约的注解名，用在错误信息里。
func (c Contract) annotationName() string {
	if c.Remote {
		return "@RemoteActivity"
	}
	return "@Activity"
}

// implementationKey 是本地实现在包里的名字，与 funcKey 相同：函数名，方法为 "Type.Method"；没有本地实现时为空。
func (c Contract) implementationKey() string {
	switch {
	case c.Remote || c.Child:
		return ""
	case c.Receiver != "":
		return c.Receiver + "." + c.Method
	}
	return c.MarkerName
}

// kindName 是契约在错误信息里的称呼。
func (c Contract) kindName() string {
	if c.Child {
		return "子 Workflow"
	}
	return "activity"
}

// markerExpr 是 marker 在 Go 源码里的写法：同包裸标识符，跨包带 import 别名。
func (c Contract) markerExpr(qualifier string) string {
	if qualifier == "" {
		return c.MarkerName
	}
	return qualifier + "." + c.MarkerName
}

// moduleInfo 描述当前仓库的模块根与 import path 前缀。
type moduleInfo struct {
	Root string
	Path string
}

// findModule 从 dir 向上找到 go.mod。
func findModule(dir string) (moduleInfo, error) {
	current, err := filepath.Abs(dir)
	if err != nil {
		return moduleInfo{}, err
	}
	for {
		data, err := os.ReadFile(filepath.Join(current, "go.mod"))
		if err == nil {
			for _, line := range strings.Split(string(data), "\n") {
				line = strings.TrimSpace(line)
				if rest, ok := strings.CutPrefix(line, "module "); ok {
					return moduleInfo{Root: current, Path: strings.TrimSpace(rest)}, nil
				}
			}
			return moduleInfo{}, fmt.Errorf("%s/go.mod 缺少 module 声明", current)
		}
		parent := filepath.Dir(current)
		if parent == current {
			return moduleInfo{}, fmt.Errorf("%s 之上找不到 go.mod", dir)
		}
		current = parent
	}
}

// dirForImport 把模块内 import path 映射到仓库目录。
func (m moduleInfo) dirForImport(importPath string) (string, bool) {
	if importPath == m.Path {
		return m.Root, true
	}
	rest, ok := strings.CutPrefix(importPath, m.Path+"/")
	if !ok {
		return "", false
	}
	return filepath.Join(m.Root, filepath.FromSlash(rest)), true
}

// importForDir 把仓库目录映射到模块内 import path。
func (m moduleInfo) importForDir(dir string) (string, bool) {
	absolute, err := filepath.Abs(dir)
	if err != nil {
		return "", false
	}
	rel, err := filepath.Rel(m.Root, absolute)
	if err != nil || strings.HasPrefix(rel, "..") {
		return "", false
	}
	if rel == "." {
		return m.Path, true
	}
	return m.Path + "/" + filepath.ToSlash(rel), true
}

// IsGeneratedSource 判断文件是否由代码生成器产出。生成的桥文件不参与注解扫描：
// 否则二次运行会把生成物当输入，形成自循环。
func IsGeneratedSource(src []byte) bool {
	for _, line := range strings.Split(string(src), "\n") {
		if strings.HasPrefix(line, "package ") {
			return false
		}
		if strings.HasPrefix(line, "// Code generated ") && strings.Contains(line, "DO NOT EDIT") {
			return true
		}
	}
	return false
}

// scanContracts 扫描目录里所有非生成、非测试 Go 文件的 @Activity 注解。
// 返回值第二项是该目录参与扫描的源文件，供 CLI 的 watch 使用。
func scanContracts(dir string, module moduleInfo) ([]Contract, []string, error) {
	absolute, err := filepath.Abs(dir)
	if err != nil {
		return nil, nil, err
	}
	entries, err := os.ReadDir(absolute)
	if err != nil {
		return nil, nil, err
	}
	importPath, _ := module.importForDir(absolute)
	fset := token.NewFileSet()
	structs := map[string]bool{}
	var contracts []Contract
	var sources []string
	types := map[string]string{}
	callNames := map[string]string{}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || strings.HasPrefix(name, "zz_") {
			continue
		}
		filename := filepath.Join(absolute, name)
		src, err := os.ReadFile(filename)
		if err != nil {
			return nil, nil, err
		}
		if IsGeneratedSource(src) {
			continue
		}
		file, err := parser.ParseFile(fset, filename, src, parser.ParseComments)
		if err != nil {
			return nil, nil, err
		}
		sources = append(sources, filename)
		for name := range fileStructs(file) {
			structs[name] = true
		}
		found, err := fileContracts(fset, file, src, absolute, file.Name.Name, importPath, structs)
		if err != nil {
			return nil, nil, err
		}
		for _, contract := range found {
			if previous, exists := types[contract.Type]; exists {
				return nil, nil, fmt.Errorf("%s: %s type=%q 重复声明（另一处在 %s）", contract.Pos, contract.annotationName(), contract.Type, previous)
			}
			types[contract.Type] = contract.Pos
			if previous, exists := callNames[contract.CallName]; exists {
				return nil, nil, fmt.Errorf("%s: 生成的桥名 %s 与 %s 冲突", contract.Pos, contract.CallName, previous)
			}
			callNames[contract.CallName] = contract.Pos
			contracts = append(contracts, contract)
		}
	}
	for _, contract := range contracts {
		if err := requireObjectType(contract, "输入", contract.Input, contract.InputExpr); err != nil {
			return nil, nil, err
		}
		if err := requireObjectType(contract, "输出", contract.Output, contract.OutputExpr); err != nil {
			return nil, nil, err
		}
	}
	sort.Slice(contracts, func(i, j int) bool { return contracts[i].CallName < contracts[j].CallName })
	if err := nameBinds(absolute, contracts); err != nil {
		return nil, nil, err
	}
	return contracts, sources, nil
}

// nameBinds 给每个契约取绑定参数的桥名 FuncXxx。包里已经声明了同名的包级标识符时不生成这个桥：调用方引用的
// 是用户自己的声明，按普通 Go 处理。
func nameBinds(dir string, contracts []Contract) error {
	if len(contracts) == 0 {
		return nil
	}
	declared, err := packageTopLevelNames(dir)
	if err != nil {
		return err
	}
	registers := map[string]Contract{}
	for i, contract := range contracts {
		if contract.Receiver != "" {
			register := registerMethodsName(contract.Receiver)
			for _, name := range []string{contract.MarkerName, register} {
				if pos, exists := declared[name]; exists {
					return fmt.Errorf("%s: 要为方法 %s 生成的函数 %s 与 %s 的声明同名；给自己的声明改名", contract.Pos, contract.implementationKey(), name, pos)
				}
			}
			if previous, exists := registers[register]; exists && previous.Receiver != contract.Receiver {
				return fmt.Errorf("%s: 类型 %s 与 %s（%s）的登记函数都叫 %s；给其中一个类型改名", contract.Pos, contract.Receiver, previous.Receiver, previous.Pos, register)
			}
			registers[register] = contract
		}
		name := "Func" + strings.TrimPrefix(contract.CallName, "Call")
		if pos, exists := declared[name]; exists {
			contracts[i].BindWarning = fmt.Sprintf("%s: 包里已经声明了 %s（%s），不生成桥 %s；调用 %s 的代码按普通 Go 函数处理，要用生成的桥就把自己的声明改名",
				contract.Pos, name, pos, name, name)
			continue
		}
		contracts[i].BindName = name
	}
	return nil
}

// isStringAnyMap 判断类型表达式是否为 map[string]any。
func isStringAnyMap(expr ast.Expr) bool {
	typed, ok := expr.(*ast.MapType)
	if !ok {
		return false
	}
	key, keyOK := typed.Key.(*ast.Ident)
	value, valueOK := typed.Value.(*ast.Ident)
	return keyOK && key.Name == "string" && valueOK && value.Name == "any"
}

// requireObjectType 要求 Activity 的输入或输出是本包的 struct、其他包的命名类型或 map[string]any。
// Activity 的输入输出在线上是 JSON object；其他包的命名类型由 activity.RegisterActivity 在注册时核对。
func requireObjectType(contract Contract, side, source string, expr ast.Expr) error {
	switch typed := expr.(type) {
	case *ast.Ident:
		if contract.Structs[typed.Name] {
			return nil
		}
	case *ast.SelectorExpr:
		return nil
	}
	if isStringAnyMap(expr) {
		return nil
	}
	return fmt.Errorf("%s: %s type=%q 的%s类型 %s 不是 JSON object；Activity 的输入输出必须是 struct 或 map[string]any，单个值请包进 struct 的字段",
		contract.Pos, contract.annotationName(), contract.Type, side, source)
}

// fileContracts 提取单个文件里的 activity 契约。structs 是该包已收集的结构体定义。
func fileContracts(fset *token.FileSet, file *ast.File, src []byte, pkgDir, pkgName, importPath string, structs map[string]bool) ([]Contract, error) {
	var contracts []Contract
	for _, decl := range file.Decls {
		switch declaration := decl.(type) {
		case *ast.FuncDecl:
			entries, err := declarationAnnotations(fset, declaration.Doc)
			if err != nil {
				return nil, err
			}
			if len(entries) == 0 {
				continue
			}
			if len(entries) > 1 {
				return nil, fmt.Errorf("%s: 一个声明只能带一条 @Activity / @RemoteActivity 注解", entries[1].pos())
			}
			entry := entries[0]
			if entry.Kind == "RemoteActivity" {
				return nil, fmt.Errorf("%s: @RemoteActivity 只能标注命名函数类型（type X func(...)）；有函数体的实现用 @Activity", entry.pos())
			}
			if entry.Kind != "Activity" {
				continue
			}
			annotation, err := toActivityAnnotation(entry)
			if err != nil {
				return nil, err
			}
			params := flattenFieldTypes(declaration.Type.Params)
			results := flattenFieldTypes(declaration.Type.Results)
			if err := validateActivitySignature(annotation.Pos, params, results); err != nil {
				return nil, err
			}
			contract := Contract{
				PkgDir:     pkgDir,
				PkgName:    pkgName,
				ImportPath: importPath,
				Type:       annotation.Type,
				Queue:      annotation.Queue,
				Input:      sourceOf(fset, src, params[1]),
				Output:     sourceOf(fset, src, results[0]),
				InputExpr:  params[1],
				OutputExpr: results[0],
				Imports:    fileImportAliases(file, pkgDir),
				Structs:    structs,
				MarkerName: declaration.Name.Name,
				Pos:        annotation.Pos,
			}
			contract.CallName, err = bridgeCallName(annotation.Type, annotation.Pos)
			if err != nil {
				return nil, err
			}
			if declaration.Recv != nil {
				receiver, pointer := declaration.Recv.List[0].Type, false
				if star, ok := receiver.(*ast.StarExpr); ok {
					receiver, pointer = star.X, true
				}
				named, ok := receiver.(*ast.Ident)
				if !ok {
					return nil, fmt.Errorf("%s: @Activity 方法的接收者必须是本包的非泛型类型 T 或 *T，实际 %s", entry.pos(), exprString(receiver))
				}
				contract.Receiver, contract.Method, contract.PointerReceiver = named.Name, declaration.Name.Name, pointer
				// 标记函数的名字取自 type：方法与结构体改名不改变 Workflow 程序。
				contract.MarkerName = strings.TrimPrefix(contract.CallName, "Call") + "ActivityMarker"
			}
			contracts = append(contracts, contract)
		case *ast.GenDecl:
			if declaration.Tok != token.TYPE {
				continue
			}
			for _, spec := range declaration.Specs {
				typeSpec, ok := spec.(*ast.TypeSpec)
				if !ok {
					continue
				}
				entries, err := declarationAnnotations(fset, declaration.Doc, typeSpec.Doc)
				if err != nil {
					return nil, err
				}
				if len(entries) == 0 {
					continue
				}
				if len(entries) > 1 {
					return nil, fmt.Errorf("%s: 一个声明只能带一条 @Activity / @RemoteActivity 注解", entries[1].pos())
				}
				entry := entries[0]
				if entry.Kind == "Activity" {
					return nil, fmt.Errorf("%s: @Activity 只能标注有函数体的包级函数；类型 %s 上的远端契约用 @RemoteActivity 标注命名函数类型", entry.pos(), typeSpec.Name.Name)
				}
				if entry.Kind != "RemoteActivity" {
					continue
				}
				annotation, err := toActivityAnnotation(entry)
				if err != nil {
					return nil, err
				}
				funcType, ok := typeSpec.Type.(*ast.FuncType)
				if !ok {
					return nil, fmt.Errorf("%s: remote 契约 %s 必须是命名函数类型（type X func(...)）", entry.pos(), typeSpec.Name.Name)
				}
				params := flattenFieldTypes(funcType.Params)
				results := flattenFieldTypes(funcType.Results)
				if err := validateActivitySignature(annotation.Pos, params, results); err != nil {
					return nil, err
				}
				contract := Contract{
					PkgDir:     pkgDir,
					PkgName:    pkgName,
					ImportPath: importPath,
					Type:       annotation.Type,
					Queue:      annotation.Queue,
					Remote:     true,
					Input:      sourceOf(fset, src, params[1]),
					Output:     sourceOf(fset, src, results[0]),
					InputExpr:  params[1],
					OutputExpr: results[0],
					Imports:    fileImportAliases(file, pkgDir),
					Structs:    structs,
					MarkerName: typeSpec.Name.Name + "Activity",
					Pos:        annotation.Pos,
				}
				contract.CallName, err = bridgeCallName(annotation.Type, annotation.Pos)
				if err != nil {
					return nil, err
				}
				contracts = append(contracts, contract)
			}
		}
	}
	return contracts, nil
}

// fileStructs 收集文件里声明的结构体类型名。
func fileStructs(file *ast.File) map[string]bool {
	structs := map[string]bool{}
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.TYPE {
			continue
		}
		for _, spec := range gen.Specs {
			if typeSpec, ok := spec.(*ast.TypeSpec); ok {
				if _, isStruct := typeSpec.Type.(*ast.StructType); isStruct {
					structs[typeSpec.Name.Name] = true
				}
			}
		}
	}
	return structs
}

// fileImportAliases 收集文件里的 import 名 → path：显式别名优先，否则是被导入包的真实包名（目录名与包名可以
// 不同，如 go-dto/ 里的 package dto、/v2 结尾的模块根）。dir 是该文件所在目录，用来解析模块与 go 命令的上下文。
// 空白导入与点导入不产生名字，跳过。
func fileImportAliases(file *ast.File, dir string) map[string]string {
	aliases := map[string]string{}
	var unnamed []string
	for _, spec := range file.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			continue
		}
		if spec.Name == nil {
			unnamed = append(unnamed, path)
			continue
		}
		if spec.Name.Name != "_" && spec.Name.Name != "." {
			aliases[spec.Name.Name] = path
		}
	}
	names := resolvePackageNames(dir, unnamed)
	for _, path := range unnamed {
		aliases[names[path]] = path
	}
	return aliases
}

// packageNameCache 缓存 import path → 真实包名，进程内共用：一次 generate 处理多个目录时只问一次 go 命令。
var packageNameCache = struct {
	sync.Mutex
	names map[string]string
}{names: map[string]string{}}

// resolvePackageNames 返回各 import path 的真实包名。模块内的包读它目录里源文件的 package 子句；
// 模块外的包（标准库、依赖）一次 packages.Load 只取包名。go 命令也解析不了的包（包本身不存在）
// 退回路径末段：这样的 import 本来就无法编译，名字只影响随后的报错。
func resolvePackageNames(dir string, paths []string) map[string]string {
	out := make(map[string]string, len(paths))
	packageNameCache.Lock()
	defer packageNameCache.Unlock()
	var missing []string
	module, moduleErr := findModule(dir)
	for _, path := range paths {
		if name, ok := packageNameCache.names[path]; ok {
			out[path] = name
			continue
		}
		if moduleErr == nil {
			if pkgDir, ok := module.dirForImport(path); ok {
				if name := dirPackageName(pkgDir); name != "" {
					packageNameCache.names[path] = name
					out[path] = name
					continue
				}
			}
		}
		missing = append(missing, path)
	}
	if len(missing) > 0 {
		loaded, err := packages.Load(&packages.Config{Dir: dir, Mode: packages.NeedName}, missing...)
		if err == nil {
			for _, pkg := range loaded {
				if pkg.Name != "" {
					packageNameCache.names[pkg.PkgPath] = pkg.Name
				}
			}
		}
		for _, path := range missing {
			name, ok := packageNameCache.names[path]
			if !ok {
				name = path[strings.LastIndex(path, "/")+1:]
			}
			out[path] = name
		}
	}
	return out
}

// dirPackageName 读目录里第一个非测试 Go 源文件的 package 子句；目录不存在或没有源文件时返回空串。
func dirPackageName(dir string) string {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return ""
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			continue
		}
		if pkgName, err := packageClauseName(src); err == nil && pkgName != "documentation" {
			return pkgName
		}
	}
	return ""
}

// validateActivitySignature 强制 `func(ctx, In) (Out, error)` 形状。
func validateActivitySignature(pos string, params, results []ast.Expr) error {
	if len(params) != 2 {
		return fmt.Errorf("%s: activity 契约必须有两个参数 (ctx, in)，实际 %d 个", pos, len(params))
	}
	if !isContextPackageType(params[0]) {
		return fmt.Errorf("%s: activity 契约第一个参数必须是 context.Context，实际 %s", pos, exprString(params[0]))
	}
	if len(results) != 2 {
		return fmt.Errorf("%s: activity 契约必须返回 (out, error)，实际 %d 个返回值", pos, len(results))
	}
	if !isErrorType(results[1]) {
		return fmt.Errorf("%s: activity 契约第二个返回值必须是 error，实际 %s", pos, exprString(results[1]))
	}
	if isErrorType(results[0]) {
		return fmt.Errorf("%s: activity 契约第一个返回值不能是 error", pos)
	}
	return nil
}

// childContracts 得到包里各 @Workflow 的子 Workflow 桥契约与没有生成桥的原因；两条桥同名时报错。
func childContracts(specs []workflowSpec, pkgDir, importPath string) ([]Contract, []string, error) {
	if len(specs) == 0 {
		return nil, nil, nil
	}
	declared, err := packageTopLevelNames(pkgDir)
	if err != nil {
		return nil, nil, err
	}
	var contracts []Contract
	var warnings []string
	callNames := map[string]string{}
	for _, spec := range specs {
		contract, ok, warning, err := childContract(spec, declared, pkgDir, importPath)
		if err != nil {
			return nil, nil, err
		}
		if warning != "" {
			warnings = append(warnings, warning)
		}
		if !ok {
			continue
		}
		if previous, exists := callNames[contract.CallName]; exists {
			return nil, nil, fmt.Errorf("%s: 生成的桥名 %s 与 %s 冲突：桥名取自 Workflow type 的末段，改其中一个 type", contract.Pos, contract.CallName, previous)
		}
		callNames[contract.CallName] = contract.Pos
		contracts = append(contracts, contract)
	}
	return contracts, warnings, nil
}

// childContract 从一条 @Workflow 得到子 Workflow 桥 ExecuteXxxChild 的契约。Workflow 的签名是
// func(workflow.Context, In) (Out, error)、Workflow Type 能派生出 Go 标识符时生成；其他签名（没有输入、只返回
// error 或只返回数据）不生成桥，ok 为 false，父 Workflow 继续用 workflow.ExecuteChildWorkflow。
//
// 包里已经声明了同名的包级标识符（v1.2 之前写的 helper 常叫这个名字）时也不生成桥：ok 为 false，warning 说明
// 原因。调用方引用的就是用户自己的声明，按普通 Go 处理。
func childContract(spec workflowSpec, declared map[string]string, pkgDir, importPath string) (contract Contract, ok bool, warning string, err error) {
	src := spec.Source
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, spec.File, src, 0)
	if err != nil {
		return Contract{}, false, "", err
	}
	fn := findFuncDecl(file, spec.FuncName)
	if fn == nil {
		return Contract{}, false, "", nil
	}
	params := flattenFieldTypes(fn.Type.Params)
	results := flattenFieldTypes(fn.Type.Results)
	if len(params) != 2 || len(results) != 2 || !isErrorType(results[1]) || isErrorType(results[0]) {
		return Contract{}, false, "", nil
	}
	base, err := exportedName(activityBaseSegment(spec.Annotation.Type))
	if err != nil {
		return Contract{}, false, "", nil
	}
	callName := "Execute" + base + "Child"
	if pos, exists := declared[callName]; exists {
		return Contract{}, false, fmt.Sprintf("%s: 包里已经声明了 %s（%s），不生成子 Workflow 桥 %s；调用 %s 的代码按普通 Go 函数处理，要用生成的桥就把自己的声明改名",
			spec.Annotation.Pos, callName, pos, callName, callName), nil
	}
	return Contract{
		PkgDir:     pkgDir,
		PkgName:    file.Name.Name,
		ImportPath: importPath,
		Type:       spec.Annotation.Type,
		Input:      sourceOf(fset, src, params[1]),
		Output:     sourceOf(fset, src, results[0]),
		InputExpr:  params[1],
		OutputExpr: results[0],
		Imports:    fileImportAliases(file, pkgDir),
		CallName:   callName,
		Pos:        spec.Annotation.Pos,
		Child:      true,
		FuncName:   spec.FuncName,
	}, true, "", nil
}

// packageTopLevelNames 收集目录里手写源文件（跳过测试文件与生成文件）的包级标识符 → file:line。
func packageTopLevelNames(dir string) (map[string]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	fset := token.NewFileSet()
	names := map[string]string{}
	add := func(ident *ast.Ident) {
		if ident != nil && ident.Name != "_" {
			names[ident.Name] = fset.Position(ident.Pos()).String()
		}
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || strings.HasPrefix(name, "zz_") {
			continue
		}
		filename := filepath.Join(dir, name)
		src, err := os.ReadFile(filename)
		if err != nil {
			return nil, err
		}
		if IsGeneratedSource(src) {
			continue
		}
		file, err := parser.ParseFile(fset, filename, src, parser.SkipObjectResolution)
		if err != nil {
			return nil, err
		}
		for _, decl := range file.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Recv == nil {
					add(d.Name)
				}
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					switch s := spec.(type) {
					case *ast.TypeSpec:
						add(s.Name)
					case *ast.ValueSpec:
						for _, ident := range s.Names {
							add(ident)
						}
					}
				}
			}
		}
	}
	return names, nil
}

// isContextPackageType 判断是不是标准库 context.Context。
func isContextPackageType(expr ast.Expr) bool {
	selector, ok := expr.(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != "Context" {
		return false
	}
	root, ok := selector.X.(*ast.Ident)
	return ok && root.Name == "context"
}

// sourceOf 取源码里某个表达式的原文。
func sourceOf(fset *token.FileSet, src []byte, expr ast.Expr) string {
	file := fset.File(expr.Pos())
	if file == nil {
		return exprString(expr)
	}
	start, end := file.Offset(expr.Pos()), file.Offset(expr.End())
	if start < 0 || end > len(src) || start >= end {
		return exprString(expr)
	}
	return string(src[start:end])
}

// bridgeCallName 从 activity type 派生桥名：payments.charge → CallCharge，
// payments.charge.v1 → 仍为 CallCharge（末尾的版本段不参与命名）。
func bridgeCallName(activityType, pos string) (string, error) {
	segment := activityBaseSegment(activityType)
	base, err := exportedName(segment)
	if err != nil {
		return "", fmt.Errorf("%s: Activity type=%q 无法派生 Go 标识符: %w", pos, activityType, err)
	}
	return "Call" + base, nil
}

// activityBaseSegment 取 activity type 的语义段：去掉末尾的版本段（v1 / v2 / 2 / v1beta1）。
//
// 输出只用于派生桥名，不改变 ActivityType 本身。
func activityBaseSegment(activityType string) string {
	segments := strings.Split(activityType, ".")
	for len(segments) > 1 && isVersionSegment(segments[len(segments)-1]) {
		segments = segments[:len(segments)-1]
	}
	return segments[len(segments)-1]
}

// isVersionSegment 判断一段是不是版本标签。
func isVersionSegment(segment string) bool {
	if segment == "" {
		return false
	}
	digits := segment
	if segment[0] == 'v' || segment[0] == 'V' {
		digits = segment[1:]
		if digits == "" {
			return false
		}
	}
	hasDigit := false
	for _, char := range digits {
		switch {
		case char >= '0' && char <= '9':
			hasDigit = true
		case (char >= 'a' && char <= 'z') || (char >= 'A' && char <= 'Z'):
			// v1beta1 这类后缀仍算版本段
		default:
			return false
		}
	}
	if !hasDigit {
		return false
	}
	// 纯字母（如 "charge"）不是版本段。
	if segment[0] != 'v' && segment[0] != 'V' {
		for _, char := range segment {
			if char < '0' || char > '9' {
				return false
			}
		}
	}
	return true
}

// exportedName 把点/下划线/短横线分隔的片段转成导出式驼峰标识符。
func exportedName(raw string) (string, error) {
	var runes []rune
	upperNext := true
	for _, char := range raw {
		switch {
		case unicode.IsLetter(char) || unicode.IsDigit(char):
			if upperNext {
				runes = append(runes, unicode.ToUpper(char))
				upperNext = false
			} else {
				runes = append(runes, char)
			}
		case char == '.' || char == '_' || char == '-' || char == '/':
			upperNext = true
		default:
			return "", fmt.Errorf("非法字符 %q", char)
		}
	}
	if len(runes) == 0 {
		return "", fmt.Errorf("标识符为空")
	}
	if !unicode.IsLetter(runes[0]) {
		return "", fmt.Errorf("标识符 %q 必须以字母开头", string(runes))
	}
	return string(runes), nil
}

// renderBridge 渲染 `zz_<pkg>_contract_gen.go`：每个 Activity 契约的 typed 桥 CallX、绑定参数的桥 FuncX 与稳定 marker，
// 包里每个 @Workflow 一个子 Workflow 桥，每个带方法 Activity 的结构体一个登记函数。
func renderBridge(pkgName string, contracts []Contract) []byte {
	hasMarker, hasActivity := false, false
	for _, contract := range contracts {
		hasMarker = hasMarker || contract.Remote || contract.Receiver != ""
		hasActivity = hasActivity || !contract.Child
	}
	names := planBridgeImports(contracts)
	ctxPkg, actPkg, wfPkg := names.context, names.activity, names.workflow
	var builder strings.Builder
	builder.WriteString("// Code generated by tenuto-workflow-gen. DO NOT EDIT.\n\n")
	builder.WriteString("package " + pkgName + "\n\n")
	builder.WriteString("import (\n")
	if hasMarker {
		builder.WriteString("\t" + importLine(ctxPkg, "context", "context") + "\n\n")
	}
	if hasActivity {
		builder.WriteString("\t" + importLine(actPkg, "activity", activitySDKPath) + "\n")
	}
	builder.WriteString("\t" + wfPkg + " " + strconv.Quote(workflowSDKPath) + "\n")
	if len(names.specs) > 0 {
		builder.WriteString("\n")
		for _, spec := range names.specs {
			builder.WriteString("\t" + spec + "\n")
		}
	}
	builder.WriteString(")\n")
	for index, contract := range contracts {
		input, output := names.types[index][0], names.types[index][1]
		if contract.Child {
			builder.WriteString(renderChildBridge(contract, wfPkg, input, output))
			continue
		}
		q := contract.Queue
		if q == "" {
			q = "未声明，由 Worker 登记决定"
		}
		builder.WriteString("\n// " + contract.CallName + " 调度 activity " + contract.Type +
			"（queue " + q + "）。\n")
		if contract.Remote {
			builder.WriteString("// 稳定 marker：" + contract.MarkerName + " 是 remote 契约的可导出标记函数。\n")
			builder.WriteString("// runtime 只按该符号 BindSymbol 到 " + contract.Type + "，从不调用它；\n")
			builder.WriteString("// 必须是函数而非变量：go2wlang 只把包级函数翻译成 symbol。\n")
			builder.WriteString("func " + contract.MarkerName + "(_ " + ctxPkg + ".Context, _ " + input + ") (" + output + ", error) {\n")
			builder.WriteString("\tpanic(\"activity marker " + contract.MarkerName + " is bound by symbol only\")\n")
			builder.WriteString("}\n\n")
		}
		builder.WriteString("func " + contract.CallName + "(ctx " + wfPkg + ".Context, in " + input +
			", opts ..." + wfPkg + ".ActivityOptions) (" + output + ", error) {\n")
		builder.WriteString("\tvar out " + output + "\n")
		builder.WriteString("\terr := " + wfPkg + ".ExecuteActivity(ctx, " + contract.MarkerName + ", in, opts...).Get(ctx, &out)\n")
		builder.WriteString("\treturn out, err\n")
		builder.WriteString("}\n\n")
		builder.WriteString("var _ " + actPkg + ".Caller[" + input + ", " + output + "] = " + contract.CallName + "\n")
		switch {
		case contract.Receiver != "":
			receiver := "*" + contract.Receiver
			if !contract.PointerReceiver {
				receiver = contract.Receiver
			}
			builder.WriteString("var _ func(" + receiver + ", " + ctxPkg + ".Context, " + input + ") (" + output + ", error) = (" + receiver + ")." + contract.Method + "\n\n")
			builder.WriteString("// " + contract.MarkerName + " 在 Workflow 程序里代表方法 (" + receiver + ")." + contract.Method + "：runtime 只按该符号 BindSymbol 到\n")
			builder.WriteString("// " + contract.Type + "，从不调用它。实现由 " + registerMethodsName(contract.Receiver) + " 登记。\n")
			builder.WriteString("func " + contract.MarkerName + "(_ " + ctxPkg + ".Context, _ " + input + ") (" + output + ", error) {\n")
			builder.WriteString("\tpanic(\"activity marker " + contract.MarkerName + " is bound by symbol only\")\n}\n")
		case !contract.Remote:
			builder.WriteString("var _ " + actPkg + ".Handler[" + input + ", " + output + "] = " + contract.MarkerName + "\n")
		}
		if contract.BindName != "" {
			builder.WriteString("\n// " + contract.BindName + " 绑定参数，返回调度 activity " + contract.Type + " 的函数。\n")
			builder.WriteString("func " + contract.BindName + "(ctx " + wfPkg + ".Context, in " + input +
				", opts ..." + wfPkg + ".ActivityOptions) func() (" + output + ", error) {\n")
			builder.WriteString("\treturn func() (" + output + ", error) { return " + contract.CallName + "(ctx, in, opts...) }\n")
			builder.WriteString("}\n")
		}
	}
	builder.WriteString(renderRegisterActivities(contracts, actPkg))
	builder.WriteString(renderRegisterMethods(contracts, actPkg))
	return []byte(builder.String())
}

// activitySDKPath 是 activity SDK 的 import path。
const activitySDKPath = "github.com/donutnomad/tenuto/sdk/activity"

// importLine 渲染一行 import：名字等于包名时不写别名。
func importLine(name, pkgName, path string) string {
	if name == pkgName {
		return strconv.Quote(path)
	}
	return name + " " + strconv.Quote(path)
}

// renderChildBridge 渲染 @Workflow 的子 Workflow 桥与签名断言。父 Workflow 的生成器把调用改写成函数体里的
// ExecuteChildWorkflow(...).Get(...)，桥本身只供 Go 编译与类型检查。wfPkg 是桥文件里 workflow SDK 的导入名，
// input、output 是桥文件里输入输出类型的写法。
func renderChildBridge(contract Contract, wfPkg, input, output string) string {
	var builder strings.Builder
	builder.WriteString("\n// " + contract.CallName + " 启动子 Workflow " + contract.Type + " 并等待它的结果。\n")
	builder.WriteString("// 父 Workflow 的生成器把调用改写成 workflow.ExecuteChildWorkflow(ctx, " + strconv.Quote(contract.Type) +
		", in, opts...).Get(ctx, &out)。\n")
	builder.WriteString("func " + contract.CallName + "(ctx " + wfPkg + ".Context, in " + input +
		", opts ..." + wfPkg + ".ChildWorkflowOptions) (" + output + ", error) {\n")
	builder.WriteString("\tvar out " + output + "\n")
	builder.WriteString("\terr := " + wfPkg + ".ExecuteChildWorkflow(ctx, " + strconv.Quote(contract.Type) + ", in, opts...).Get(ctx, &out)\n")
	builder.WriteString("\treturn out, err\n")
	builder.WriteString("}\n\n")
	builder.WriteString("var _ func(" + wfPkg + ".Context, " + input + ") (" + output + ", error) = " + contract.FuncName + "\n")
	return builder.String()
}

// bridgeImports 是桥文件的导入名规划：SDK 的三个导入名、输入输出类型引用的其他包的 import 行（按路径排序），
// 以及每个契约（与 contracts 同序）在桥文件里的输入输出类型写法。
type bridgeImports struct {
	context, activity, workflow string
	specs                       []string
	types                       [][2]string
}

// bridgeLocalNames 是桥函数里的参数与局部变量名，类型引用的包不能用这些名字。
var bridgeLocalNames = []string{"ctx", "in", "out", "err", "opts", "registry"}

// planBridgeImports 给桥文件的每个导入取一个不冲突的名字。类型引用的包沿用契约文件里的名字；两个包同名、
// 或名字与桥里的局部变量相同时，后出现的包改名为 名字2、名字3……。SDK 的 context、activity、workflow 与
// 类型引用的包或本包的包级声明同名时改用 stdcontext、tenutoactivity、tenutoworkflow（仍冲突再加数字）。
// 没有冲突时输出与以往逐字节相同。规划按契约顺序与路径排序进行，结果确定。
func planBridgeImports(contracts []Contract) bridgeImports {
	taken := map[string]bool{}
	for _, name := range bridgeLocalNames {
		taken[name] = true
	}
	for _, contract := range contracts {
		if contract.PkgDir == "" {
			continue
		}
		if declared, err := packageTopLevelNames(contract.PkgDir); err == nil {
			for name := range declared {
				taken[name] = true
			}
		}
		break
	}
	// unique 返回 base 或 base2、base3……里第一个没被占用的名字并占用它。
	unique := func(base string) string {
		name := base
		for n := 2; taken[name]; n++ {
			name = base + strconv.Itoa(n)
		}
		taken[name] = true
		return name
	}
	pathName := map[string]string{}
	for _, contract := range contracts {
		for _, expr := range []ast.Expr{contract.InputExpr, contract.OutputExpr} {
			for _, root := range typeRoots(expr) {
				path, ok := contract.Imports[root]
				if !ok || path == workflowSDKPath {
					continue
				}
				if _, assigned := pathName[path]; !assigned {
					pathName[path] = unique(root)
				}
			}
		}
	}
	sdkName := func(name, fallback string) string {
		if !taken[name] {
			taken[name] = true
			return name
		}
		return unique(fallback)
	}
	out := bridgeImports{
		context:  sdkName("context", "stdcontext"),
		activity: sdkName("activity", "tenutoactivity"),
		workflow: sdkName("workflow", "tenutoworkflow"),
	}
	paths := make([]string, 0, len(pathName))
	for path := range pathName {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	for _, path := range paths {
		out.specs = append(out.specs, pathName[path]+" "+strconv.Quote(path))
	}
	for _, contract := range contracts {
		renames := map[string]string{}
		for _, expr := range []ast.Expr{contract.InputExpr, contract.OutputExpr} {
			for _, root := range typeRoots(expr) {
				path, ok := contract.Imports[root]
				if !ok {
					continue
				}
				name := pathName[path]
				if path == workflowSDKPath {
					name = out.workflow
				}
				if name != root {
					renames[root] = name
				}
			}
		}
		out.types = append(out.types, [2]string{
			renameTypeRoots(contract.Input, contract.InputExpr, renames),
			renameTypeRoots(contract.Output, contract.OutputExpr, renames),
		})
	}
	return out
}

// typeRoots 返回类型表达式里 pkg.T 形式的包名（按出现顺序）。
func typeRoots(expr ast.Expr) []string {
	var roots []string
	if expr == nil {
		return nil
	}
	ast.Inspect(expr, func(node ast.Node) bool {
		selector, ok := node.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		if root, ok := selector.X.(*ast.Ident); ok {
			roots = append(roots, root.Name)
		}
		return false
	})
	return roots
}

// renameTypeRoots 返回把 pkg.T 的包名按 renames 换掉后的类型写法；没有要换的名字时原样返回源码文本。
func renameTypeRoots(source string, expr ast.Expr, renames map[string]string) string {
	if len(renames) == 0 || expr == nil {
		return source
	}
	var changed []*ast.Ident
	var original []string
	ast.Inspect(expr, func(node ast.Node) bool {
		selector, ok := node.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		if root, ok := selector.X.(*ast.Ident); ok {
			if name, ok := renames[root.Name]; ok {
				changed = append(changed, root)
				original = append(original, root.Name)
				root.Name = name
			}
		}
		return false
	})
	if len(changed) == 0 {
		return source
	}
	text := gotypes.ExprString(expr)
	for i, ident := range changed {
		ident.Name = original[i]
	}
	return text
}

// renderRegisterActivities 渲染包级批量注册 helper：`pkg.RegisterActivities(registry)`
// 一行登记本包全部本地实现及其契约。
//
// 没有任何本地实现（remote-only 包）时不渲染：remote 契约的实现由拥有该 activity 的
// worker 注册，生成本包 helper 会让人误以为此处能注册。
func renderRegisterActivities(contracts []Contract, actPkg string) string {
	local, methods := make([]Contract, 0, len(contracts)), false
	for _, contract := range contracts {
		if contract.Receiver != "" {
			methods = true
		} else if !contract.Remote && !contract.Child {
			local = append(local, contract)
		}
	}
	if len(local) == 0 {
		return ""
	}
	var builder strings.Builder
	builder.WriteString("\n// RegisterActivities 把本包全部本地 @Activity 实现登记到 registry。\n")
	builder.WriteString("// 每个实现的契约（type、输入输出指纹）与注解里的 queue 一起登记，Worker 登记时随 registry 上报；\n")
	builder.WriteString("// worker.Options.ActivityTaskQueues 为空时 Worker 拉取这些 queue。\n")
	builder.WriteString("// remote 契约的实现在别的进程，由那个进程登记。\n")
	if methods {
		builder.WriteString("// 结构体方法的实现需要实例，由各结构体的 Register<结构体名>Activities 登记。\n")
	}
	builder.WriteString("func RegisterActivities(registry *" + actPkg + ".Registry) error {\n")
	for _, contract := range local {
		builder.WriteString(registerCall(contract, actPkg, contract.MarkerName))
	}
	builder.WriteString("\treturn nil\n}\n")
	return builder.String()
}

// registerCall 渲染登记一个实现的语句。
func registerCall(contract Contract, actPkg, implementation string) string {
	call := actPkg + ".RegisterActivity(registry, "
	if contract.Queue != "" {
		call = actPkg + ".RegisterActivityOnQueue(registry, " + strconv.Quote(contract.Queue) + ", "
	}
	return "\tif err := " + call + strconv.Quote(contract.Type) + ", " + implementation + "); err != nil {\n\t\treturn err\n\t}\n"
}

// registerMethodsName 是结构体的登记函数名：Warehouse 与 warehouse 都得到 RegisterWarehouseActivities。
func registerMethodsName(receiver string) string {
	first, size := utf8.DecodeRuneInString(receiver)
	return "Register" + string(unicode.ToUpper(first)) + receiver[size:] + "Activities"
}

// renderRegisterMethods 为每个带方法 Activity 的结构体渲染一个登记函数，实例由调用方传入；任何一个方法的接收者是
// 指针时参数就是指针。
func renderRegisterMethods(contracts []Contract, actPkg string) string {
	byReceiver := map[string][]Contract{}
	for _, contract := range contracts {
		if contract.Receiver != "" {
			byReceiver[contract.Receiver] = append(byReceiver[contract.Receiver], contract)
		}
	}
	var builder strings.Builder
	for _, receiver := range slices.Sorted(maps.Keys(byReceiver)) {
		methods, param := byReceiver[receiver], receiver
		if slices.ContainsFunc(methods, func(c Contract) bool { return c.PointerReceiver }) {
			param = "*" + receiver
		}
		name := registerMethodsName(receiver)
		builder.WriteString("\n// " + name + " 把 " + receiver + " 上全部 @Activity 方法登记到 registry，执行时调用 receiver 的方法。\n")
		builder.WriteString("// 一个 registry 只登记一个实例：Activity 由 type 识别，重复登记返回错误。\n")
		builder.WriteString("func " + name + "(registry *" + actPkg + ".Registry, receiver " + param + ") error {\n")
		for _, contract := range methods {
			builder.WriteString(registerCall(contract, actPkg, "receiver."+contract.Method))
		}
		builder.WriteString("\treturn nil\n}\n")
	}
	return builder.String()
}
