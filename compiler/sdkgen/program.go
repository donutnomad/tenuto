package sdkgen

import (
	"bytes"
	"cmp"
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

	programpkg "github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/wlang/go2wlang"
	"golang.org/x/tools/go/packages"
)

// Plan 是注解生成的第一阶段结果：注解、契约、待写桥文件与 watch 输入。
//
// 两阶段是有原因的：桥文件把 CallXXX 与 remote marker 变成真实 Go 符号，翻译器要
// 用 packages.Load 对包做类型检查。CLI 先把 plan.Bridges 落盘，再调 Generate 重写并
// 翻译——首次生成因此不依赖任何历史产物；读注解时刻意跳过生成文件，避免自循环。
type Plan struct {
	Dir        string
	ImportPath string
	// PackageName 是工作流源码包的包名，生成文件名由它得出。
	PackageName string
	// Specs 是包里的全部 @Workflow，按函数名排序；纯契约包为空。
	Specs []workflowSpec
	// Contracts 是「import path → 该包契约」，含工作流包与被引用的本地契约包。
	Contracts map[string][]Contract
	// Bridges 是各契约包的 `wl_gen.go`。
	Bridges []GeneratedFile
	// WatchFiles 是本次读取的源码（绝对路径）。
	WatchFiles []string
	// shared 是 Workflow 调用到的本模块其他包（按语法扫描，可能多于实际）。
	shared []string
	// candidates 是只由同名方法候选带来的契约包（见 usedContracts）→ 读取它的注解时的错误。
	candidates map[string]error
	// variables 是「包目录 → 该包的 Workflow 定义变量」，范围与 Bridges 相同。
	variables map[string][]workflowVariable
	// Warnings 是不影响生成、但需要告诉使用者的情况（例如同名声明让子 Workflow 桥没有生成），CLI 打到 stderr。
	Warnings []string
	// Types 是生成时可以调用的声明类型（-types），由调用方在 Scan 之后设置；nil 表示没有。
	Types *DeclaredTypes
	// Lang 是生成的语义级别："wflang/v1"（空串等价）或 "wflang/v2"，由调用方在 Scan 之后设置。
	Lang string
}

// PackageResult 是一次 `tenuto-workflow-gen generate <pkgdir>` 的完整产物。
type PackageResult struct {
	// Dir 是工作流源码目录（绝对路径）。
	Dir string
	// PackageName 是工作流源码包的包名。
	PackageName string
	// Workflows 是每条 @Workflow 登记用的配置（Program 内联其中），按函数名排序。
	Workflows []*programpkg.WorkflowConfig
	// Workflow 是包里只有一条 @Workflow 时它的配置；多条时为 nil。
	Workflow *programpkg.WorkflowConfig
	// Bridges 是本次生成使用的桥文件（与 Plan.Bridges 相同，便于调用方复查）。
	Bridges []GeneratedFile
	// WatchFiles 是本次生成读过的源码。
	WatchFiles []string
	// Embedded 是产物写出后本包 `wl_gen.go` 的内容：桥加上 embed 产物的 Workflow 定义。
	Embedded GeneratedFile
}

// GeneratedFile 是一个待写出的生成文件。
type GeneratedFile struct {
	Path    string
	Content []byte
	// Replaces 是由 Path 取代的旧生成文件，写出 Path 后删除。
	Replaces []string
}

// Scan 收集目录里的 @Workflow/@Activity 注解并渲染桥文件，不做翻译。
// 纯契约包的 Plan.Specs 为空，只生成桥文件。
func Scan(dir string) (Plan, error) {
	absolute, err := filepath.Abs(dir)
	if err != nil {
		return Plan{}, err
	}
	module, err := findModule(absolute)
	if err != nil {
		return Plan{}, err
	}
	importPath, ok := module.importForDir(absolute)
	if !ok {
		return Plan{}, fmt.Errorf("%s 不在模块 %s 内", absolute, module.Path)
	}
	declared, err := scanWorkflowTypes(absolute)
	if err != nil {
		return Plan{}, err
	}
	ownContracts, ownSources, err := scanContracts(absolute, module)
	if err != nil {
		return Plan{}, err
	}
	specs, specSources, err := scanWorkflowSpecs(absolute)
	if err != nil {
		return Plan{}, err
	}
	if len(declared.types) > 0 {
		if len(specs) > 0 || len(ownContracts) > 0 {
			return Plan{}, fmt.Errorf("%s: @WorkflowType 要写在单独的声明包里，同一个包不能有 @Workflow 或 @Activity", declared.types[0].pos)
		}
		file, err := declared.file(absolute)
		if err != nil {
			return Plan{}, err
		}
		return Plan{Dir: absolute, ImportPath: importPath, PackageName: declared.packageName,
			Bridges: []GeneratedFile{file}, WatchFiles: sortedUnique(declared.sources)}, nil
	}
	children, warnings, err := childContracts(specs, absolute, importPath)
	if err != nil {
		return Plan{}, err
	}
	ownVariables, variableWarnings, err := workflowVariables(specs, absolute)
	if err != nil {
		return Plan{}, err
	}
	warnings = append(warnings, variableWarnings...)
	variables := map[string][]workflowVariable{absolute: ownVariables}
	for _, contract := range ownContracts {
		if contract.BindWarning != "" {
			warnings = append(warnings, contract.BindWarning)
		}
	}
	ownContracts = append(ownContracts, children...)
	contracts := map[string][]Contract{importPath: ownContracts}
	watchFiles := append(append([]string{}, specSources...), ownSources...)
	if len(specs) == 0 {
		if len(ownContracts) == 0 {
			return Plan{}, fmt.Errorf("%s: 没有 @Workflow、@Activity 或 @WorkflowType 注解", dir)
		}
		return Plan{Dir: absolute, ImportPath: importPath, Contracts: contracts,
			Bridges: bridgeFiles(ownContracts, nil), WatchFiles: sortedUnique(watchFiles), Warnings: warnings}, nil
	}
	packageName, err := packageClauseName(specs[0].Source)
	if err != nil {
		return Plan{}, err
	}
	reached, err := scanShared(specs, module, importPath)
	if err != nil {
		return Plan{}, err
	}
	watchFiles = append(watchFiles, reached.sources...)
	// 契约包在所有含可达函数的文件的 import 里找。
	childCalls := reached.ownChild
	importsOf := func(files []string) (imports []string, err error) {
		for _, filename := range files {
			content, err := os.ReadFile(filename)
			if err != nil {
				return nil, err
			}
			maps.Copy(childCalls, childBridgeImports(content, filepath.Dir(filename)))
			imports = append(imports, importPathsOf(content)...)
		}
		return imports, nil
	}
	imports, err := importsOf(reached.files)
	if err != nil {
		return Plan{}, err
	}
	candidateImports, err := importsOf(reached.candidateFiles)
	if err != nil {
		return Plan{}, err
	}
	candidates := map[string]error{}
	for _, path := range append(candidateImports, reached.methodPackages...) {
		if !slices.Contains(imports, path) {
			candidates[path] = nil
		}
	}
	imports = slices.AppendSeq(imports, maps.Keys(candidates))
	var external []string
	// unused 是引用的包里不参与翻译的契约，只写进那个包的 `wl_gen.go`。
	var unused []Contract
	for _, importedPath := range sortedUnique(imports) {
		if importedPath == importPath {
			continue
		}
		importedDir, inModule := module.dirForImport(importedPath)
		if !inModule {
			if childCalls[importedPath] {
				external = append(external, importedPath)
			}
			continue
		}
		importedContracts, sources, err := scanContracts(importedDir, module)
		if err != nil {
			if _, candidate := candidates[importedPath]; candidate {
				candidates[importedPath] = err
				continue
			}
			return Plan{}, err
		}
		if len(importedContracts) == 0 && !childCalls[importedPath] {
			continue
		}
		child, importedVariables, childSources, err := scanPackageWorkflows(importedDir, importedPath)
		if err != nil {
			return Plan{}, err
		}
		if childCalls[importedPath] {
			importedContracts = append(importedContracts, child...)
			sources = append(sources, childSources...)
		} else {
			unused = append(unused, child...)
		}
		if len(importedContracts) == 0 {
			continue
		}
		variables[importedDir] = importedVariables
		contracts[importedPath] = importedContracts
		watchFiles = append(watchFiles, sources...)
	}
	// Workflow Type 常量的值取自那个包的 `wl_gen.go`，可以经别的包转手：翻译之前全部更新，结果才与生成顺序无关。
	for importedPath, importedDir := range importedWorkflowPackages(absolute, module) {
		if _, scanned := variables[importedDir]; scanned {
			continue
		}
		child, importedVariables, childSources, err := scanPackageWorkflows(importedDir, importedPath)
		if err != nil {
			return Plan{}, err
		}
		if len(importedVariables) == 0 {
			continue
		}
		importedContracts, sources, err := scanContracts(importedDir, module)
		if err != nil {
			return Plan{}, err
		}
		unused = append(append(unused, importedContracts...), child...)
		variables[importedDir] = importedVariables
		watchFiles = append(append(watchFiles, sources...), childSources...)
	}
	// 模块外的包（另一个 Go 模块里的 @Workflow）按 go 命令解析出的目录只读扫描：桥文件由那个模块自己生成并随
	// 源码发布，这里只取它的 Workflow Type 与输入输出类型。
	for importedPath, importedDir := range externalPackageDirs(absolute, external) {
		child, _, sources, err := scanPackageWorkflows(importedDir, importedPath)
		if err != nil {
			return Plan{}, err
		}
		for i := range child {
			child[i].External = true
		}
		if len(child) > 0 {
			contracts[importedPath] = child
			watchFiles = append(watchFiles, sources...)
		}
	}
	return Plan{
		Dir:         absolute,
		ImportPath:  importPath,
		PackageName: packageName,
		Specs:       specs,
		Contracts:   contracts,
		Bridges:     bridgeFiles(append(allContractsInOrder(contracts), unused...), variables),
		WatchFiles:  sortedUnique(watchFiles),
		shared:      reached.packages,
		candidates:  candidates,
		variables:   variables,
		Warnings:    warnings,
	}, nil
}

// Generate 在 Plan 之上重写编排源码并翻译成 WLang，把注解里的 policy/version/queue
// 写进 WorkflowConfig。调用前 Plan.Bridges 必须已经落盘。任何一条 @Workflow 失败时整体返回错误，
// 结果里只有 WatchFiles。
func Generate(plan Plan) (result PackageResult, err error) {
	var shared *sharedPackages
	defer func() {
		result.WatchFiles = plan.WatchFiles
		if shared != nil {
			result.WatchFiles = sortedUnique(append(shared.watchFiles(), plan.WatchFiles...))
		}
		if plan.Types != nil {
			result.WatchFiles = sortedUnique(slices.Concat(result.WatchFiles, plan.Types.WatchFiles))
		}
	}()
	if len(plan.Specs) == 0 {
		return PackageResult{}, fmt.Errorf("%s: 没有 @Workflow", plan.Dir)
	}
	impls := activityImplementations(plan.Contracts)
	// starts 是本包 @Workflow 函数名 → 启动它的写法，直接调用时写进报错。
	starts := map[string]string{}
	for _, spec := range plan.Specs {
		starts[spec.FuncName] = "workflow.ExecuteChildWorkflow"
	}
	for _, contract := range plan.Contracts[plan.ImportPath] {
		if contract.Child {
			starts[contract.FuncName] = contract.CallName
		}
	}
	// 各条 Workflow 从同一份源码出发，类型检查只做一次；调用了其他包函数的 Workflow 各自搬动、各自检查，
	// 一条 Workflow 的产物不随同包的其他 Workflow 变化。
	files := map[string][]byte{}
	for _, spec := range plan.Specs {
		files[spec.File] = spec.Source
	}
	for id := range plan.Types.declarations() {
		if packageOf(id) == plan.ImportPath {
			return PackageResult{}, fmt.Errorf("声明的类型 %s 定义在 Workflow 所在的包里；把它移到另一个包", id)
		}
	}
	loader := newPackageLoader()
	loader.declared = plan.Types
	own, err := loader.loadPackage(files, plan.Specs[0].File, plan.Dir)
	if err != nil {
		return PackageResult{}, err
	}
	if len(plan.shared) > 0 || packageNamesDiffer(own, plan.Specs) || callsMovedMethod(own, plan) {
		if shared, err = loadSharedPackages(plan); err != nil {
			return PackageResult{}, err
		}
	}
	result = PackageResult{
		Dir:         plan.Dir,
		PackageName: plan.PackageName,
		Bridges:     plan.Bridges,
	}
	embedded := embeddedArtifact{file: registration.PackageArtifactFile}
	for _, spec := range plan.Specs {
		workflow, err := generateSpec(plan, spec, loader, own, shared, impls, starts)
		if err != nil {
			return PackageResult{}, err
		}
		result.Workflows = append(result.Workflows, workflow)
		embedded.types = append(embedded.types, workflow.Type)
	}
	if len(result.Workflows) == 1 {
		result.Workflow = result.Workflows[0]
	}
	result.Embedded = packageFile(plan.Dir, plan.PackageName, plan.Contracts[plan.ImportPath], plan.variables[plan.Dir], []embeddedArtifact{embedded})
	return result, nil
}

// packageNamesDiffer 判断包里手写文件的 import 名是否与某条 Workflow 的翻译不一致。这里按整个包粗查，是否改写由
// sharedPackages.move 按参与翻译的文件决定。
func packageNamesDiffer(own loadedPackage, specs []workflowSpec) bool {
	files := slices.DeleteFunc(slices.Clone(own.files), func(file *ast.File) bool {
		return ast.IsGenerated(file) || IsGeneratedFileName(filepath.Base(own.fset.Position(file.Pos()).Filename))
	})
	return slices.ContainsFunc(specs, func(spec workflowSpec) bool {
		entry := fileNamed(own.fset, own.files, spec.File)
		return entry != nil && namesDiffer(own.types, own.info, own.modulePath, entry, files)
	})
}

// callsMovedMethod 判断 Workflow 可达的本包函数是否调用了movesMethod 选中的本模块方法。包里其他代码调用的不
// 算，加载那些包要付一次类型检查。
func callsMovedMethod(own loadedPackage, plan Plan) bool {
	module, err := findModule(plan.Dir)
	if err != nil || own.info == nil {
		return false
	}
	decls := map[gotypes.Object]*ast.FuncDecl{}
	var queue []*ast.FuncDecl
	for _, file := range own.files {
		for _, declaration := range file.Decls {
			fn, ok := declaration.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			decls[own.info.Defs[fn.Name]] = fn
			if fn.Recv == nil && slices.ContainsFunc(plan.Specs, func(spec workflowSpec) bool { return spec.FuncName == fn.Name.Name }) {
				queue = append(queue, fn)
			}
		}
	}
	seen, found := map[*ast.FuncDecl]bool{}, false
	for len(queue) > 0 && !found {
		fn := queue[0]
		queue = queue[1:]
		if seen[fn] {
			continue
		}
		seen[fn] = true
		ast.Inspect(fn.Body, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return !found
			}
			callee := ast.Unparen(unwrapTypeArgs(call.Fun))
			if decl := calledDecl(own.info, decls, callee, own.path); decl != nil {
				queue = append(queue, decl)
			}
			if selector, ok := callee.(*ast.SelectorExpr); ok && movableMethod(own.info, selector) {
				method := own.info.Uses[selector.Sel].(*gotypes.Func)
				_, inModule := module.sharedDir(method.Pkg().Path())
				found = found || inModule && movesMethod(own.info, selector, method, own.path)
			}
			return !found
		})
	}
	return found
}

// usedContracts 返回一条 Workflow 用得到的契约。只由同名方法候选带来的包，参与翻译的文件导入了它才算：产物不随
// 无关的代码变化，它的注解有错也只影响用到它的 Workflow。
func (p Plan) usedContracts(files map[string][]byte) (map[string][]Contract, error) {
	if len(p.candidates) == 0 {
		return p.Contracts, nil
	}
	imported := map[string]bool{}
	for _, src := range files {
		for _, path := range importPathsOf(src) {
			imported[path] = true
		}
	}
	used := maps.Clone(p.Contracts)
	for path, err := range p.candidates {
		if !imported[path] {
			delete(used, path)
		} else if err != nil {
			return nil, err
		}
	}
	return used, nil
}

// generateSpec 找出一条 @Workflow 要翻译的源码并翻译。own 是 Workflow 包的类型检查结果；shared 在需要搬动其他包函数
// 或统一别名时加载，否则为 nil。
func generateSpec(plan Plan, spec workflowSpec, loader *packageLoader, own loadedPackage, shared *sharedPackages, impls, starts map[string]string) (*programpkg.WorkflowConfig, error) {
	moved, pkg := &movedSources{files: map[string][]byte{spec.File: spec.Source}}, own
	if shared != nil {
		result, err := shared.move(spec, impls)
		if err != nil {
			return nil, err
		}
		if result != nil {
			moved = result
			if pkg, err = moved.load(loader, spec.File, plan.Dir); err != nil {
				return nil, moved.restore(err)
			}
		}
	}
	var err error
	if plan.Contracts, err = plan.usedContracts(moved.files); err != nil {
		return nil, err
	}
	pkg.declared = plan.Types
	sources, err := collectWorkflowSources(pkg, moved.files, spec.File, spec.FuncName, impls, starts)
	if err != nil {
		return nil, moved.restore(err)
	}
	sources.aliases, sources.localName, sources.loader = moved.aliases, moved.localName, loader
	workflow, err := generateWorkflow(plan, spec, sources)
	if err != nil {
		return nil, moved.restore(err)
	}
	return workflow, nil
}

// usesContextOptions 报告函数 fn 里是否用到 WithActivityOptions；src 是它所在的文件，解析不了时由随后的重写报错。
func usesContextOptions(src []byte, fn helperFunc) bool {
	file, err := parser.ParseFile(token.NewFileSet(), fn.file, src, 0)
	if err != nil {
		return false
	}
	uses := false
	if decl := findFuncDecl(file, fn.key); decl != nil {
		ast.Inspect(decl, func(node ast.Node) bool {
			ident, ok := node.(*ast.Ident)
			uses = uses || ok && ident.Name == "WithActivityOptions"
			return !uses
		})
	}
	return uses
}

// generateWorkflow 重写并翻译一条 @Workflow。
func generateWorkflow(plan Plan, spec workflowSpec, sources workflowSources) (*programpkg.WorkflowConfig, error) {
	// 桥调用的重写对 workflow 函数与它调用的同包函数逐个进行；被调用的契约按出现顺序去重。
	var rewritten rewriteResult
	usedAt := map[string]bool{}
	setsOptions := slices.ContainsFunc(sources.funcs, func(fn helperFunc) bool {
		return usesContextOptions(sources.files[fn.file], fn)
	})
	for i, fn := range sources.funcs {
		options := noContextOptions
		if setsOptions {
			options = helperContext
			if i == 0 {
				options = entryContext
			}
		}
		result, err := rewriteWorkflowCalls(sources.files[fn.file], fn.file, fn.key, plan.ImportPath, plan.Contracts, options)
		if err != nil {
			return nil, err
		}
		sources.files[fn.file] = result.Source
		for _, contract := range result.Used {
			if !usedAt[contract.Pos] {
				usedAt[contract.Pos] = true
				rewritten.Used = append(rewritten.Used, contract)
			}
		}
	}
	translate := func() (Result, descriptorIDs, error) {
		probeTypes, ids, err := probeContractDescriptors(sources.loader, rewritten.Used, plan.Lang)
		if err != nil {
			return Result{}, nil, err
		}
		result, err := generateWithExtraTypes(sources, Options{
			WorkflowType: spec.Annotation.Type,
			Name:         spec.Annotation.Name,
			FuncName:     spec.FuncName,
			Filename:     spec.File,
			Dir:          plan.Dir,
			Lang:         plan.Lang,
		}, probeTypes)
		return result, ids, err
	}
	generated, ids, err := translate()
	if err != nil {
		return nil, err
	}
	// 作者直接写 type 的结构体方法在翻译后才认得出（常量此时已经是字面量）；带上它们的类型再翻译一次。
	if direct := directMethods(plan.Contracts, collectProgramSymbols(generated.Workflow.Program.Program).types, rewritten.Used); len(direct) > 0 {
		rewritten.Used = append(rewritten.Used, direct...)
		if generated, ids, err = translate(); err != nil {
			return nil, err
		}
	}
	fingerprints := make(map[string]struct{ input, output string }, len(rewritten.Used))
	for _, contract := range rewritten.Used {
		input, output, err := ids.wireFingerprints(contract, generated.Workflow.Program.Types)
		if err != nil {
			return nil, err
		}
		fingerprints[contract.Pos] = struct{ input, output string }{input, output}
	}
	// Activities 以翻译产物里真实出现的符号为准：注解契约按注解写 Type/Queue，
	// 未注解的直调（ExecuteActivity + pkg.Symbol）保留原有的 Type=Symbol 约定。
	programSymbols := collectProgramSymbols(generated.Workflow.Program.Program)
	existing := generated.Workflow.Activities
	refs := make(map[string]programpkg.ActivityRef, len(programSymbols.symbols))
	for symbol := range programSymbols.symbols {
		ref := existing[symbol]
		ref.Symbol = symbol
		refs[symbol] = ref
	}
	bound := map[string]Contract{}
	for _, contract := range rewritten.Used {
		symbol, err := matchProgramSymbol(programSymbols, contract, cmp.Or(contract.Qualifier, sources.localName, contract.PkgName))
		if err != nil {
			return nil, err
		}
		// 一个符号只能指向一个 Activity，否则调用会派给另一个。
		if other, taken := bound[symbol]; taken {
			return nil, fmt.Errorf("%s: activity %s 与 %s 的 activity %s 在程序里是同一个符号 %s；改其中一个函数名或包名",
				contract.Pos, contract.Type, other.Pos, other.Type, symbol)
		}
		bound[symbol] = contract
		fingerprint := fingerprints[contract.Pos]
		refs[symbol] = programpkg.ActivityRef{
			Symbol:    symbol,
			Type:      contract.Type,
			TaskQueue: contract.Queue,
			Input:     fingerprint.input,
			Output:    fingerprint.output,
		}
	}
	generated.Workflow.Activities = refs
	generated.Workflow.Policy = spec.Annotation.Policy
	generated.Workflow.Version = spec.Annotation.Version
	return generated.Workflow, nil
}

// directMethods 返回程序直接按 type 调度、又不在 used 里的结构体方法契约，按 type 排序；一个 type 只取一条。
func directMethods(byImportPath map[string][]Contract, types map[string]bool, used []Contract) []Contract {
	var direct []Contract
	for _, path := range slices.Sorted(maps.Keys(byImportPath)) {
		for _, contract := range byImportPath[path] {
			sameType := func(other Contract) bool { return other.Type == contract.Type }
			if contract.Receiver != "" && types[contract.Type] && !slices.ContainsFunc(used, sameType) && !slices.ContainsFunc(direct, sameType) {
				direct = append(direct, contract)
			}
		}
	}
	slices.SortFunc(direct, func(a, b Contract) int { return strings.Compare(a.Type, b.Type) })
	return direct
}

// programMarkers 是 WLang 程序里 ExecuteActivity 的 marker 写法：真正的函数符号，
// 被翻译成变量引用的标识符（局部变量/函数值遮蔽，或包未完成类型检查），以及直接写的 type 字符串。
type programMarkers struct {
	types   map[string]bool
	symbols map[string]bool
	vars    map[string]bool
}

// collectProgramSymbols 收集 WLang 程序里 ExecuteActivity 的 marker 写法。
func collectProgramSymbols(program []any) programMarkers {
	markers := programMarkers{types: map[string]bool{}, symbols: map[string]bool{}, vars: map[string]bool{}}
	collectSymbols(program, markers)
	return markers
}

// collectSymbols 递归扫描 WLang 程序，记录 ExecuteActivity 的第 2 个业务参数（marker）。
func collectSymbols(node any, out programMarkers) {
	switch value := node.(type) {
	case map[string]any:
		if raw, ok := value["ExecuteActivity"]; ok {
			if args, ok := raw.([]any); ok && len(args) >= 3 {
				if marker, ok := args[2].(map[string]any); ok {
					if symbol, ok := marker["symbol"].(string); ok {
						out.symbols[symbol] = true
					}
					if name, ok := marker["var"].(string); ok {
						out.vars[name] = true
					}
					if literal, ok := marker["literal"].(map[string]any); ok {
						name, _ := literal["value"].(string)
						out.types[name] = true
					}
				}
			}
		}
		for _, item := range value {
			collectSymbols(item, out)
		}
	case []any:
		for _, item := range value {
			collectSymbols(item, out)
		}
	}
}

// matchProgramSymbol 找出契约 marker 在产物里的符号：跨包是调用处的 import 别名加 marker 名（inventory.Reserve），
// 同包是本包在程序里的名字加 marker 名（orders.Charge）。两个契约包可以有同名的 marker。结构体方法在产物里就是它的 type。
func matchProgramSymbol(markers programMarkers, contract Contract, qualifier string) (string, error) {
	if contract.Receiver != "" {
		if !markers.types[contract.Type] {
			return "", fmt.Errorf("%s: 翻译产物里找不到 activity %s", contract.Pos, contract.Type)
		}
		return contract.Type, nil
	}
	symbol := qualifier + "." + contract.MarkerName
	if !markers.symbols[symbol] {
		return "", markerMissingError(markers, contract)
	}
	return symbol, nil
}

// markerMatches 判断产物符号是否就是该 marker（完全同名，或以 .MarkerName 结尾）。
func markerMatches(symbol, marker string) bool {
	return symbol == marker || strings.HasSuffix(symbol, "."+marker)
}

// markerMissingError 区分「marker 根本没出现」与「marker 被当成变量引用」。
//
// 后者是 Go 语义正确的降级：同包 activity 实现名被函数体内的局部变量、参数或函数值
// 遮蔽时，重写出来的 marker 标识符指向那个局部声明，翻译器就该输出变量引用而不是符号。
// 这时必须把原因写清楚，否则只剩「找不到 marker（实际符号 []）」，与真正的原因（遮蔽）
// 相距太远。
func markerMissingError(markers programMarkers, contract Contract) error {
	var shadowed []string
	for name := range markers.vars {
		if markerMatches(name, contract.MarkerName) {
			shadowed = append(shadowed, name)
		}
	}
	if len(shadowed) > 0 {
		return fmt.Errorf("%s: activity %s 的 marker %s 在翻译产物里是变量引用 %v 而不是函数符号；两种原因：所在包没有完成类型检查（含包加载失败），或“%s”在函数体内被同名局部变量/参数/函数值遮蔽。先确认该包能通过类型检查，再确认函数体内没有同名局部声明",
			contract.Pos, contract.Type, contract.MarkerName, sortedStrings(shadowed), contract.MarkerName)
	}
	return fmt.Errorf("%s: 翻译产物里找不到 activity %s 的 marker %s（实际符号 %v）",
		contract.Pos, contract.Type, contract.MarkerName, sortedStrings(keysOf(markers.symbols)))
}

func keysOf(values map[string]bool) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	return keys
}

// descriptorIDs 是每个契约在 Program.Types 里的 Input/Output 描述符 ID，按注解位置索引。
type descriptorIDs map[string]struct{ input, output string }

// wireFingerprints 把描述符 ID 换成与 Go 包名/类型名无关的 wire 指纹。
//
// 服务端声明侧用 config.WLangWireFingerprint、worker 侧用
// activity.ContractOf / WireFingerprintOf 计算同一算法；两侧都写指纹才谈得上
// contract 对照。descriptor 缺失时报 file:line。
func (d descriptorIDs) wireFingerprints(contract Contract, types map[string]programpkg.WLangTypeDescriptor) (string, string, error) {
	ids := d[contract.Pos]
	fingerprint := func(field, id string) (string, error) {
		if id == "" {
			return "", nil
		}
		value, err := programpkg.WLangWireFingerprint(id, types)
		if err != nil {
			return "", fmt.Errorf("%s: activity %s 的 %s 描述符 %q 无法转成 wire 指纹: %w",
				contract.Pos, contract.Type, field, id, err)
		}
		return value, nil
	}
	input, err := fingerprint("input", ids.input)
	if err != nil {
		return "", "", err
	}
	output, err := fingerprint("output", ids.output)
	if err != nil {
		return "", "", err
	}
	return input, output, nil
}

// workflowSpec 是一条 @Workflow 声明。
type workflowSpec struct {
	Annotation workflowAnnotation
	FuncName   string
	File       string
	// Source 是 File 的内容。
	Source []byte
}

// scanWorkflowSpecs 读出目录里全部 @Workflow 注解及其函数，按函数名排序。
func scanWorkflowSpecs(dir string) ([]workflowSpec, []string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, err
	}
	fset := token.NewFileSet()
	var specs []workflowSpec
	var sources []string
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || IsGeneratedFileName(name) {
			continue
		}
		filename := filepath.Join(dir, name)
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
		for _, declaration := range file.Decls {
			annotations, err := declarationAnnotations(fset, declarationDocs(declaration)...)
			if err != nil {
				return nil, nil, err
			}
			for _, entry := range annotations {
				if entry.Kind != "Workflow" {
					continue
				}
				fn, ok := declaration.(*ast.FuncDecl)
				if !ok {
					return nil, nil, fmt.Errorf("%s: @Workflow 注解只能写在函数上", entry.pos())
				}
				if fn.Recv != nil {
					return nil, nil, fmt.Errorf("%s: @Workflow 函数不能是方法", entry.pos())
				}
				annotation, err := toWorkflowAnnotation(entry)
				if err != nil {
					return nil, nil, err
				}
				specs = append(specs, workflowSpec{Annotation: annotation, FuncName: fn.Name.Name, File: filename, Source: src})
			}
		}
	}
	types := map[string]string{}
	for _, spec := range specs {
		if previous, exists := types[spec.Annotation.Type]; exists {
			return nil, nil, fmt.Errorf("%s: @Workflow type=%q 重复声明（另一处在 %s）", spec.Annotation.Pos, spec.Annotation.Type, previous)
		}
		types[spec.Annotation.Type] = spec.Annotation.Pos
	}
	slices.SortFunc(specs, func(a, b workflowSpec) int { return strings.Compare(a.FuncName, b.FuncName) })
	return specs, sources, nil
}

// declarationDocs 取声明上可能挂注解的注释组。
func declarationDocs(declaration ast.Decl) []*ast.CommentGroup {
	switch d := declaration.(type) {
	case *ast.FuncDecl:
		return []*ast.CommentGroup{d.Doc}
	case *ast.GenDecl:
		groups := []*ast.CommentGroup{d.Doc}
		for _, spec := range d.Specs {
			switch s := spec.(type) {
			case *ast.TypeSpec:
				groups = append(groups, s.Doc)
			case *ast.ValueSpec:
				groups = append(groups, s.Doc)
			}
		}
		return groups
	}
	return nil
}

// childBridgeImports 返回源码里以 alias.ExecuteXxxChild 形式引用的包的 import path：只有这些包需要读取 @Workflow，
// 其他导入不受影响。
func childBridgeImports(src []byte, dir string) map[string]bool {
	file, err := parser.ParseFile(token.NewFileSet(), "source.go", src, 0)
	if err != nil {
		return nil
	}
	roots := map[string]bool{}
	ast.Inspect(file, func(node ast.Node) bool {
		selector, ok := node.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		root, ok := selector.X.(*ast.Ident)
		name := selector.Sel.Name
		if ok && root.Obj == nil && isChildBridgeName(name) {
			roots[root.Name] = true
		}
		return true
	})
	out := map[string]bool{}
	if len(roots) == 0 {
		return out
	}
	for name, path := range fileImportAliases(file, dir) {
		if roots[name] {
			out[path] = true
		}
	}
	return out
}

// isChildBridgeName 判断名字是不是子 Workflow 桥 ExecuteXxxChild 的形式。
func isChildBridgeName(name string) bool {
	return strings.HasPrefix(name, "Execute") && strings.HasSuffix(name, "Child") && len(name) > len("ExecuteChild")
}

// scanPackageWorkflows 读取 dir 里的 @Workflow，返回它们的子 Workflow 桥契约（没有 @Workflow 或签名不生成桥时为空）、
// 定义变量与读过的源文件。
func scanPackageWorkflows(dir, importPath string) ([]Contract, []workflowVariable, []string, error) {
	specs, sources, err := scanWorkflowSpecs(dir)
	if err != nil {
		return nil, nil, sources, err
	}
	children, _, err := childContracts(specs, dir, importPath)
	if err != nil {
		return nil, nil, sources, err
	}
	variables, _, err := workflowVariables(specs, dir)
	return children, variables, sources, err
}

// externalPackageDirs 用 go 命令（packages.Load，只要包名与文件）解析模块外 import path 的源码目录，dir 是
// 发起解析的模块内目录。解析失败的包跳过：调用点不改写，之后的类型检查或翻译报出原因。
func externalPackageDirs(dir string, importPaths []string) map[string]string {
	dirs := map[string]string{}
	if len(importPaths) == 0 {
		return dirs
	}
	loaded, err := packages.Load(&packages.Config{Dir: dir, Mode: packages.NeedName | packages.NeedFiles}, importPaths...)
	if err != nil {
		return dirs
	}
	for _, pkg := range loaded {
		if len(pkg.Errors) == 0 && len(pkg.GoFiles) > 0 {
			dirs[pkg.PkgPath] = filepath.Dir(pkg.GoFiles[0])
		}
	}
	return dirs
}

// importedWorkflowPackages 返回 dir 的包在模块内直接与间接引用的、写有 @Workflow 的包：import path → 目录。
func importedWorkflowPackages(dir string, module moduleInfo) map[string]string {
	found := map[string]string{}
	walkImports(dir, module, func(current, _ string, src []byte) {
		if path, ok := module.importForDir(current); ok && current != dir && bytes.Contains(src, []byte("@Workflow")) {
			found[path] = current
		}
	})
	return found
}

// walkImports 对 dir 与它在模块内直接、间接引用的包的每个非测试源文件调用 visit。
func walkImports(dir string, module moduleInfo, visit func(dir, filename string, src []byte)) {
	seen := map[string]bool{dir: true}
	for queue := []string{dir}; len(queue) > 0; queue = queue[1:] {
		entries, err := os.ReadDir(queue[0])
		if err != nil {
			continue // 不存在的包由类型检查报错
		}
		for _, entry := range entries {
			name := entry.Name()
			if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				continue
			}
			src, err := os.ReadFile(filepath.Join(queue[0], name))
			if err != nil {
				continue
			}
			visit(queue[0], filepath.Join(queue[0], name), src)
			for _, path := range importPathsOf(src) {
				if imported, ok := module.dirForImport(path); ok && !seen[imported] {
					seen[imported] = true
					queue = append(queue, imported)
				}
			}
		}
	}
}

// importPathsOf 取源码文件 import 的路径。
func importPathsOf(src []byte) []string {
	file, err := parser.ParseFile(token.NewFileSet(), "source.go", src, parser.ImportsOnly)
	if err != nil {
		return nil
	}
	var paths []string
	for _, spec := range file.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			continue
		}
		paths = append(paths, path)
	}
	return paths
}

// probeContractDescriptors 用一次签名翻译取出每个契约 Input/Output 的描述符 ID，
// 并返回包含嵌套字段的完整描述符集合。
func probeContractDescriptors(loader *packageLoader, contracts []Contract, lang string) (map[string]programpkg.WLangTypeDescriptor, descriptorIDs, error) {
	ids := descriptorIDs{}
	types := map[string]programpkg.WLangTypeDescriptor{}
	for _, contract := range contracts {
		imports := ""
		for _, expr := range []ast.Expr{contract.InputExpr, contract.OutputExpr} {
			// Args 的字段类型由生成文件里的结构体带出，这里只需输入与输出类型自身的 import。
			for _, root := range typeRoots(expr) {
				line := "import " + root + " " + strconv.Quote(contract.Imports[root]) + "\n"
				if contract.Imports[root] != "" && !strings.Contains(imports, line) {
					imports += line
				}
			}
		}
		results, body := "("+contract.Output+", error)", "\tvar zero "+contract.Output+"\n\treturn zero, nil\n"
		if contract.errorOnly() {
			results, body = "error", "\treturn nil\n"
		}
		probe := "package " + contract.PkgName + "\n\n" + imports +
			"func zzActivityContractProbe(_ any, in " + contract.Input + ") " + results + " {\n" + body + "}\n"
		translated, err := loader.translate([]byte(probe), go2wlang.Options{
			FuncName: "zzActivityContractProbe",
			Filename: "zz_activity_contract_probe_gen.go",
			Dir:      contract.PkgDir,
			Lang:     lang,
		})
		if err != nil {
			return nil, nil, fmt.Errorf("%s: 解析 activity 契约类型失败: %w", contract.Pos, err)
		}
		// wlang 把任何包里名为 Context 的类型都当作 context，不为它生成描述符。
		for _, expr := range contract.typeExprs() {
			if selector, ok := expr.(*ast.SelectorExpr); ok && selector.Sel.Name == "Context" {
				return nil, nil, fmt.Errorf("%s: activity %s 的输入输出不能用名为 Context 的类型 %s：Workflow 程序把它当作 context；改一个类型名", contract.Pos, contract.Type, gotypes.ExprString(expr))
			}
		}
		if translated.Entry.Input == "" {
			return nil, nil, fmt.Errorf("%s: activity %s 的输入类型 %q 没有描述符（不支持的类型）", contract.Pos, contract.Type, contract.Input)
		}
		output := translated.Entry.Output
		if contract.errorOnly() {
			// 输出一侧留空，Server 不对照。
			output = ""
		} else if output == "" {
			return nil, nil, fmt.Errorf("%s: activity %s 的输出类型 %q 没有描述符（不支持的类型）", contract.Pos, contract.Type, contract.Output)
		}
		ids[contract.Pos] = struct{ input, output string }{translated.Entry.Input, output}
		for id, descriptor := range translated.Types {
			types[id] = descriptor
		}
	}
	return types, ids, nil
}

// allContractsInOrder 把包 → 契约映射展平成稳定顺序。
func allContractsInOrder(byImportPath map[string][]Contract) []Contract {
	paths := make([]string, 0, len(byImportPath))
	for path := range byImportPath {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	var out []Contract
	for _, path := range paths {
		out = append(out, byImportPath[path]...)
	}
	return out
}

// bridgeFiles 按包渲染 `wl_gen.go`，每个契约包一份，内容是那个包的全部契约与 Workflow 定义变量。已有的 embed 原样带上：
// 此时新产物还没有写出，Generate 失败时包仍能编译。
func bridgeFiles(contracts []Contract, variables map[string][]workflowVariable) []GeneratedFile {
	grouped, pkgNames := map[string][]Contract{}, map[string]string{}
	for _, contract := range contracts {
		if contract.External {
			continue
		}
		grouped[contract.PkgDir] = append(grouped[contract.PkgDir], contract)
		pkgNames[contract.PkgDir] = contract.PkgName
	}
	for dir, own := range variables {
		if len(own) > 0 {
			pkgNames[dir] = own[0].pkgName
		}
	}
	files := make([]GeneratedFile, 0, len(pkgNames))
	for _, dir := range slices.Sorted(maps.Keys(pkgNames)) {
		files = append(files, packageFile(dir, pkgNames[dir], grouped[dir], variables[dir], embeddedArtifacts(dir, pkgNames[dir])))
	}
	return files
}

// sortedUnique 去重并排序路径，保证产物与 watch 输入稳定。
func sortedUnique(values []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, value := range values {
		if value == "" || seen[value] {
			continue
		}
		seen[value] = true
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}
