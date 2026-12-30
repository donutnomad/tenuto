package sdkgen

import (
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	gotypes "go/types"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"golang.org/x/tools/go/packages"
)

// 本文件让 Workflow 调用同一模块里其他包的函数与方法，以及本包涉及指针的方法：翻译之前，把它们在内存里搬进 Workflow
// 包，方法改成以接收者为首个参数的函数。每个共用源文件对应一个只在内存里的文件（在原文件的字节上修改，行号不变），
// 调用处改成调用搬进来的函数；之后它们就是同包函数，重写、诊断与翻译走同一套流程。
//
// 分两步：Scan 按语法找出可能用到的文件（桥文件必须在类型检查之前落盘，契约包要在这一步找全，可以多找）；
// Generate 按类型信息算出实际可达的函数并搬动。

// sharedDir 返回可以搬动函数的包所在目录：本模块里的非宿主包。子目录带自己的 go.mod 时属于另一个模块。
func (m moduleInfo) sharedDir(importPath string) (string, bool) {
	dir, ok := m.dirForImport(importPath)
	// Workflow 定义变量的方法（XxxWorkflow.Type()）只给普通 Go 代码用；本仓库里 sdk 与 Workflow 同属一个模块。
	if !ok || slices.Contains(hostPackages, importPath) || importPath == registrationSDKPath {
		return "", false
	}
	for current := dir; current != m.Root; current = filepath.Dir(current) {
		if _, err := os.Stat(filepath.Join(current, "go.mod")); err == nil {
			return "", false
		}
	}
	return dir, true
}

// sharedScan 是按语法沿调用关系扫描的结果。
type sharedScan struct {
	// files 是含有可达函数的源文件（含入口文件），契约包要在它们的 import 里找。
	files []string
	// candidateFiles 是只经同名方法候选找到的源文件，不一定用得到。
	candidateFiles []string
	// packages 是函数被调用到的其他包，按 import path 排序。只经同名方法候选找到的包不在其中：真正用到时由
	// Generate 按类型信息加载，类型错误的无关包不影响生成。
	packages []string
	// methodPackages 是同名方法候选所在的包，它们自己的契约也要找全。
	methodPackages []string
	// sources 是这些包的全部手写源文件。
	sources []string
	// ownChild 是包内直接写 ExecuteXxxChild 的共用包：搬动后这个调用带上包名，需要它自己的子 Workflow 契约。
	ownChild map[string]bool
}

type scanPackage struct {
	path  string
	files []string
	// funcs 与 methods 按名字索引；构建标签让同名声明可能有多个。
	funcs, methods map[string][]scanFunc
}

type scanFunc struct {
	pkg  *scanPackage
	file *ast.File
	path string
	decl *ast.FuncDecl
	// candidate 表示只按方法名找到，接收者类型未知。
	candidate bool
}

func parseScanPackage(dir, importPath string) (*scanPackage, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	pkg := &scanPackage{path: importPath, funcs: map[string][]scanFunc{}, methods: map[string][]scanFunc{}}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || IsGeneratedFileName(name) {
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
		file, err := parser.ParseFile(token.NewFileSet(), filename, src, 0)
		if err != nil {
			return nil, err
		}
		pkg.files = append(pkg.files, filename)
		for _, declaration := range file.Decls {
			fn, ok := declaration.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			index := pkg.funcs
			if fn.Recv != nil {
				index = pkg.methods
			}
			index[fn.Name.Name] = append(index[fn.Name.Name], scanFunc{pkg: pkg, file: file, path: filename, decl: fn})
		}
	}
	return pkg, nil
}

// scanShared 从包里的全部 Workflow 函数出发按语法沿调用关系扫描：同包函数与同名方法，以及本模块其他包的函数与
// 方法。
func scanShared(specs []workflowSpec, module moduleInfo, importPath string) (sharedScan, error) {
	result := sharedScan{ownChild: map[string]bool{}}
	own, err := parseScanPackage(filepath.Dir(specs[0].File), importPath)
	if err != nil {
		return result, err
	}
	loaded := map[string]*scanPackage{}
	seen := map[*ast.FuncDecl]bool{}
	var queue []scanFunc
	candidate := false
	methods := &methodIndex{dir: filepath.Dir(specs[0].File), module: module, wanted: map[string]bool{}}
	enqueue := func(found []scanFunc) {
		for _, fn := range found {
			if !seen[fn.decl] {
				fn.candidate = candidate
				seen[fn.decl] = true
				queue = append(queue, fn)
				if candidate {
					result.candidateFiles = append(result.candidateFiles, fn.path)
				} else {
					result.files = append(result.files, fn.path)
				}
			}
		}
	}
	for _, spec := range specs {
		result.files = append(result.files, spec.File)
		enqueue(own.funcs[spec.FuncName])
	}
	for {
		if len(queue) == 0 {
			// 按语法可达的部分先走完，之后找到的都只是候选。
			candidate = true
			found := methods.find()
			for _, fn := range found {
				result.methodPackages = append(result.methodPackages, fn.pkg.path)
				result.sources = append(result.sources, fn.pkg.files...)
			}
			enqueue(found)
			if len(queue) == 0 {
				break
			}
		}
		fn := queue[0]
		queue = queue[1:]
		candidate = fn.candidate
		// qualifiers 是本文件的全部包名，imports 只含可以搬动函数的那些。
		imports, qualifiers := map[string]string{}, map[string]bool{}
		for _, spec := range fn.file.Imports {
			path, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				continue
			}
			dir, ok := module.sharedDir(path)
			name := path[strings.LastIndex(path, "/")+1:]
			switch {
			case spec.Name != nil:
				name = spec.Name.Name
			case ok:
				name = dirPackageName(dir)
			}
			qualifiers[name] = true
			if ok && path != importPath {
				imports[name] = path
			}
		}
		var walkErr error
		ast.Inspect(fn.decl.Body, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok || walkErr != nil {
				return walkErr == nil
			}
			switch callee := ast.Unparen(unwrapTypeArgs(call.Fun)).(type) {
			case *ast.Ident:
				found := fn.pkg.funcs[callee.Name]
				enqueue(found)
				if len(found) == 0 && fn.pkg != own && isChildBridgeName(callee.Name) {
					result.ownChild[fn.pkg.path] = true
				}
			case *ast.SelectorExpr:
				root, ok := callee.X.(*ast.Ident)
				if !ok || root.Obj != nil || imports[root.Name] == "" {
					enqueue(fn.pkg.methods[callee.Sel.Name])
					if !ok || root.Obj != nil || !qualifiers[root.Name] {
						methods.wanted[callee.Sel.Name] = true
					}
					break
				}
				path := imports[root.Name]
				target := loaded[path]
				if target == nil {
					dir, _ := module.sharedDir(path)
					if target, walkErr = parseScanPackage(dir, path); walkErr != nil {
						return false
					}
					loaded[path] = target
				}
				if found := target.funcs[callee.Sel.Name]; len(found) > 0 {
					if !candidate && !slices.Contains(result.packages, path) {
						result.packages = append(result.packages, path)
					}
					if !slices.Contains(result.sources, target.files[0]) {
						result.sources = append(result.sources, target.files...)
					}
					enqueue(found)
				}
			}
			return true
		})
		if walkErr != nil {
			return result, walkErr
		}
	}
	result.methodPackages = sortedUnique(result.methodPackages)
	result.sources = sortedUnique(result.sources)
	result.files, result.candidateFiles = sortedUnique(result.files), sortedUnique(result.candidateFiles)
	slices.Sort(result.packages)
	return result, nil
}

// movedSources 是搬动的结果；没有搬动时只有入口文件。
type movedSources struct {
	// files 是改写过的 Workflow 包源文件与内存文件（绝对路径 → 内容），含入口文件。
	files map[string][]byte
	// aliases 是各参与文件统一使用的 import 别名 → path。翻译器只按入口文件的 import 书写包名，其余的从这里取。
	aliases map[string]string
	// localName 是 Workflow 包在程序里的名字，为空时用包名。它与参与文件用到的某个包重名时另取一个名字，两个包的
	// 类型与 Activity 符号才分得开。
	localName string
	// origins 是内存文件 → 原文件。
	origins map[string]string
	// names 是搬动后的函数名 → 原来的「包名.函数名」。
	names map[string]string
}

// load 对搬动后的 Workflow 包做类型检查。
func (m *movedSources) load(loader *packageLoader, filename, dir string) (loadedPackage, error) {
	pkg, err := loader.loadPackage(m.files, filename, dir)
	// 搬动后部分 import 不再使用；原来的源码在 loadSharedPackages 里已经检查过。
	pkg.typeErrors = slices.DeleteFunc(pkg.typeErrors, func(e gotypes.Error) bool {
		_, edited := m.files[e.Fset.Position(e.Pos).Filename]
		return edited && strings.Contains(e.Msg, "imported") && strings.Contains(e.Msg, "not used")
	})
	return pkg, err
}

// restore 把错误信息里的内存文件路径与改名后的函数名换回原样。内存文件的列号与原文件不同，一并去掉。
func (m *movedSources) restore(err error) error {
	if len(m.origins) == 0 {
		return err
	}
	message := err.Error()
	for virtual, origin := range m.origins {
		for _, pair := range [][2]string{{virtual, origin}, {filepath.Base(virtual), filepath.Base(origin)}} {
			column := regexp.MustCompile(regexp.QuoteMeta(pair[0]) + `(:\d+):\d+`)
			message = column.ReplaceAllString(message, strings.ReplaceAll(pair[1], "$", "$$")+"${1}")
			message = strings.ReplaceAll(message, pair[0], pair[1])
		}
	}
	// 较长的名字在前：tenutoShared_lib_Run 是 tenutoShared_lib_RunAll 的前缀。
	names := slices.SortedFunc(maps.Keys(m.names), func(a, b string) int { return len(b) - len(a) })
	for _, name := range names {
		message = strings.ReplaceAll(message, name, m.names[name])
	}
	return errors.New(message)
}

// moveEdit 是一处改写；import 别名在全部改写收集完之后才确定，文本因此延后生成。
type moveEdit struct {
	start, end int
	text       func() string
}

type movedFunc struct {
	pkg  *packages.Package
	file *ast.File
	decl *ast.FuncDecl
}

// sharedPackages 是 Workflow 包与它调用到的其他包的类型检查结果，包里的各条 Workflow 共用。
type sharedPackages struct {
	dir    string // Workflow 包的目录
	fset   *token.FileSet
	module moduleInfo
	// own 是 Workflow 包。
	own       *packages.Package
	contracts map[string][]Contract
	types     *DeclaredTypes
	// funcs 按「包路径.funcKey」索引各包的手写函数。两个包的类型对象不能互相比较，一律按这个键查找。
	funcs map[string]movedFunc
	// loaded 按 import path 索引已经加载的包。
	loaded map[string]*packages.Package
}

// mover 是一条 Workflow 的一次搬动。
type mover struct {
	*sharedPackages
	// reached 是可达的函数。
	reached map[*ast.FuncDecl]bool
	// renamed 是被搬动的函数与方法：「包路径.funcKey」→ 新名字。
	renamed map[string]string
	// imported 是参与文件与改写涉及的 import path → 真实包名，aliases 是它们的统一别名。
	imported, aliases map[string]string
	// edits 是改写结果的路径 → 对源文件的改写。
	edits map[string][]moveEdit
	// needs 是各文件改写后引用到的 import path，文件没有导入时补上。
	needs map[string]map[string]bool
	err   error
}

// loadSharedPackages 加载 Workflow 包与 plan.shared，源码有类型错误时返回错误。
func loadSharedPackages(plan Plan) (*sharedPackages, error) {
	module, err := findModule(plan.Dir)
	if err != nil {
		return nil, err
	}
	s := &sharedPackages{dir: plan.Dir, fset: token.NewFileSet(), module: module, contracts: plan.Contracts, types: plan.Types,
		funcs: map[string]movedFunc{}, loaded: map[string]*packages.Package{}}
	if err := s.load(append([]string{"."}, plan.shared...)...); err != nil {
		return nil, err
	}
	if s.own = s.loaded[plan.ImportPath]; s.own == nil {
		return nil, fmt.Errorf("%s: 没有加载到包 %s", plan.Dir, plan.ImportPath)
	}
	return s, nil
}

// watchFiles 返回已经加载的包的手写源文件；方法所在的包要到类型检查之后才知道，Scan 没有列出它们。
func (s *sharedPackages) watchFiles() []string {
	var files []string
	for _, pkg := range s.loaded {
		for _, name := range pkg.GoFiles {
			if !IsGeneratedFileName(filepath.Base(name)) {
				files = append(files, name)
			}
		}
	}
	return files
}

// load 类型检查 patterns 指的包并登记它们的手写函数。
func (s *sharedPackages) load(patterns ...string) error {
	loaded, err := packages.Load(&packages.Config{
		Dir:  s.dir,
		Fset: s.fset,
		Mode: packages.NeedName | packages.NeedFiles | packages.NeedSyntax | packages.NeedTypes | packages.NeedTypesInfo |
			packages.NeedImports,
	}, patterns...)
	if err != nil {
		return err
	}
	var typeErrors []error
	for _, pkg := range loaded {
		if pkg.TypesInfo == nil {
			return fmt.Errorf("加载包 %s 失败: %v", pkg.PkgPath, pkg.Errors)
		}
		s.loaded[pkg.PkgPath] = pkg
		typeErrors = append(typeErrors, sourceTypeErrors(pkg.Syntax, pkg.TypeErrors))
		for _, file := range pkg.Syntax {
			if ast.IsGenerated(file) || IsGeneratedFileName(filepath.Base(s.filename(file))) {
				continue
			}
			for _, declaration := range file.Decls {
				if fn, ok := declaration.(*ast.FuncDecl); ok && fn.Body != nil {
					s.funcs[pkg.PkgPath+"."+funcKey(fn)] = movedFunc{pkg: pkg, file: file, decl: fn}
				}
			}
		}
	}
	return errors.Join(typeErrors...)
}

// move 按类型信息找出 spec 实际可达的其他包函数并搬进 Workflow 包，各参与文件的 import 改用统一的别名。没有要搬的
// 函数、参与文件的包名也与翻译器一致时返回 nil。
func (s *sharedPackages) move(spec workflowSpec, activityImpls map[string]string) (*movedSources, error) {
	m := &mover{sharedPackages: s, reached: map[*ast.FuncDecl]bool{}, renamed: map[string]string{},
		imported: map[string]string{}, aliases: map[string]string{},
		edits: map[string][]moveEdit{}, needs: map[string]map[string]bool{}}
	shared, err := m.reach(spec.FuncName, activityImpls)
	if err != nil {
		return nil, err
	}
	entry, own := m.ownFiles(spec)
	if entry == nil {
		return nil, fmt.Errorf("%s: 类型检查没有包含这个文件", spec.File)
	}
	if len(shared) == 0 && !namesDiffer(m.own.Types, m.own.TypesInfo, m.module.Path, entry, own) {
		return nil, nil
	}
	return m.rewrite(shared, entry, own)
}

// ownFiles 返回 Workflow 包里参与翻译的文件：入口文件与含可达函数的文件。
func (m *mover) ownFiles(spec workflowSpec) (entry *ast.File, files []*ast.File) {
	for _, file := range m.own.Syntax {
		isEntry := filepath.Join(m.dir, filepath.Base(m.filename(file))) == filepath.Clean(spec.File)
		if isEntry {
			entry = file
		}
		if isEntry || slices.ContainsFunc(file.Decls, func(d ast.Decl) bool {
			fn, ok := d.(*ast.FuncDecl)
			return ok && m.reached[fn]
		}) {
			files = append(files, file)
		}
	}
	return entry, files
}

// namesDiffer 判断 files 里的包名是否与翻译器的书写方式不一致：翻译器按入口文件的 import 别名书写包名，入口没有导入
// 的包用真实包名，与 Workflow 包同名的包一律写成 Workflow 包的名字。别名与此不同，或两个包落到同一个名字上时，
// 程序里的类型名与类型表对不上、两个 Activity 共用一个符号，需要统一别名。宿主包与标准库按路径识别，不在此列。
func namesDiffer(own *gotypes.Package, info *gotypes.Info, modulePath string, entry *ast.File, files []*ast.File) bool {
	entryAlias := map[string]string{}
	for _, spec := range entry.Imports {
		if name := importedName(info, spec); name != nil && entryAlias[name.Imported().Path()] == "" {
			entryAlias[name.Imported().Path()] = name.Name()
		}
	}
	paths := map[string]string{}
	for _, file := range append([]*ast.File{entry}, files...) {
		for _, spec := range file.Imports {
			name := importedName(info, spec)
			if name == nil {
				continue
			}
			path := name.Imported().Path()
			inModule := path == modulePath || strings.HasPrefix(path, modulePath+"/")
			if slices.Contains(hostPackages, path) || isStdImportPath(path) && !inModule {
				continue
			}
			want := entryAlias[path]
			if want == "" {
				want = name.Imported().Name()
			}
			if other, taken := paths[want]; name.Name() != want || taken && other != path {
				return true
			}
			paths[want] = path
			if name.Imported().Name() == own.Name() && name.Name() != own.Name() ||
				name.Name() == own.Name() && sharesExportedName(own, name.Imported()) {
				return true
			}
		}
	}
	return false
}

// sharesExportedName 判断 imported 的某个导出名在 own 里是否也有声明。类型可能只由推断得到，源码里不出现，
// 所以比较整个包。
func sharesExportedName(own, imported *gotypes.Package) bool {
	return slices.ContainsFunc(imported.Scope().Names(), func(name string) bool {
		return ast.IsExported(name) && own.Scope().Lookup(name) != nil
	})
}

// filename 是文件的路径；Workflow 包的文件按 Plan 的目录书写，在 rewrite 里换算。
func (s *sharedPackages) filename(file *ast.File) string {
	return s.fset.Position(file.FileStart).Filename
}

// reach 从 Workflow 函数出发沿调用关系找出可达函数，返回其中要搬动的：其他包的函数，movesMethod 选中的方法。
func (m *mover) reach(entry string, activityImpls map[string]string) ([]movedFunc, error) {
	first, ok := m.funcs[m.own.PkgPath+"."+entry]
	if !ok {
		return nil, fmt.Errorf("%s: 找不到函数 %s", m.own.PkgPath, entry)
	}
	m.reached[first.decl] = true
	queue := []movedFunc{first}
	var shared []movedFunc
	var walkErr error
	for len(queue) > 0 && walkErr == nil {
		current := queue[0]
		queue = queue[1:]
		ast.Inspect(current.decl.Body, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok || walkErr != nil {
				return walkErr == nil
			}
			callee := ast.Unparen(unwrapTypeArgs(call.Fun))
			fn := calledFunc(current.pkg.TypesInfo, callee)
			if fn == nil || fn.Pkg() == nil {
				return true
			}
			if m.types.binds(current.pkg.TypesInfo, callee, fn) {
				return true
			}
			path, key := fn.Pkg().Path(), fn.Name()
			moves, refusal := path != m.own.PkgPath, ""
			if recv := fn.Signature().Recv(); recv != nil {
				named, ok := gotypes.Unalias(derefType(recv.Type())).(*gotypes.Named)
				if !ok {
					return true
				}
				selector, ok := callee.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				if moves = movesMethod(current.pkg.TypesInfo, selector, fn, m.own.PkgPath); moves {
					// 搬不动的方法原样留下，由 workflowHelpers 或翻译器拒绝。
					if !movableMethod(current.pkg.TypesInfo, selector) {
						return true
					}
					refusal = callRefusal(current.pkg.TypesInfo, call, selector)
				}
				key = named.Obj().Name() + "." + key
			}
			// 生成的桥不搬动，不为它加载契约包。
			generated := IsGeneratedFileName(filepath.Base(m.fset.Position(fn.Pos()).Filename))
			if _, inModule := m.module.sharedDir(path); inModule && !generated && m.loaded[path] == nil {
				if walkErr = m.load(path); walkErr != nil {
					return false
				}
			}
			target, ok := m.funcs[path+"."+key]
			if !ok || activityImpls[path+"."+key] != "" {
				return true
			}
			if refusal != "" {
				walkErr = fmt.Errorf("%s: 不能这样调用方法 %s.%s：%s", m.fset.Position(call.Pos()), fn.Pkg().Name(), key, refusal)
				return false
			}
			// 本包值接收者的方法可能先被直接调用，后来又经指针调用。
			if m.reached[target.decl] && (!moves || m.renamed[path+"."+key] != "") {
				return true
			}
			if moves {
				annotations, err := declarationAnnotations(m.fset, target.decl.Doc)
				if err != nil {
					walkErr = err
					return false
				}
				if slices.ContainsFunc(annotations, func(a annotationEntry) bool { return a.Kind == "Workflow" }) {
					walkErr = fmt.Errorf("%s: 不能直接调用 @Workflow 函数 %s.%s；启动子 Workflow 用生成的桥 %s.ExecuteXxxChild",
						m.fset.Position(call.Pos()), fn.Pkg().Name(), key, fn.Pkg().Name())
					return false
				}
				m.renamed[path+"."+key] = m.newName(path, key)
				shared = append(shared, target)
			}
			m.reached[target.decl] = true
			queue = append(queue, target)
			return true
		})
	}
	return shared, walkErr
}

// calledFunc 返回调用目标的函数或方法对象。
func calledFunc(info *gotypes.Info, callee ast.Expr) *gotypes.Func {
	var obj gotypes.Object
	switch x := callee.(type) {
	case *ast.Ident:
		obj = info.Uses[x]
	case *ast.SelectorExpr:
		obj = info.Uses[x.Sel]
	}
	fn, _ := obj.(*gotypes.Func)
	return fn
}

// activityImpl 返回其他包里名为 name 的 @Activity 实现。
func (m *mover) activityImpl(path, name string) *Contract {
	if path == m.own.PkgPath {
		return nil
	}
	if contract, ok := indexActivityImplementations(m.contracts[path])[name]; ok {
		return &contract
	}
	return nil
}

func (m *mover) newName(path, name string) string {
	relative := strings.TrimPrefix(strings.TrimPrefix(path, m.module.Path), "/")
	relative = strings.Map(func(r rune) rune {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			return r
		}
		return '_'
	}, relative)
	// 函数 T_M 与方法 T.M 拼出同一个名字。
	base := "tenutoShared_" + relative + "_" + strings.ReplaceAll(name, ".", "_")
	unique := base
	for n := 2; slices.Contains(slices.Collect(maps.Values(m.renamed)), unique); n++ {
		unique = base + "_" + strconv.Itoa(n)
	}
	return unique
}

// rewrite 改写参与翻译的文件：要搬动的函数所在的文件生成内存文件，Workflow 包里含可达函数的文件改写调用与 import 别名。
// 本包的方法也搬进内存文件，原来的声明留在原处：包里其他代码可能调用它，或靠它实现接口。
func (m *mover) rewrite(shared []movedFunc, entry *ast.File, own []*ast.File) (*movedSources, error) {
	moved := &movedSources{files: map[string][]byte{}, aliases: map[string]string{}, origins: map[string]string{}, names: map[string]string{}}
	// files 是改写结果的路径 → 源文件；本包的一个文件可能既改写自己，又生成内存文件。
	files, movedFrom := map[string]movedFunc{}, map[string]movedFunc{}
	for _, fn := range shared {
		movedFrom[m.filename(fn.file)] = fn
		moved.names[m.renamed[fn.pkg.PkgPath+"."+funcKey(fn.decl)]] = fn.pkg.Name + "." + funcKey(fn.decl)
	}
	for index, origin := range slices.Sorted(maps.Keys(movedFrom)) {
		// 文件名不能像生成文件（IsGeneratedFileName），也不带包名（可能凑成构建约束后缀）。
		target := filepath.Join(m.dir, fmt.Sprintf("tenuto_shared_%d.go", index))
		files[target] = movedFrom[origin]
		moved.origins[target] = origin
	}
	for _, file := range own {
		files[filepath.Join(m.dir, filepath.Base(m.filename(file)))] = movedFunc{pkg: m.own, file: file}
	}

	// local 是参与翻译的代码里声明的名字，import 别名要避开它们与 Workflow 包的包级名字。
	local := map[string]bool{}
	for _, name := range m.own.Types.Scope().Names() {
		local[name] = true
	}
	entryAlias := map[string]string{}
	targets := slices.Sorted(maps.Keys(files))
	for _, target := range targets {
		source := files[target]
		info := source.pkg.TypesInfo
		for _, spec := range source.file.Imports {
			name := importedName(info, spec)
			if name == nil {
				continue
			}
			path := name.Imported().Path()
			m.imported[path] = name.Imported().Name()
			if source.file == entry && entryAlias[path] == "" {
				entryAlias[path] = name.Name()
			}
		}
		ast.Inspect(source.file, func(node ast.Node) bool {
			if fn, ok := node.(*ast.FuncDecl); ok && source.pkg != m.own && !m.reached[fn] {
				return false
			}
			if ident, ok := node.(*ast.Ident); ok {
				switch obj := info.Defs[ident].(type) {
				case *gotypes.Var:
					if !obj.IsField() {
						local[ident.Name] = true
					}
				case *gotypes.Const, *gotypes.TypeName:
					local[ident.Name] = true
				}
			}
			return true
		})
	}

	for _, target := range targets {
		if moved.origins[target] == "" {
			m.rewriteOwn(target, files[target])
		} else {
			m.rewriteShared(target, files[target])
		}
		if m.err != nil {
			return nil, m.err
		}
	}
	m.assignAliases(entryAlias, local)
	for path, alias := range m.aliases {
		// sdk/workflow 由 canonicalWorkflowImport 改回包名，翻译器不需要另一个名字。
		if path != workflowSDKPath {
			moved.aliases[alias] = path
		}
		if path != m.own.PkgPath && (alias == m.own.Name || m.imported[path] == m.own.Name) {
			moved.localName = m.own.Name + "2"
		}
	}
	for n := 3; moved.localName != "" && local[moved.localName]; n++ {
		moved.localName = m.own.Name + strconv.Itoa(n)
	}

	for _, target := range targets {
		if err := m.rewriteImports(target, files[target]); err != nil {
			return nil, err
		}
		src, err := os.ReadFile(m.filename(files[target].file))
		if err != nil {
			return nil, err
		}
		var edits []sourceEdit
		for _, edit := range m.edits[target] {
			edits = append(edits, sourceEdit{start: edit.start, end: edit.end, text: edit.text()})
		}
		moved.files[target] = applyEdits(src, edits)
	}
	return moved, nil
}

// importedName 返回 import 声明引入的包名对象；空白导入、点导入返回 nil。
func importedName(info *gotypes.Info, spec *ast.ImportSpec) *gotypes.PkgName {
	object := info.Implicits[spec]
	if spec.Name != nil {
		object = info.Defs[spec.Name]
	}
	name, _ := object.(*gotypes.PkgName)
	if name == nil || name.Name() == "_" || name.Name() == "." {
		return nil
	}
	return name
}

// assignAliases 给每个 import path 定一个别名，所有参与文件都用它：别名进入产物，两个文件用不同别名调用同一个
// Activity 会得到两个符号。入口文件导入的包沿用入口的别名并优先分配，其余用真实包名；重名按 import path 顺序加数字后缀。
func (m *mover) assignAliases(entryAlias map[string]string, local map[string]bool) {
	paths := slices.Sorted(maps.Keys(m.imported))
	slices.SortStableFunc(paths, func(a, b string) int {
		rank := func(path string) int {
			if entryAlias[path] != "" {
				return 0
			}
			return 1
		}
		return rank(a) - rank(b)
	})
	for _, path := range paths {
		base := entryAlias[path]
		if base == "" {
			base = m.imported[path]
		}
		alias := base
		// sdk/workflow 的名字由 canonicalWorkflowImport 处理。
		for n := 2; path != workflowSDKPath && local[alias]; n++ {
			alias = base + strconv.Itoa(n)
		}
		local[alias] = true
		m.aliases[path] = alias
	}
}

func (m *mover) offset(pos token.Pos) int {
	return m.fset.File(pos).Offset(pos)
}

func (m *mover) edit(target string, from, to token.Pos, text func() string) {
	m.edits[target] = append(m.edits[target], moveEdit{start: m.offset(from), end: m.offset(to), text: text})
}

func (m *mover) replace(target string, node ast.Node, text string) {
	m.edit(target, node.Pos(), node.End(), func() string { return text })
}

// refer 记录 target 改写后引用了 pkg。
func (m *mover) refer(target string, pkg *gotypes.Package) {
	m.imported[pkg.Path()] = pkg.Name()
	if m.needs[target] == nil {
		m.needs[target] = map[string]bool{}
	}
	m.needs[target][pkg.Path()] = true
}

func (m *mover) fail(node ast.Node, err func(pos token.Position) error) {
	if m.err == nil {
		m.err = err(m.fset.Position(node.Pos()))
	}
}

// rewritePackageName 处理指向导入包的标识符：按统一的别名书写。
func (m *mover) rewritePackageName(target string, ident *ast.Ident, name *gotypes.PkgName) {
	path := name.Imported().Path()
	m.edit(target, ident.Pos(), ident.End(), func() string { return m.aliases[path] })
}

// sharedCall 把 `pkg.F(...)` 形式的共用函数调用改成搬动后的名字。`pkg.F` 跨行时换行移到左括号之后，行号不变；
// 留在名字后面会被 Go 当作语句结束。
func (m *mover) sharedCall(target string, info *gotypes.Info, call *ast.CallExpr, selector *ast.SelectorExpr) bool {
	fn, ok := info.Uses[selector.Sel].(*gotypes.Func)
	if !ok || fn.Pkg() == nil || fn.Signature().Recv() != nil {
		return false
	}
	name, ok := m.renamed[fn.Pkg().Path()+"."+fn.Name()]
	if ok {
		m.replace(target, selector, name)
		if lines := m.fset.Position(selector.End()).Line - m.fset.Position(selector.Pos()).Line; lines > 0 {
			m.edit(target, call.Lparen+1, call.Lparen+1, func() string { return strings.Repeat("\n", lines) })
		}
	}
	return ok
}

// rewriteOwn 改写 Workflow 包的文件：可达函数里的共用函数与方法调用，以及全文件的 import 别名。
func (m *mover) rewriteOwn(target string, source movedFunc) {
	for _, declaration := range source.file.Decls {
		if gen, ok := declaration.(*ast.GenDecl); ok && gen.Tok == token.IMPORT {
			continue
		}
		m.rewriteOwnDecl(target, declaration)
	}
}

func (m *mover) rewriteOwnDecl(target string, declaration ast.Decl) {
	info := m.own.TypesInfo
	fn, ok := declaration.(*ast.FuncDecl)
	reached := ok && m.reached[fn]
	callees := map[ast.Expr]*ast.CallExpr{}
	ast.Inspect(declaration, func(node ast.Node) bool {
		switch x := node.(type) {
		case *ast.CallExpr:
			callees[ast.Unparen(unwrapTypeArgs(x.Fun))] = x
		case *ast.SelectorExpr:
			if reached && callees[x] != nil {
				if m.sharedCall(target, info, callees[x], x) {
					return false
				}
				// 接收者表达式里可能还有要改写的内容，继续向下走。
				m.methodCall(target, info, callees[x], x)
			}
		case *ast.Ident:
			if name, ok := info.Uses[x].(*gotypes.PkgName); ok {
				m.rewritePackageName(target, x, name)
			}
		}
		return true
	})
}

// rewriteShared 把源文件改成 Workflow 包里的内存文件：没有搬动的声明换成空格，搬动的函数改名，其他包的还要给它本包的
// 名字加上包限定。
func (m *mover) rewriteShared(target string, source movedFunc) {
	m.replace(target, source.file.Name, m.own.Name)
	src, err := os.ReadFile(m.filename(source.file))
	if err != nil {
		m.err = err
		return
	}
	for _, declaration := range source.file.Decls {
		if gen, ok := declaration.(*ast.GenDecl); ok && gen.Tok == token.IMPORT {
			continue
		}
		fn, ok := declaration.(*ast.FuncDecl)
		name := ""
		if ok && m.reached[fn] {
			name = m.renamed[source.pkg.PkgPath+"."+funcKey(fn)]
		}
		if name != "" {
			if fn.Recv == nil {
				m.replace(target, fn.Name, name)
			} else {
				m.methodDecl(target, src, fn, name)
			}
			if source.pkg == m.own {
				m.rewriteOwnDecl(target, fn)
			} else {
				m.rewriteBody(target, source.pkg, fn)
			}
			continue
		}
		start := declaration.Pos()
		if docs := declarationDocs(declaration); len(docs) > 0 && docs[0] != nil {
			start = docs[0].Pos()
		}
		blank := []byte(string(src[m.offset(start):m.offset(declaration.End())]))
		for i, b := range blank {
			if b != '\n' {
				blank[i] = ' '
			}
		}
		m.edit(target, start, declaration.End(), func() string { return string(blank) })
	}
}

// rewriteBody 改写被搬动的函数。按类型信息决定每个标识符指向什么，字段名与局部名不动。
func (m *mover) rewriteBody(target string, pkg *packages.Package, decl *ast.FuncDecl) {
	info := pkg.TypesInfo
	callees, markers := map[ast.Expr]*ast.CallExpr{}, map[ast.Expr]bool{}
	ast.Inspect(decl, func(node ast.Node) bool {
		if m.err != nil {
			return false
		}
		switch x := node.(type) {
		case *ast.CallExpr:
			callee := ast.Unparen(unwrapTypeArgs(x.Fun))
			callees[callee] = x
			if isWorkflowFunc(info, callee, "ExecuteActivity") && len(x.Args) >= 2 {
				for _, expr := range markerChain(x.Args[1]) {
					markers[expr] = true
				}
			}
		case *ast.SelectorExpr:
			if callees[x] != nil && m.sharedCall(target, info, callees[x], x) {
				return false
			}
			if callees[x] != nil && m.methodCall(target, info, callees[x], x) {
				return true
			}
			// 导出的方法留给 workflowHelpers 拒绝；未导出的搬动后只剩类型错误，在这里报。
			if selection := info.Selections[x]; selection != nil && selection.Kind() != gotypes.FieldVal {
				if method := selection.Obj(); method.Pkg() != nil && !method.Exported() && method.Pkg().Path() != m.own.PkgPath {
					m.fail(x, func(pos token.Position) error {
						return foreignMethodError(pos, method, methodRefusal(selection, callees[x] != nil))
					})
				}
			}
		case *ast.Ident:
			m.rewriteIdent(target, pkg, decl, x, callees[x] != nil, markers[x])
		}
		return true
	})
}

func (m *mover) rewriteIdent(target string, pkg *packages.Package, decl *ast.FuncDecl, ident *ast.Ident, callee, marker bool) {
	object := pkg.TypesInfo.Uses[ident]
	if name, ok := object.(*gotypes.PkgName); ok {
		m.rewritePackageName(target, ident, name)
		return
	}
	if object == nil || object.Pkg() == nil {
		return
	}
	unexported := func(kind string) {
		m.fail(ident, func(pos token.Position) error {
			return fmt.Errorf("%s: 共用函数里用到了 %s 包未导出的%s %s；共用函数翻译进 Workflow 包后访问不到它，导出它（首字母大写）",
				pos, object.Pkg().Name(), kind, ident.Name)
		})
	}
	if field, ok := object.(*gotypes.Var); ok && field.IsField() {
		// 函数里就地声明的结构体随函数一起搬动。
		if !field.Exported() && !(decl.Pos() <= field.Pos() && field.Pos() < decl.End() && field.Pkg().Path() == pkg.PkgPath) {
			unexported("字段")
		}
		return
	}
	if object.Parent() != object.Pkg().Scope() {
		return
	}
	if fn, ok := object.(*gotypes.Func); ok && callee {
		if name, ok := m.renamed[fn.Pkg().Path()+"."+fn.Name()]; ok {
			m.replace(target, ident, name)
			return
		}
	}
	if object.Pkg().Path() != pkg.PkgPath {
		return
	}
	qualify := func() {
		m.refer(target, object.Pkg())
		path := object.Pkg().Path()
		m.edit(target, ident.Pos(), ident.Pos(), func() string { return m.aliases[path] + "." })
	}
	switch obj := object.(type) {
	case *gotypes.Func:
		switch contract := m.activityImpl(pkg.PkgPath, obj.Name()); {
		case !callee && !marker:
			m.fail(ident, func(pos token.Position) error { return foreignFuncValueError(pos, pkg.Name+"."+ident.Name) })
		case obj.Exported():
			qualify()
		case contract != nil && callee:
			m.fail(ident, func(pos token.Position) error {
				return fmt.Errorf("%s: 直接调用了 @Activity 实现 %s；activity 只能通过生成的桥 %s.%s 调度", pos, contract.Type, pkg.Name, contract.CallName)
			})
		default:
			unexported("函数")
		}
	case *gotypes.Const:
		if obj.Exported() {
			qualify()
			return
		}
		m.rewriteConst(target, ident, obj)
	case *gotypes.TypeName:
		if !obj.Exported() {
			unexported("类型")
			return
		}
		qualify()
	case *gotypes.Var:
		// svc.Svc.Do 这样的 marker 以包级变量开头。
		if marker {
			if obj.Exported() {
				qualify()
			} else {
				unexported("变量")
			}
			return
		}
		if isBoundVar(obj) {
			qualify()
			return
		}
		m.fail(ident, func(pos token.Position) error { return foreignVariableError(pos, pkg.Name+"."+ident.Name) })
	}
}

// rewriteConst 把本包未导出的常量写成字面量。
func (m *mover) rewriteConst(target string, ident *ast.Ident, obj *gotypes.Const) {
	// 常量的具名类型可能来自另一个包（time.Duration），别名在之后确定。
	var typePackage *gotypes.Package
	text, ok := constLiteralText(obj, func(named *gotypes.TypeName) (string, bool) {
		if named.Pkg() == nil || !named.Exported() {
			return "", false
		}
		typePackage = named.Pkg()
		return "\x00", true
	})
	if !ok {
		m.fail(ident, func(pos token.Position) error {
			return fmt.Errorf("%s: 常量 %s 的类型 %s 写不进 Workflow 包；导出这个类型与常量", pos, ident.Name, obj.Type())
		})
		return
	}
	// 负数加括号：x-limit 不能变成 x--1。
	if strings.HasPrefix(text, "-") {
		text = "(" + text + ")"
	}
	if typePackage == nil {
		m.replace(target, ident, text)
		return
	}
	m.refer(target, typePackage)
	path := typePackage.Path()
	m.edit(target, ident.Pos(), ident.End(), func() string { return strings.Replace(text, "\x00", m.aliases[path]+".", 1) })
}

// rewriteImports 按统一别名改写 import 声明，并补上改写后引用到而文件没有导入的包。改写后不再使用的 import 保留，
// 类型检查忽略这类错误（见 workflowHelpers）。
func (m *mover) rewriteImports(target string, source movedFunc) error {
	imported := map[string]bool{}
	for _, spec := range source.file.Imports {
		name := importedName(source.pkg.TypesInfo, spec)
		if name == nil {
			continue
		}
		path := name.Imported().Path()
		alias := m.aliases[path]
		// 同一个包导入了两次时只留一个名字。
		if imported[path] {
			alias = "_"
		}
		imported[path] = true
		switch {
		case spec.Name != nil:
			m.replace(target, spec.Name, alias)
		case alias != name.Name():
			m.edit(target, spec.Path.Pos(), spec.Path.Pos(), func() string { return alias + " " })
		}
	}
	var specs []string
	for _, path := range slices.Sorted(maps.Keys(m.needs[target])) {
		if !imported[path] && path != m.own.PkgPath {
			specs = append(specs, m.aliases[path]+" "+strconv.Quote(path))
		}
	}
	if len(specs) == 0 {
		return nil
	}
	edit, err := importEdit(m.fset, source.file, target, specs...)
	if err != nil {
		return err
	}
	// 放在最前：与同一位置的别名插入相比，新增的 import 在前。
	m.edits[target] = append([]moveEdit{{start: edit.start, end: edit.end, text: func() string { return edit.text }}}, m.edits[target]...)
	return nil
}

// markerChain 是 Activity 参数的每一层选择器（svc.Svc.Do、svc.Svc、svc）：整个表达式只用来指名 Activity，里面的
// 变量与方法不按读取和调用检查。
func markerChain(expr ast.Expr) []ast.Expr {
	chain := []ast.Expr{expr}
	for {
		switch x := expr.(type) {
		case *ast.SelectorExpr:
			expr = x.X
		case *ast.ParenExpr:
			expr = x.X
		case *ast.IndexExpr:
			expr = x.X
		default:
			return chain
		}
		chain = append(chain, expr)
	}
}

func foreignVariableError(pos token.Position, name string) error {
	return fmt.Errorf("%s: 其他包的变量 %s 在 Workflow 里读不到：Workflow 程序里没有包级变量；改成常量，或作为参数传入", pos, name)
}

func foreignFuncValueError(pos token.Position, name string) error {
	return fmt.Errorf("%s: 其他包的函数 %s 不能作为值使用：Workflow 程序只包含被调用的函数；需要函数值时写闭包 func(...) { ... %s(...) ... }", pos, name, name)
}

func foreignMethodError(pos token.Position, method gotypes.Object, reason string) error {
	return fmt.Errorf("%s: 不能这样使用其他包 %s 的方法 %s：%s", pos, method.Pkg().Path(), method.Name(), reason)
}
