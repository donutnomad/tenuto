package sdkgen

import (
	"errors"
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	gotypes "go/types"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/donutnomad/wlang/go2wlang"
	"golang.org/x/tools/go/packages"
)

// packageLoader 供一次生成共用：同一份源码改写几次、检查几次，依赖只问一次 go 命令，类型取自编译缓存的导出数据。
// packages.Load 遇到 Overlay 会把全部依赖从源码重新检查一遍，一次生成要付好几次这个代价。磁盘上的源码变化后
// 要换一个新的 packageLoader。
type packageLoader struct {
	// declared 是这次生成可以调用的声明类型。
	declared *DeclaredTypes
	fset     *token.FileSet
	packages map[string]*packages.Package
	importer gotypes.Importer
}

func newPackageLoader() *packageLoader {
	l := &packageLoader{fset: token.NewFileSet(), packages: map[string]*packages.Package{}}
	l.importer = importer.ForCompiler(l.fset, "gc", func(path string) (io.ReadCloser, error) {
		pkg := l.packages[path]
		if pkg == nil || pkg.ExportFile == "" {
			return nil, fmt.Errorf("no required module provides package %s", path)
		}
		return os.Open(pkg.ExportFile)
	})
	return l
}

// load 从源码检查 dir 里的包，overlay（绝对路径 → 内容）覆盖或补充磁盘上的文件。源码有语法错误，或有依赖编译不过、
// 没有导出数据时返回 false，由 packages.Load 处理。
func (l *packageLoader) load(dir string, overlay map[string][]byte) (loadedPackage, bool) {
	dir = filepath.Clean(dir)
	var imports []string
	names := slices.Sorted(maps.Keys(overlay))
	for _, name := range names {
		imports = append(imports, importPathsOf(overlay[name])...)
	}
	root, ok := l.resolve(dir, imports)
	if !ok {
		return loadedPackage{}, false
	}
	pkg := loadedPackage{fset: l.fset, path: root.PkgPath}
	// 只在 overlay 里的文件排在后面，例如从其他包搬进来的函数。
	inMemory := slices.DeleteFunc(names, func(name string) bool {
		return filepath.Dir(name) != dir || slices.Contains(root.CompiledGoFiles, name)
	})
	for _, name := range slices.Concat(root.CompiledGoFiles, inMemory) {
		var src any
		if content, ok := overlay[name]; ok {
			src = content
		}
		file, err := parser.ParseFile(l.fset, name, src, parser.AllErrors|parser.ParseComments)
		if err != nil {
			return loadedPackage{}, false
		}
		pkg.files = append(pkg.files, file)
	}
	pkg.info = &gotypes.Info{
		Types: map[ast.Expr]gotypes.TypeAndValue{}, Defs: map[*ast.Ident]gotypes.Object{}, Uses: map[*ast.Ident]gotypes.Object{},
		Implicits: map[ast.Node]gotypes.Object{}, Instances: map[*ast.Ident]gotypes.Instance{}, Scopes: map[ast.Node]*gotypes.Scope{},
		Selections: map[*ast.SelectorExpr]*gotypes.Selection{}, FileVersions: map[*ast.File]string{},
	}
	config := gotypes.Config{Sizes: root.TypesSizes, Importer: l.importer, Error: func(err error) {
		var typeError gotypes.Error
		if errors.As(err, &typeError) {
			pkg.typeErrors = append(pkg.typeErrors, typeError)
		}
	}}
	if root.Module != nil {
		pkg.modulePath = root.Module.Path
		if root.Module.GoVersion != "" {
			config.GoVersion = "go" + root.Module.GoVersion
		}
	}
	pkg.types, _ = config.Check(root.PkgPath, l.fset, pkg.files, pkg.info)
	return pkg, true
}

// resolve 返回 dir 里的包；它与 imports 的依赖都有导出数据时为 true。
func (l *packageLoader) resolve(dir string, imports []string) (*packages.Package, bool) {
	root := l.packageIn(dir)
	if root == nil || slices.ContainsFunc(imports, func(path string) bool { return l.packages[path] == nil }) {
		patterns := append([]string{"."}, imports...)
		slices.Sort(patterns)
		loaded, err := packages.Load(&packages.Config{
			Dir: dir,
			Mode: packages.NeedName | packages.NeedFiles | packages.NeedCompiledGoFiles | packages.NeedImports | packages.NeedDeps |
				packages.NeedExportFile | packages.NeedModule | packages.NeedTypesSizes,
		}, slices.Compact(patterns)...)
		if err != nil {
			return nil, false
		}
		packages.Visit(loaded, nil, func(pkg *packages.Package) {
			if l.packages[pkg.PkgPath] == nil {
				l.packages[pkg.PkgPath] = pkg
			}
		})
		if root = l.packageIn(dir); root == nil {
			return nil, false
		}
	}
	needed := slices.Collect(maps.Values(root.Imports))
	for _, path := range imports {
		if pkg := l.packages[path]; pkg != nil {
			needed = append(needed, pkg)
		}
	}
	complete := true
	packages.Visit(needed, nil, func(pkg *packages.Package) {
		complete = complete && (pkg.ExportFile != "" || pkg.PkgPath == "unsafe")
	})
	return root, complete
}

func (l *packageLoader) packageIn(dir string) *packages.Package {
	for _, pkg := range l.packages {
		if len(pkg.CompiledGoFiles) > 0 && filepath.Dir(pkg.CompiledGoFiles[0]) == dir {
			return pkg
		}
	}
	return nil
}

// translate 把 opts.Filename（内容 src）交给翻译器；包已经在这里检查过，翻译器不用再加载一遍。
func (l *packageLoader) translate(src []byte, opts go2wlang.Options) (*go2wlang.Result, error) {
	// 签名探测与 Workflow 的翻译用同一组类型，契约的 wire 结构才和 Program 里的描述符对得上。
	opts.OpaqueTypes, opts.BoundTypes = true, boundTypes(l.declared)
	if opts.Dir != "" {
		filename := opts.Filename
		if !filepath.IsAbs(filename) {
			filename = filepath.Join(opts.Dir, filename)
		}
		overlay := maps.Clone(opts.Overlay)
		if overlay == nil {
			overlay = map[string][]byte{}
		}
		overlay[filepath.Clean(filename)] = src
		if pkg, ok := l.load(opts.Dir, overlay); ok {
			opts.Package = &go2wlang.Package{Path: pkg.path, Fset: pkg.fset, Files: pkg.files, Info: pkg.info}
		}
	}
	result, err := go2wlang.TranslateFileDetailed(src, opts)
	// 翻译器只知道它读不进这个类型，不知道可以声明它的方法。
	if err != nil && strings.Contains(err.Error(), "type with its own JSON encoding") {
		err = fmt.Errorf("%w；或%s", err, declareHint)
	}
	return result, err
}

const declareHint = "在单独的声明包里用 @WorkflowType 列出要调用的方法，生成时带 -types <声明包目录>"
