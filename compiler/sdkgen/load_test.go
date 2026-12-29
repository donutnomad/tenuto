package sdkgen

import (
	gotypes "go/types"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// 一次生成里依赖只问一次 go 命令：PATH 清空后再检查改写过的源码与只在内存里的文件仍然成功。
// packages.Load 带 Overlay 时每次都把全部依赖从源码重新检查，生成与测试因此慢过一个数量级。
func TestPackageLoaderAsksGoOnce(t *testing.T) {
	dir, err := filepath.Abs(filepath.Join("testdata", "splitpkg"))
	if err != nil {
		t.Fatal(err)
	}
	entries, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil || len(entries) == 0 {
		t.Fatalf("no sources in %s: %v", dir, err)
	}
	src, err := os.ReadFile(entries[0])
	if err != nil {
		t.Fatal(err)
	}
	loader := newPackageLoader()
	first, ok := loader.load(dir, nil)
	if !ok {
		t.Fatal("first load failed")
	}
	t.Setenv("PATH", "")
	extra := filepath.Join(dir, "in_memory.go")
	second, ok := loader.load(dir, map[string][]byte{
		entries[0]: append(src, "\nfunc addedOnDisk() string { return addedInMemory() }\n"...),
		extra:      []byte("package " + first.types.Name() + "\n\nfunc addedInMemory() string { return undefinedName }\n"),
	})
	if !ok {
		t.Fatal("second load asked the go command again")
	}
	if len(second.files) != len(first.files)+1 || second.types.Scope().Lookup("addedOnDisk") == nil {
		t.Fatalf("loaded %d files, want %d with both added functions", len(second.files), len(first.files)+1)
	}
	// splitpkg 没有生成的桥，另有几处找不到 CallX。
	if !slices.ContainsFunc(second.typeErrors, func(e gotypes.Error) bool {
		return strings.Contains(e.Msg, "undefinedName") && e.Fset.Position(e.Pos).Filename == extra
	}) {
		t.Fatalf("type errors = %v, want undefinedName in %s", second.typeErrors, extra)
	}
}

// 依赖编译不过时没有导出数据，交给 packages.Load 从源码检查。
func TestPackageLoaderLeavesBrokenDependencies(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	for name, content := range map[string]string{
		"go.mod":        "module example.com/broken\n\ngo 1.25\n",
		"flow/flow.go":  "package flow\n\nimport \"example.com/broken/dep\"\n\nvar Value = dep.Value\n",
		"dep/dep.go":    "package dep\n\nvar Value = 1\n\nfunc bad() int { return \"text\" }\n",
		"fine/fine.go":  "package fine\n\nvar Value = 1\n",
		"other/main.go": "package other\n\nimport \"example.com/broken/fine\"\n\nvar Value = fine.Value\n",
	} {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	loader := newPackageLoader()
	if _, ok := loader.load(filepath.Join(dir, "flow"), nil); ok {
		t.Fatal("a package with a broken dependency was loaded from export data")
	}
	if _, ok := loader.load(filepath.Join(dir, "other"), nil); !ok {
		t.Fatal("a package with working dependencies was refused")
	}
	pkg, err := loader.loadPackage(nil, filepath.Join(dir, "flow", "flow.go"), filepath.Join(dir, "flow"))
	if err != nil || pkg.types.Scope().Lookup("Value").Type().String() != "int" {
		t.Fatalf("fallback: %v, %v", pkg.types, err)
	}
}
