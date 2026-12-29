package sdkgen

import (
	"os"
	"path/filepath"
	"testing"
)

// TestChangedFilesKeepsOnlyContentThatDiffersFromDisk：与磁盘一致的内容不进 Overlay（非空的 Overlay 让
// go/packages 从源码检查全部依赖），改写过的内容和磁盘上没有的文件保留。
func TestChangedFilesKeepsOnlyContentThatDiffersFromDisk(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	same, rewritten, added := filepath.Join(dir, "same.go"), filepath.Join(dir, "rewritten.go"), filepath.Join(dir, "added.go")
	for _, name := range []string{same, rewritten} {
		if err := os.WriteFile(name, []byte("package p\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	changed, err := changedFiles(map[string][]byte{
		same:      []byte("package p\n"),
		rewritten: []byte("package p\n\nvar x int\n"),
		added:     []byte("package p\n"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := changed[same]; ok || len(changed) != 2 || changed[rewritten] == nil || changed[added] == nil {
		t.Fatalf("changed files = %v, want rewritten.go and added.go only", changed)
	}
}
