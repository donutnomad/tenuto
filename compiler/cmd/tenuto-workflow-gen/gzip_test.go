package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/artifact"
	"github.com/donutnomad/tenuto/sdk/registration"
)

// artifactFiles 返回 dir 里的产物文件名。
func artifactFiles(t *testing.T, dir string) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "workflow*.json*"))
	if err != nil {
		t.Fatal(err)
	}
	for i := range paths {
		paths[i] = filepath.Base(paths[i])
	}
	return paths
}

// TestGenerateGzip 覆盖单条与多条 Workflow 的 -gzip：内容、内容版本、打包定义，以及两种形式间的切换。
func TestGenerateGzip(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		sources []string
		files   []string
		// definitions 是读出本包全部定义的表达式。
		definitions string
	}{
		"single": {[]string{multiSource}, []string{"workflow.json"}, "[]registration.Definition{WorkflowDefinition()}"},
		"multi":  {[]string{multiSource, multiUpdateSource}, []string{"workflow.Create.json", "workflow.Update.json"}, "WorkflowDefinitions()"},
	} {
		t.Run(name, func(t *testing.T) {
			dir, err := os.MkdirTemp(filepath.Join(repoRoot(t), "compiler", "sdkgen", "testdata"), "tmp-cli-gzip-")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(dir) })
			for i, source := range tc.sources {
				writeFile(t, filepath.Join(dir, []string{"create.go", "update.go"}[i]), source)
			}
			run := func(gzipped bool, files []string) {
				t.Helper()
				if out, err := generate(t, generateOptions{gzip: gzipped}, dir); err != nil {
					t.Fatalf("generate: %v\n%s", err, out)
				}
				if got := artifactFiles(t, dir); !slices.Equal(got, files) {
					t.Fatalf("产物 = %v，期望 %v", got, files)
				}
			}
			var gzFiles []string
			for _, file := range tc.files {
				gzFiles = append(gzFiles, file+".gz")
			}

			run(false, tc.files)
			var plain []artifact.Artifacts
			var plainBytes [][]byte
			for _, file := range tc.files {
				loaded, err := artifact.LoadFile(filepath.Join(dir, file))
				if err != nil {
					t.Fatal(err)
				}
				data, err := os.ReadFile(filepath.Join(dir, file))
				if err != nil {
					t.Fatal(err)
				}
				plain, plainBytes = append(plain, loaded), append(plainBytes, data)
			}

			run(true, gzFiles)
			// 期望的解压内容按生成顺序拼接，供打包定义的测试比对。
			var want bytes.Buffer
			for i, file := range gzFiles {
				path := filepath.Join(dir, file)
				loaded, err := artifact.LoadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if loaded.ContentVersion != plain[i].ContentVersion {
					t.Fatalf("内容版本 = %s，期望 %s", loaded.ContentVersion, plain[i].ContentVersion)
				}
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				decoded, err := registration.DecodeArtifact(path, data)
				if err != nil {
					t.Fatal(err)
				}
				var compact bytes.Buffer
				if err := json.Compact(&compact, plainBytes[i]); err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(decoded, compact.Bytes()) {
					t.Fatalf("解压内容不是紧凑 JSON:\n%s", decoded)
				}
				want.Write(decoded)
			}
			writeFile(t, filepath.Join(dir, "want.txt"), want.String())
			// 单条 Workflow 的表达式用到 registration 包。
			imports := ""
			if len(tc.files) == 1 {
				imports = "\n\t\"github.com/donutnomad/tenuto/sdk/registration\""
			}
			writeFile(t, filepath.Join(dir, "definitions_test.go"), `package multi

import (
	"os"
	"testing"
`+imports+`
)

func TestDefinitions(t *testing.T) {
	t.Parallel()
	var got []byte
	for _, definition := range `+tc.definitions+` {
		_, data, err := definition.Load()
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, data...)
	}
	want, err := os.ReadFile("want.txt")
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(want) {
		t.Fatalf("got %s", got)
	}
}
`)
			command := exec.Command("go", "test", ".")
			command.Dir = dir
			if output, err := command.CombinedOutput(); err != nil {
				t.Fatalf("go test: %v\n%s", err, output)
			}
			if err := os.Remove(filepath.Join(dir, "definitions_test.go")); err != nil {
				t.Fatal(err)
			}

			run(false, tc.files)
		})
	}
}

// TestGenerateGzipKeepsEqualContent：解压内容相同的 .gz 保留原字节，内容变化或文件损坏时重写。
func TestGenerateGzipKeepsEqualContent(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "workflow.json.gz")
	data := []byte(strings.Repeat(`{"type":"a"}`, 100))
	var other bytes.Buffer
	writer, err := gzip.NewWriterLevel(&other, gzip.NoCompression)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	write := func(existing, content []byte) []byte {
		t.Helper()
		writeFile(t, path, string(existing))
		var out bytes.Buffer
		if err := writeGzipIfChanged(path, content, &out); err != nil {
			t.Fatal(err)
		}
		written, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return written
	}
	if got := write(other.Bytes(), data); !bytes.Equal(got, other.Bytes()) {
		t.Fatal("内容相同的 .gz 被重写")
	}
	for name, existing := range map[string][]byte{"changed": other.Bytes(), "corrupt": []byte("broken")} {
		content := []byte(`{"type":"b"}`)
		decoded, err := registration.DecodeArtifact(path, write(existing, content))
		if err != nil || !bytes.Equal(decoded, content) {
			t.Fatalf("%s: %q, %v", name, decoded, err)
		}
	}
}
