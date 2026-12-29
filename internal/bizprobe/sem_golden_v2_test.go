package bizprobe

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/donutnomad/tenuto/program"
)

// v2 的 Program golden：语料库每个 Workflow 函数按 wflang/v2 生成的产物与内容版本存在 testdata/golden_v2，
// 规则与 v1 的 TestProgramGolden 相同；v1 golden 不受它影响。更新：go test ./internal/bizprobe -run TestProgramGoldenV2 -update-golden。

const goldenDirV2 = "testdata/golden_v2"

func goldenProgramV2(t *testing.T, name string) (encoded []byte, version, ext string) {
	t.Helper()
	result, err := generateLang(t, name, v2Lang)
	if err != nil {
		return []byte(diagnosticPosition.ReplaceAllString(err.Error(), "") + "\n"), "-", ".txt"
	}
	encoded, err = json.MarshalIndent(result.Workflow, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	version, err = program.WorkflowConfigVersion(result.Workflow)
	if err != nil {
		t.Fatal(err)
	}
	return append(encoded, '\n'), version, ".json"
}

func TestProgramGoldenV2(t *testing.T) {
	t.Parallel()
	names := corpusWorkflows(t)
	// 先并行生成进 genCache，下面按顺序核对。
	t.Run("generate", func(t *testing.T) {
		for _, name := range names {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				_, _ = generateLang(t, name, v2Lang)
			})
		}
	})
	var versions bytes.Buffer
	known := map[string]bool{"versions.txt": true}
	for _, name := range names {
		encoded, version, ext := goldenProgramV2(t, name)
		fmt.Fprintf(&versions, "%s %s\n", name, version)
		known[name+ext] = true
		path := filepath.Join(goldenDirV2, name+ext)
		if *updateGolden {
			if err := os.MkdirAll(goldenDirV2, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, encoded, 0o644); err != nil {
				t.Fatal(err)
			}
			continue
		}
		want, err := os.ReadFile(path)
		if err != nil {
			t.Errorf("%s: 没有 v2 golden（%v）；运行 -update-golden 生成", name, err)
			continue
		}
		if !bytes.Equal(encoded, want) {
			t.Errorf("%s: v2 生成产物与 golden 不同（内容版本 %s）", name, version)
		}
	}
	versionsPath := filepath.Join(goldenDirV2, "versions.txt")
	if *updateGolden {
		if err := os.WriteFile(versionsPath, versions.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(versionsPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(versions.Bytes(), want) {
		t.Errorf("内容版本与 %s 不同", versionsPath)
	}
	files, _ := filepath.Glob(filepath.Join(goldenDirV2, "*"))
	for _, file := range files {
		if !known[filepath.Base(file)] {
			t.Errorf("%s 没有对应的 Workflow 函数，删除它", file)
		}
	}
}
