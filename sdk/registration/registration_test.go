package registration

import (
	"bytes"
	"compress/gzip"
	"strings"
	"testing"
	"testing/fstest"
)

func TestDefinitionLoad(t *testing.T) {
	definition := Definition{FS: fstest.MapFS{
		ArtifactFile: &fstest.MapFile{Data: []byte(`{"type":"startup-greeting","name":"Greeting"}`)},
	}}
	id, data, err := definition.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if id != "startup-greeting" {
		t.Fatalf("workflow id = %q", id)
	}
	if len(data) == 0 {
		t.Fatal("workflow json is empty")
	}
}

func TestDefinitionLoadBad(t *testing.T) {
	cases := map[string]Definition{
		"missing filesystem": {},
		"missing workflow.json": {FS: fstest.MapFS{
			"other.json": &fstest.MapFile{Data: []byte(`{}`)},
		}},
		"invalid json": {FS: fstest.MapFS{
			ArtifactFile: &fstest.MapFile{Data: []byte(`{`)},
		}},
		"empty id": {FS: fstest.MapFS{
			ArtifactFile: &fstest.MapFile{Data: []byte(`{"type":""}`)},
		}},
	}
	for name, definition := range cases {
		t.Run(name, func(t *testing.T) {
			if _, _, err := definition.Load(); err == nil {
				t.Fatal("Load should fail")
			}
		})
	}
}

// TestDefinitionLoadNamedFile 锁住 File 指向的产物与错误信息里的文件名。
func TestDefinitionLoadNamedFile(t *testing.T) {
	fs := fstest.MapFS{
		"workflow.Create.json": &fstest.MapFile{Data: []byte(`{"type":"create"}`)},
		"workflow.Update.json": &fstest.MapFile{Data: []byte(`{`)},
	}
	if id, _, err := (Definition{FS: fs, File: "workflow.Create.json"}).Load(); err != nil || id != "create" {
		t.Fatalf("Load = %q, %v", id, err)
	}
	for _, file := range []string{"workflow.Update.json", "workflow.Delete.json"} {
		if _, _, err := (Definition{FS: fs, File: file}).Load(); err == nil || !strings.Contains(err.Error(), file) {
			t.Fatalf("Load %s error = %v", file, err)
		}
	}
}

// TestDefinitionLoadGzip 锁住 .gz 产物返回解压后的 JSON，损坏的文件报错并带文件名。
func TestDefinitionLoadGzip(t *testing.T) {
	content := []byte(`{"type":"create"}`)
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	if _, err := writer.Write(content); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	fs := fstest.MapFS{
		"workflow.json.gz":           &fstest.MapFile{Data: compressed.Bytes()},
		"workflow.Plain.json.gz":     &fstest.MapFile{Data: content},
		"workflow.Truncated.json.gz": &fstest.MapFile{Data: compressed.Bytes()[:compressed.Len()-4]},
	}
	id, data, err := (Definition{FS: fs, File: "workflow.json.gz"}).Load()
	if err != nil || id != "create" || !bytes.Equal(data, content) {
		t.Fatalf("Load = %q, %s, %v", id, data, err)
	}
	for _, file := range []string{"workflow.Plain.json.gz", "workflow.Truncated.json.gz"} {
		if _, _, err := (Definition{FS: fs, File: file}).Load(); err == nil || !strings.Contains(err.Error(), file) {
			t.Fatalf("Load %s error = %v", file, err)
		}
	}
}

// TestDefinitionLoadPackageArtifact 锁住一个包一份的产物：JSON 数组里按 Type 取出一条，原文不变；取不到时报错并列出有哪些。
func TestDefinitionLoadPackageArtifact(t *testing.T) {
	pack := func(content string) *fstest.MapFile {
		var compressed bytes.Buffer
		writer := gzip.NewWriter(&compressed)
		if _, err := writer.Write([]byte(content)); err != nil {
			t.Fatal(err)
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		return &fstest.MapFile{Data: compressed.Bytes()}
	}
	create, update := `{"type":"create","big":9007199254740993}`, `{"type":"update"}`
	fs := fstest.MapFS{
		"one.gz": pack("[" + create + "]"), "two.gz": pack("[" + create + "," + update + "]"),
		"empty.gz": pack("[]"), "cut.gz": pack("[" + create), "untyped.gz": pack(`[{"name":"x"}]`),
	}
	for _, tc := range []struct{ file, workflowType, want, err string }{
		{file: "one.gz", want: create},
		{file: "one.gz", workflowType: "create", want: create},
		{file: "two.gz", workflowType: "create", want: create},
		{file: "two.gz", workflowType: "update", want: update},
		{file: "two.gz", err: `["create" "update"]`},
		{file: "two.gz", workflowType: "delete", err: `"delete"`},
		{file: "one.gz", workflowType: "update", err: `"update"`},
		{file: "empty.gz", err: "no workflow"},
		{file: "cut.gz", err: "decode"},
		{file: "untyped.gz", err: "empty workflow type"},
	} {
		_, data, err := (Definition{FS: fs, File: tc.file, Type: tc.workflowType}).Load()
		if tc.err != "" {
			if err == nil || !strings.Contains(err.Error(), tc.err) || !strings.Contains(err.Error(), tc.file) {
				t.Errorf("Load %s %q error = %v, want %s", tc.file, tc.workflowType, err, tc.err)
			}
			continue
		}
		if err != nil || string(data) != tc.want {
			t.Errorf("Load %s %q = %s, %v", tc.file, tc.workflowType, data, err)
		}
	}
}
