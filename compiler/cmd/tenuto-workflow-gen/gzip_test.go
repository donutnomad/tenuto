package main

import (
	"bytes"
	"compress/gzip"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestGenerateGzipKeepsEqualContent：解压内容相同的 .gz 保留原字节，内容变化或文件损坏时重写。
func TestGenerateGzipKeepsEqualContent(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "_wl.gz")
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
		decoded, err := gunzip(write(existing, content))
		if err != nil || !bytes.Equal(decoded, content) {
			t.Fatalf("%s: %q, %v", name, decoded, err)
		}
	}
}
