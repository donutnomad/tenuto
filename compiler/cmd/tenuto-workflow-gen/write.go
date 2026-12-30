package main

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"os"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
)

// writeIfChanged 只在内容变化时写文件，并打印写出路径。
//
// 二次运行必须字节稳定：相同内容不重写，避免 watch 自触发和无关 diff。
func writeIfChanged(path string, data []byte, stdout io.Writer) error {
	existing, err := os.ReadFile(path)
	if err == nil && bytes.Equal(existing, data) {
		fmt.Fprintf(stdout, "up-to-date %s\n", path)
		return nil
	}
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("读取 %s 失败: %w", path, err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return fmt.Errorf("写入 %s 失败: %w", path, err)
	}
	fmt.Fprintf(stdout, "generated %s\n", path)
	return nil
}

// writeGzipIfChanged 把 data 经 gzip 写到 path。已有文件解压后等于 data 时保留原字节：
// 压缩结果随 Go 版本可能不同。gzip 头不带文件名与时间，相同输入得到相同字节。
func writeGzipIfChanged(path string, data []byte, stdout io.Writer) error {
	if existing, err := os.ReadFile(path); err == nil {
		if decoded, err := gunzip(existing); err == nil && bytes.Equal(decoded, data) {
			fmt.Fprintf(stdout, "up-to-date %s\n", path)
			return nil
		}
	}
	var compressed bytes.Buffer
	writer, err := gzip.NewWriterLevel(&compressed, gzip.BestCompression)
	if err != nil {
		return err
	}
	if _, err := writer.Write(data); err != nil {
		return fmt.Errorf("压缩 %s 失败: %w", path, err)
	}
	if err := writer.Close(); err != nil {
		return fmt.Errorf("压缩 %s 失败: %w", path, err)
	}
	return writeIfChanged(path, compressed.Bytes(), stdout)
}

func gunzip(data []byte) ([]byte, error) {
	reader, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	return io.ReadAll(reader)
}

// writeGenerated 写出一个生成文件，然后删除由它取代的旧文件。
func writeGenerated(file sdkgen.GeneratedFile, stdout io.Writer) error {
	if err := writeIfChanged(file.Path, file.Content, stdout); err != nil {
		return err
	}
	for _, path := range file.Replaces {
		if err := removeFile(path, stdout); err != nil {
			return err
		}
	}
	return nil
}

func removeFile(path string, stdout io.Writer) error {
	if err := os.Remove(path); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return fmt.Errorf("删除 %s 失败: %w", path, err)
	}
	fmt.Fprintf(stdout, "removed %s\n", path)
	return nil
}
