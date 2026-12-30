package registration

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

// PackageArtifactFile 是生成器写在包目录里的产物。一个包一份：gzip 压缩的 JSON 数组，每条 Workflow 一个元素。
const PackageArtifactFile = "_wl.gz"

// DecodeArtifacts 返回产物文件 name 里每条 Workflow 的 JSON。name 以 .gz 结尾时先解压；内容是数组时逐个返回元素，
// 是单个对象时（以前的生成器写出的 workflow.json）返回它自己。
func DecodeArtifacts(name string, data []byte) ([]json.RawMessage, error) {
	if strings.HasSuffix(name, ".gz") {
		reader, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			return nil, fmt.Errorf("decompress: %w", err)
		}
		if data, err = io.ReadAll(reader); err != nil {
			return nil, fmt.Errorf("decompress: %w", err)
		}
	}
	if !bytes.HasPrefix(bytes.TrimLeft(data, " \t\r\n"), []byte("[")) {
		return []json.RawMessage{data}, nil
	}
	var workflows []json.RawMessage
	if err := json.Unmarshal(data, &workflows); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	if len(workflows) == 0 {
		return nil, fmt.Errorf("no workflow in it")
	}
	return workflows, nil
}
