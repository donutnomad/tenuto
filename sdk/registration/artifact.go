package registration

import (
	"bytes"
	"compress/gzip"
	"io"
	"strings"
)

// DecodeArtifact 返回产物文件 name 的 JSON：name 以 .gz 结尾时解压 data，其余原样返回。
func DecodeArtifact(name string, data []byte) ([]byte, error) {
	if !strings.HasSuffix(name, ".gz") {
		return data, nil
	}
	reader, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	return io.ReadAll(reader)
}
