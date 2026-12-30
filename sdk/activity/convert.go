package activity

import (
	"encoding/json"
	jsonv2 "encoding/json/v2"

	"github.com/donutnomad/tenuto/internal/jsonvalue"
)

// mapToStruct 通过 JSON 桥接将 map[string]any 转为 struct。具体类型读到数字的原文，any 里的数字是 float64：
// 改成 int64 会让已有的类型断言失败。
func mapToStruct(m map[string]any, out any, unmarshalers *jsonv2.Unmarshalers) error {
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return jsonvalue.UnmarshalUser(data, out, unmarshalers)
}

// structToMap 通过 JSON 桥接将 struct 转为 map[string]any
func structToMap(v any) (map[string]any, error) {
	data, err := jsonvalue.MarshalUser(v)
	if err != nil {
		return nil, err
	}
	return jsonvalue.DecodeMap(data)
}
