package interpreter

import (
	"encoding/json"
	"testing"

	"github.com/donutnomad/tenuto/internal/executor"
	"github.com/donutnomad/wlang/capability"
	wlregistry "github.com/donutnomad/wlang/registry"
	"github.com/donutnomad/wlang/types"
)

// 本文件是 typed_record_decode_matrix_test.go 的 wflang/v2 对照：同一组 DTO 演进场景（缺字段、改名、新增可选与必填、
// 显式 null、删除字段、类型变化）与同一批载荷，v2 级别的解码结果与错误必须和 v1 逐项相同；v2 独有的差异（any 槽位里的数字是
// float64、独立的 int 类型）单独断言。

func bindRecordAt(t *testing.T, level capability.Level, fields ...types.FieldDescriptor) *wlregistry.Registry {
	t.Helper()
	descriptor := types.TypeDescriptor{ID: "new.Receipt", LanguageName: "new.Receipt", Kind: types.TypeKindRecord, Fields: fields}
	descriptor.Fingerprint = types.DescriptorFingerprint(descriptor)
	pointer := types.TypeDescriptor{ID: "*string", LanguageName: "*string", Kind: types.TypeKindPointer, Elem: types.TString}
	pointer.Fingerprint = types.DescriptorFingerprint(pointer)
	reg := wlregistry.New()
	if err := reg.BindDescriptorsAt(level, map[string]types.TypeDescriptor{"*string": pointer, "new.Receipt": descriptor}); err != nil {
		t.Fatalf("BindDescriptorsAt(%s): %v", level, err)
	}
	return reg
}

func TestTypedRecordDecodeMatrixV2MatchesV1(t *testing.T) {
	t.Parallel()
	amount := types.FieldDescriptor{GoName: "Amount", JSONName: "amount", TypeID: types.TInt64}
	cases := []struct {
		name    string
		fields  []types.FieldDescriptor
		payload string
	}{
		{"renamed", []types.FieldDescriptor{amount, {GoName: "Memo", JSONName: "note", TypeID: types.TString}}, `{"amount":42,"memo":"old"}`},
		{"missing", []types.FieldDescriptor{amount, {GoName: "Memo", JSONName: "note", TypeID: types.TString}}, `{}`},
		{"added", []types.FieldDescriptor{amount, {GoName: "Optional", JSONName: "optional", TypeID: "*string"}, {GoName: "Required", JSONName: "required", TypeID: types.TString}}, `{"amount":1}`},
		{"null-optional", []types.FieldDescriptor{{GoName: "Optional", JSONName: "optional", TypeID: "*string"}}, `{"optional":null}`},
		{"null-required", []types.FieldDescriptor{{GoName: "Required", JSONName: "required", TypeID: types.TString}}, `{"required":null}`},
		{"value", []types.FieldDescriptor{{GoName: "Optional", JSONName: "optional", TypeID: "*string"}}, `{"optional":"on"}`},
		{"deleted", []types.FieldDescriptor{amount}, `{"amount":7,"memo":"stale","removed":1}`},
		{"string-into-int64", []types.FieldDescriptor{amount}, `{"amount":"42"}`},
		{"int-into-string", []types.FieldDescriptor{{GoName: "Memo", JSONName: "memo", TypeID: types.TString}}, `{"memo":42}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var encoded [2]string
			var failed [2]bool
			for i, level := range []capability.Level{capability.V1, capability.V2} {
				reg := bindRecordAt(t, level, tc.fields...)
				value, err := reg.DecodeJSONValueAt(level, "new.Receipt", json.RawMessage(tc.payload))
				if err != nil {
					failed[i] = true
					continue
				}
				raw, err := reg.EncodeJSONValueAt(level, value)
				if err != nil {
					t.Fatalf("%s: encode: %v", level, err)
				}
				encoded[i] = string(raw)
			}
			if failed[0] != failed[1] || encoded[0] != encoded[1] {
				t.Fatalf("v1 (failed=%v, %s) 与 v2 (failed=%v, %s) 不同", failed[0], encoded[0], failed[1], encoded[1])
			}
		})
	}
}

// v2 独有：any 字段里的 JSON 数字是 float64（v1 是 int64），DecodeTypedJSONAt 的规范化不改变这一点；record 的 any 字段
// 经 ExportGo 是纯 Go 值；独立的 int 字段载体是 Go 的 int。
func TestTypedRecordDecodeV2AnyAndIntFields(t *testing.T) {
	t.Parallel()
	reg := bindRecordAt(t, capability.V2,
		types.FieldDescriptor{GoName: "V", JSONName: "v", TypeID: types.TAny},
		types.FieldDescriptor{GoName: "N", JSONName: "n", TypeID: types.TInt},
	)
	const payload = `{"v":{"a":1,"b":[2,"x"]},"n":5}`
	for _, normalized := range []bool{false, true} {
		var value types.Value
		var err error
		if normalized {
			value, err = decodeTypedForTest(reg, payload)
		} else {
			value, err = reg.DecodeJSONValueAt(capability.V2, "new.Receipt", json.RawMessage(payload))
		}
		if err != nil {
			t.Fatalf("decode (normalized=%v): %v", normalized, err)
		}
		record, _ := types.AsRecord(value)
		n, _ := record.Field("N")
		if n.Go() != int(5) {
			t.Fatalf("int field = %#v (%T), want int(5)", n.Go(), n.Go())
		}
		exported, err := reg.ExportGo(capability.V2, value)
		if err != nil {
			t.Fatalf("ExportGo: %v", err)
		}
		fields, ok := exported.(map[string]any)
		if !ok {
			t.Fatalf("ExportGo = %T, want map[string]any", exported)
		}
		inner, ok := fields["v"].(map[string]any)
		if !ok || inner["a"] != float64(1) {
			t.Fatalf("any field exported as %#v, want map with float64(1)", fields["v"])
		}
		list, ok := inner["b"].([]any)
		if !ok || len(list) != 2 || list[0] != float64(2) || list[1] != "x" {
			t.Fatalf("nested list exported as %#v", inner["b"])
		}
	}
}

// decodeTypedForTest 经解释器实际使用的 executor.DecodeTypedJSONAt（含载荷规范化）解码到 new.Receipt。
func decodeTypedForTest(reg *wlregistry.Registry, payload string) (types.Value, error) {
	return executor.DecodeTypedJSONAt(capability.V2, reg, "new.Receipt", json.RawMessage(payload))
}
