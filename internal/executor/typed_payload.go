package executor

import (
	"bytes"
	"cmp"
	"encoding/json"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/donutnomad/wlang/capability"
	wlregistry "github.com/donutnomad/wlang/registry"
	wltypes "github.com/donutnomad/wlang/types"
)

// DecodeTypedJSON 按类型 typeName 解码载荷 raw，解码之前用 NormalizeTypedPayload 规范化，结果与 Go 的
// encoding/json 解码进同一类型相同。
func DecodeTypedJSON(reg *wlregistry.Registry, typeName string, raw json.RawMessage) (wltypes.Value, error) {
	return DecodeTypedJSONAt(capability.V1, reg, typeName, raw)
}

// DecodeTypedJSONAt 是带语义级别的 DecodeTypedJSON；v1 时与 DecodeTypedJSON 完全相同。
func DecodeTypedJSONAt(level capability.Level, reg *wlregistry.Registry, typeName string, raw json.RawMessage) (wltypes.Value, error) {
	// json.Valid 同时限制嵌套深度，decodeOrdered 递归读取的输入在这个深度之内；不合法的载荷原样交给 wlang 报错。
	if json.Valid(raw) {
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		if payload, err := decodeOrdered(decoder); err == nil {
			if normalized, err := json.Marshal(NormalizeTypedPayload(reg, typeName, payload)); err == nil {
				raw = normalized
			}
		}
	}
	return reg.DecodeJSONValueAt(level, typeName, raw)
}

// orderedObject 是按出现顺序保留成员的 JSON 对象。多个键对应同一个结构体字段时，encoding/json 按出现顺序依次写入，
// 结果取决于顺序。
type orderedObject []objectMember

type objectMember struct {
	key   string
	value any
}

// decodeOrdered 读出下一个 JSON 值，对象读成 orderedObject。
func decodeOrdered(decoder *json.Decoder) (any, error) {
	token, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	var value any
	switch token {
	case json.Delim('{'):
		object := orderedObject{}
		for decoder.More() {
			key, err := decoder.Token()
			if err != nil {
				return nil, err
			}
			item, err := decodeOrdered(decoder)
			if err != nil {
				return nil, err
			}
			name, _ := key.(string)
			object = append(object, objectMember{key: name, value: item})
		}
		value = object
	case json.Delim('['):
		items := []any{}
		for decoder.More() {
			item, err := decodeOrdered(decoder)
			if err != nil {
				return nil, err
			}
			items = append(items, item)
		}
		value = items
	default:
		return token, nil
	}
	if _, err := decoder.Token(); err != nil {
		return nil, err
	}
	return value, nil
}

// objectMembers 返回 JSON 对象的成员。map 的成员按键排序，与 json.Marshal 写出它的顺序相同。
func objectMembers(value any) (orderedObject, bool) {
	switch object := value.(type) {
	case orderedObject:
		return object, true
	case map[string]any:
		members := make(orderedObject, 0, len(object))
		for _, key := range slices.Sorted(maps.Keys(object)) {
			members = append(members, objectMember{key: key, value: object[key]})
		}
		return members, true
	}
	return nil, false
}

// plainJSON 把 orderedObject 换回 map[string]any，重复的键取最后一个。
func plainJSON(value any) any {
	switch current := value.(type) {
	case orderedObject:
		out := make(map[string]any, len(current))
		for _, member := range current {
			out[member.key] = plainJSON(member.value)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(current))
		for key, item := range current {
			out[key] = plainJSON(item)
		}
		return out
	case []any:
		out := make([]any, len(current))
		for i, item := range current {
			out[i] = plainJSON(item)
		}
		return out
	}
	return value
}

// NormalizeTypedPayload 按类型描述符遍历 value，返回交给 wlang 解码之后与 Go 的 encoding/json 结果一致的副本：
//
//   - 结构体的键按 encoding/json 的规则对应到字段（见 matchJSONField），并改写成字段的 JSON 名；对应不到字段的键
//     丢弃。多个键对应同一字段时依次写入：null 对指针、any、slice、map 字段置空，对其他字段不起作用；结构体、
//     map 在已有值上合并。map 的键原样保留。
//   - 去掉结构体里为 null 的 slice、map 字段：wlang 把 null 解成没有载体的值，len、range、读 map 会报 E_TYPE；
//     字段缺省时它取类型的零值（nil slice、nil map），与 Go 解码 null 的结果相同，workflow.IsNil 仍为 true。
//     map 的元素与 slice 的元素保留 null：Go 里它们是存在的条目。
//   - 声明类型是 any 的位置（any 字段、map[string]any 的值、[]any 的元素，及其内部，含载荷本身是
//     map[string]any 的情况）里的数字写成带小数点的字面量：wlang 把不带小数点的 JSON 数字解成 int64，Go 解成
//     float64；带小数点时它同样解成 float64，取值、断言、比较与再编码都与 Go 相同。
//
// 只能用于解码成 typeID 的载荷：解码目标是 map[string]any 时 null 的键在 Go 里存在，不能去掉。
func NormalizeTypedPayload(reg *wlregistry.Registry, typeID string, value any) any {
	return normalizeTyped(reg, typeID, value, nil)
}

// normalizeTyped 是 NormalizeTypedPayload：previous 是同一位置先前写入的规范化结果，encoding/json 在它之上解码。
func normalizeTyped(reg *wlregistry.Registry, typeID string, value, previous any) any {
	if value == nil {
		return nil
	}
	if typeID == wltypes.TAny {
		return floatNumbers(plainJSON(value))
	}
	if elem, ok := genericCollectionElem(typeID); ok {
		return mapCollection(reg, elem, value, previous)
	}
	descriptor, ok := reg.Descriptor(typeID)
	if !ok {
		return plainJSON(value)
	}
	switch descriptor.Kind {
	case wltypes.TypeKindAlias:
		return normalizeTyped(reg, descriptor.Underlying, value, previous)
	case wltypes.TypeKindPointer:
		return normalizeTyped(reg, descriptor.Elem, value, previous)
	case wltypes.TypeKindSlice, wltypes.TypeKindArray, wltypes.TypeKindMap:
		return mapCollection(reg, descriptor.Elem, value, previous)
	case wltypes.TypeKindRecord:
		members, ok := objectMembers(value)
		if !ok {
			return plainJSON(value)
		}
		out := map[string]any{}
		if written, ok := previous.(map[string]any); ok {
			maps.Copy(out, written)
		}
		for _, member := range members {
			field, name, ok := matchJSONField(descriptor.Fields, member.key)
			if !ok {
				continue
			}
			switch {
			case member.value != nil:
				out[name] = normalizeTyped(reg, field.TypeID, member.value, out[name])
			case isCollectionType(reg, field.TypeID):
				delete(out, name)
			default:
				if _, written := out[name]; !written || isNullableType(reg, field.TypeID) {
					out[name] = nil
				}
			}
		}
		return out
	}
	return plainJSON(value)
}

// matchJSONField 按 encoding/json 的规则返回 JSON 键 key 写入的字段与它的 JSON 名：名字完全相同的字段优先，其次是
// 按声明顺序第一个忽略大小写（Unicode simple folding）相同的字段。`json:"-"` 的字段不参与匹配。
func matchJSONField(fields []wltypes.FieldDescriptor, key string) (wltypes.FieldDescriptor, string, bool) {
	var folded wltypes.FieldDescriptor
	var foldedName string
	found := false
	for _, field := range fields {
		if field.JSONName == "-" {
			continue
		}
		name := cmp.Or(field.JSONName, field.GoName)
		if name == key {
			return field, name, true
		}
		if !found && strings.EqualFold(name, key) {
			folded, foldedName, found = field, name, true
		}
	}
	return folded, foldedName, found
}

// isNullableType 报告 JSON null 是否把类型为 typeID 的值置空：指针与 any 置空，其他类型保持原值。
func isNullableType(reg *wlregistry.Registry, typeID string) bool {
	if typeID == wltypes.TAny {
		return true
	}
	descriptor, ok := reg.Descriptor(typeID)
	if !ok {
		return false
	}
	switch descriptor.Kind {
	case wltypes.TypeKindAlias:
		return isNullableType(reg, descriptor.Underlying)
	case wltypes.TypeKindPointer:
		return true
	}
	return false
}

// GoJSONNumbers 返回 value 的副本，其中 map[string]any、[]any 里的数字（json.Number 与各种整数、浮点类型）
// 换成 float64，与 Go 的 encoding/json 解码进 map[string]any 的结果相同：`d["n"].(float64)` 成立，
// `d["n"] == 3` 为 false。用于直接交给解释器、不经类型解码的 map[string]any 载荷（Workflow 输入、Signal、
// 解进 map[string]any 的 Activity 与子 Workflow 结果、Query 输入）。
//
// 存储与 HTTP 两侧按 jsonvalue 保留整数的精确值；交给 Workflow 代码时与 Go 一样按 float64 表示，
// 超过 2^53 的整数在这里丢失精度，Go 里同样如此。
func GoJSONNumbers(value any) any {
	switch current := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(current))
		for key, item := range current {
			out[key] = GoJSONNumbers(item)
		}
		return out
	case []any:
		out := make([]any, len(current))
		for i, item := range current {
			out[i] = GoJSONNumbers(item)
		}
		return out
	case json.Number:
		if parsed, err := strconv.ParseFloat(current.String(), 64); err == nil {
			return parsed
		}
	case int:
		return float64(current)
	case int8:
		return float64(current)
	case int16:
		return float64(current)
	case int32:
		return float64(current)
	case int64:
		return float64(current)
	case uint:
		return float64(current)
	case uint8:
		return float64(current)
	case uint16:
		return float64(current)
	case uint32:
		return float64(current)
	case uint64:
		return float64(current)
	case float32:
		return float64(current)
	}
	return value
}

// floatNumbers 把 any 位置里的数字换成带小数点的 JSON 字面量（json.Number），值与 Go 解码成的 float64 相同。
func floatNumbers(value any) any {
	switch current := value.(type) {
	case json.Number:
		return floatLiteral(current.String(), value)
	case float64:
		return floatLiteral(strconv.FormatFloat(current, 'g', -1, 64), value)
	case int:
		return floatLiteral(strconv.Itoa(current), value)
	case int64:
		return floatLiteral(strconv.FormatInt(current, 10), value)
	case uint64:
		return floatLiteral(strconv.FormatUint(current, 10), value)
	case []any:
		out := make([]any, len(current))
		for i, item := range current {
			out[i] = floatNumbers(item)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(current))
		for key, item := range current {
			out[key] = floatNumbers(item)
		}
		return out
	}
	return value
}

// floatLiteral 是 raw 按 float64 解析后带小数点的写法；超出 float64 范围时原样返回 original。
func floatLiteral(raw string, original any) any {
	parsed, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return original
	}
	text := strconv.FormatFloat(parsed, 'g', -1, 64)
	if !strings.ContainsAny(text, ".eE") {
		text += ".0"
	}
	return json.Number(text)
}

// mapCollection 规范化 slice、数组与 map：slice 的元素在同一下标的原值上解码，map 的条目整个替换、其余条目保留。
func mapCollection(reg *wlregistry.Registry, elem string, value, previous any) any {
	if items, ok := value.([]any); ok {
		written, _ := previous.([]any)
		out := make([]any, len(items))
		for i, item := range items {
			var before any
			if i < len(written) {
				before = written[i]
			}
			out[i] = normalizeTyped(reg, elem, item, before)
		}
		return out
	}
	if members, ok := objectMembers(value); ok {
		out := map[string]any{}
		if written, ok := previous.(map[string]any); ok {
			maps.Copy(out, written)
		}
		for _, member := range members {
			out[member.key] = normalizeTyped(reg, elem, member.value, nil)
		}
		return out
	}
	return value
}

func isCollectionType(reg *wlregistry.Registry, typeID string) bool {
	if _, ok := genericCollectionElem(typeID); ok {
		return true
	}
	descriptor, ok := reg.Descriptor(typeID)
	if !ok {
		return false
	}
	switch descriptor.Kind {
	case wltypes.TypeKindAlias:
		return isCollectionType(reg, descriptor.Underlying)
	case wltypes.TypeKindSlice, wltypes.TypeKindMap:
		return true
	}
	return false
}

// genericCollectionElem 解析没有描述符的集合类型名 array<T> 与 map<string,T>，返回元素类型。
func genericCollectionElem(typeID string) (string, bool) {
	if !strings.HasSuffix(typeID, ">") {
		return "", false
	}
	if elem, ok := strings.CutPrefix(typeID, "array<"); ok {
		return strings.TrimSuffix(elem, ">"), true
	}
	if elem, ok := strings.CutPrefix(typeID, "map<string,"); ok {
		return strings.TrimSuffix(elem, ">"), true
	}
	return "", false
}
