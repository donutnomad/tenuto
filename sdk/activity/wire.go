package activity

import (
	"encoding"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/donutnomad/tenuto/protocol"
)

// WireFingerprintOf 从 Go 类型计算 wire 结构指纹。I/O 类型必须是 codec
// 支持的子集：基础值、record、指针、slice/array、string-key map。
func WireFingerprintOf[T any]() (string, error) {
	schema, err := wireTypeOfGo(reflect.TypeOf((*T)(nil)).Elem(), nil)
	if err != nil {
		return "", err
	}
	return protocol.WireFingerprint(schema), nil
}

// ContractOf 为独立部署的 Activity 生成契约元数据：Type 显式声明，
// Input/Output 使用与 Workflow 侧同算法计算的 wire 指纹，InputWire/OutputWire 是对应的 wire 结构，
// Server 在指纹不同时用它们按数据流向判兼容。
func ContractOf[I, O any](activityType string) (Contract, error) {
	input, err := wireTypeOfGo(reflect.TypeOf((*I)(nil)).Elem(), nil)
	if err != nil {
		return Contract{}, fmt.Errorf("activity %s input: %w", activityType, err)
	}
	output, err := wireTypeOfGo(reflect.TypeOf((*O)(nil)).Elem(), nil)
	if err != nil {
		return Contract{}, fmt.Errorf("activity %s output: %w", activityType, err)
	}
	return Contract{
		Type: activityType, Input: protocol.WireFingerprint(input), Output: protocol.WireFingerprint(output),
		InputWire: &input, OutputWire: &output,
	}, nil
}

// wireTypeOfGo 把 Go 类型转换为 wire 结构。stack 是正在展开的具名类型；递归类型再次遇到其中一个时
// 写成 recursive 回指，与 program.WLangWireFingerprint 的描述符侧一致（具名类型对应 record 与 alias 描述符）。
func wireTypeOfGo(rt reflect.Type, stack []reflect.Type) (protocol.WireType, error) {
	if rt == nil {
		return protocol.WireType{}, fmt.Errorf("nil type")
	}
	if rt.Name() != "" && rt.PkgPath() != "" {
		for i := len(stack) - 1; i >= 0; i-- {
			if stack[i] == rt {
				return protocol.WireType{Kind: protocol.WireKindRecursive, Length: int64(len(stack) - i)}, nil
			}
		}
		stack = append(stack[:len(stack):len(stack)], rt)
	}
	if rt.Kind() == reflect.Pointer {
		schema, err := wireTypeOfGo(rt.Elem(), stack)
		if err != nil {
			return protocol.WireType{}, err
		}
		return protocol.WireType{Kind: protocol.WireKindPointer, Elem: &schema, Optional: true}, nil
	}
	if rt.Kind() == reflect.Interface {
		// 与 descriptor 侧 "any" 内置标量对齐（只允许空接口，其它接口无法描述）。
		if rt.NumMethod() == 0 {
			return scalarWireType("any"), nil
		}
		if opaqueInterface(rt) {
			return scalarWireType("json"), nil
		}
		return protocol.WireType{}, fmt.Errorf("interface type %s: only the empty interface and named interfaces that neither embed error nor take a context are wire-compatible", rt)
	}
	if rt.Kind() == reflect.Uint {
		return protocol.WireType{}, fmt.Errorf("type %s: platform-dependent uint is not supported; use uint8/16/32/64", rt)
	}
	if implementsCustomJSON(rt) {
		// 判定与 Workflow 侧（go2wlang 的不透明类型）一致：具名类型，不是 time.Time 与 error。
		if rt.Name() == "" || rt == reflect.TypeFor[time.Time]() || implementsError(rt) {
			return protocol.WireType{}, fmt.Errorf("type %s: custom JSON/text codec is not a supported wire type", rt)
		}
		return scalarWireType("json"), nil
	}
	if rt.Kind() == reflect.Slice && rt.Elem().Kind() == reflect.Uint8 {
		return protocol.WireType{}, fmt.Errorf("type %s: []byte encodes as base64 string and is not a supported wire type", rt)
	}
	switch rt.Kind() {
	case reflect.String:
		return scalarWireType("string"), nil
	case reflect.Bool:
		return scalarWireType("boolean"), nil
	case reflect.Int:
		// WLang 把 Go int 归一化为 int64（go2wlang goTypeToWlang）。
		return scalarWireType("int64"), nil
	case reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return scalarWireType(rt.Kind().String()), nil
	case reflect.Float32, reflect.Float64:
		return scalarWireType(rt.Kind().String()), nil
	case reflect.Slice:
		elem, err := wireTypeOfGo(rt.Elem(), stack)
		if err != nil {
			return protocol.WireType{}, err
		}
		return protocol.WireType{Kind: protocol.WireKindSlice, Elem: &elem}, nil
	case reflect.Array:
		elem, err := wireTypeOfGo(rt.Elem(), stack)
		if err != nil {
			return protocol.WireType{}, err
		}
		return protocol.WireType{Kind: protocol.WireKindArray, Elem: &elem, Length: int64(rt.Len())}, nil
	case reflect.Map:
		if rt.Key().Kind() != reflect.String || implementsCustomJSON(rt.Key()) {
			return protocol.WireType{}, fmt.Errorf("map type %s: only string keys are supported", rt)
		}
		key, err := wireTypeOfGo(rt.Key(), stack)
		if err != nil {
			return protocol.WireType{}, err
		}
		elem, err := wireTypeOfGo(rt.Elem(), stack)
		if err != nil {
			return protocol.WireType{}, err
		}
		return protocol.WireType{Kind: protocol.WireKindMap, Key: &key, Elem: &elem}, nil
	case reflect.Struct:
		fields := make([]protocol.WireField, 0, rt.NumField())
		for i := 0; i < rt.NumField(); i++ {
			field := rt.Field(i)
			if field.PkgPath != "" {
				continue // unexported
			}
			if field.Anonymous {
				return protocol.WireType{}, fmt.Errorf("field %s: embedded fields are not a supported wire type", field.Name)
			}
			name, omitEmpty, skip, err := jsonFieldName(field)
			if err != nil {
				return protocol.WireType{}, fmt.Errorf("field %s: %w", field.Name, err)
			}
			if skip {
				continue
			}
			fieldType, err := wireTypeOfGo(field.Type, stack)
			if err != nil {
				return protocol.WireType{}, fmt.Errorf("field %s: %w", field.Name, err)
			}
			fields = append(fields, protocol.WireField{JSON: name, Type: fieldType, OmitEmpty: omitEmpty})
		}
		return protocol.WireType{Kind: protocol.WireKindRecord, Fields: fields}, nil
	default:
		return protocol.WireType{}, fmt.Errorf("type %s: unsupported kind %s", rt, rt.Kind())
	}
}

// opaqueInterface 报告带方法的接口能否原样穿过 Workflow：有名字、不含 error，方法不接收 context（SDK 接口是这种形态）。
func opaqueInterface(rt reflect.Type) bool {
	if rt.Name() == "" || implementsError(rt) {
		return false
	}
	for i := range rt.NumMethod() {
		method := rt.Method(i).Type
		for j := range method.NumIn() {
			if method.In(j).Name() == "Context" {
				return false
			}
		}
	}
	return true
}

func implementsError(rt reflect.Type) bool {
	errorType := reflect.TypeFor[error]()
	return rt.Implements(errorType) || rt.Kind() != reflect.Interface && reflect.PointerTo(rt).Implements(errorType)
}

func scalarWireType(name string) protocol.WireType {
	return protocol.WireType{Kind: protocol.WireKindScalar, Name: name}
}

func jsonFieldName(field reflect.StructField) (name string, omitEmpty bool, skip bool, err error) {
	tag := field.Tag.Get("json")
	if tag == "-" {
		return "", false, true, nil
	}
	parts := strings.Split(tag, ",")
	name = parts[0]
	if name == "" {
		name = field.Name
	}
	for _, option := range parts[1:] {
		switch option {
		case "":
		case "omitempty":
			omitEmpty = true
		default:
			return "", false, false, fmt.Errorf("json option %q is not a supported wire type", option)
		}
	}
	return name, omitEmpty, false, nil
}

// implementsCustomJSON 报告 rt 或 *rt 有没有 JSON 或文本编码方法。只有解码方法的类型也算：翻译器把它当作
// 不透明值，Worker 这一侧按结构计算的指纹会与 Workflow 声明的对不上。
func implementsCustomJSON(rt reflect.Type) bool {
	for _, codec := range []reflect.Type{reflect.TypeFor[json.Marshaler](), reflect.TypeFor[json.Unmarshaler](),
		reflect.TypeFor[encoding.TextMarshaler](), reflect.TypeFor[encoding.TextUnmarshaler]()} {
		if rt.Implements(codec) || reflect.PointerTo(rt).Implements(codec) {
			return true
		}
	}
	return false
}
