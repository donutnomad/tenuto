package jsonvalue

import (
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"math/big"
	"reflect"
)

// 本文件是用户的 Go 值与 JSON 之间的唯一编解码入口：encoding/json/v2 加 v1 兼容选项。引擎自己的结构仍用
// encoding/json。

// marshalOptions 只为 big.Int 加一个编码函数：它的 MarshalJSON 在指针接收者上，v1 语义下按值存放且不可寻址的
// big.Int 编码成 {}，值丢失。全局的 CallMethodsWithLegacySemantics 会同时改变其他类型，这里保持打开。
var marshalOptions = jsonv2.JoinOptions(
	json.DefaultOptionsV1(),
	jsonv2.WithMarshalers(jsonv2.MarshalToFunc(func(encoder *jsontext.Encoder, value *big.Int) error {
		return encoder.WriteValue(jsontext.Value(value.String()))
	})),
)

// MarshalUser 编码用户的值；除按值存放的 big.Int 外，输出与 encoding/json 逐字节相同。
func MarshalUser(value any) ([]byte, error) {
	return jsonv2.Marshal(value, marshalOptions)
}

// UnmarshalUser 把 data 解码进用户的值，any 里的数字与 encoding/json 一样是 float64。unmarshalers 是用户登记的
// 解码函数，可以为 nil。
func UnmarshalUser(data []byte, v any, unmarshalers *jsonv2.Unmarshalers) error {
	return unmarshalUser(data, v, unmarshalers, interfaceUnmarshaler)
}

// UnmarshalUserExact 同 UnmarshalUser，any 里的数字是 int64、uint64 或 float64：Client 读结果时超过 2^53 的整数
// 保持精确。超过 64 位的整数是 float64。
func UnmarshalUserExact(data []byte, v any, unmarshalers *jsonv2.Unmarshalers) error {
	return unmarshalUser(data, v, unmarshalers, exactUnmarshaler)
}

func unmarshalUser(data []byte, v any, registered, fallback *jsonv2.Unmarshalers) error {
	// 登记的函数排在前面，返回 errors.ErrUnsupported 时才轮到兜底函数。
	return jsonv2.Unmarshal(data, v, json.DefaultOptionsV1(), jsonv2.WithUnmarshalers(jsonv2.JoinUnmarshalers(registered, fallback)))
}

var (
	interfaceUnmarshaler = jsonv2.UnmarshalFromFunc(func(decoder *jsontext.Decoder, target any) error {
		return requireRegistered(decoder, target)
	})
	exactUnmarshaler = jsonv2.UnmarshalFromFunc(func(decoder *jsontext.Decoder, target any) error {
		slot, ok := target.(*any)
		// any 里预先放了非 nil 指针时，encoding/json 解码进它指向的值。
		if !ok || decoder.PeekKind() != '0' || reflect.ValueOf(*slot).Kind() == reflect.Pointer && !reflect.ValueOf(*slot).IsNil() {
			return requireRegistered(decoder, target)
		}
		raw, err := decoder.ReadValue()
		if err != nil {
			return err
		}
		normalized, err := normalizeNumber(json.Number(raw))
		if err != nil {
			return err
		}
		*slot, err = Plain(normalized)
		return err
	})
)

// requireRegistered 在非 null 的值要写进空着的非空接口时报错，说明去哪里登记解码函数；其余情况交给默认解码。
func requireRegistered(decoder *jsontext.Decoder, target any) error {
	value := reflect.ValueOf(target).Elem()
	if value.Kind() != reflect.Interface || value.Type().NumMethod() == 0 || decoder.PeekKind() == 'n' {
		return errors.ErrUnsupported
	}
	if !value.IsNil() && value.Elem().Kind() == reflect.Pointer && !value.Elem().IsNil() {
		return errors.ErrUnsupported
	}
	return fmt.Errorf("json: cannot decode into interface type %s at %q: register its decode function in client.Options.JSONUnmarshalers",
		value.Type(), decoder.StackPointer())
}
