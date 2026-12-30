// Package jsonvalue 解码 JSON 时保留数字的精确值：整数是 int64（超过 int64 的是 uint64），带小数或指数的是
// float64；这几种类型改变了值的数字（超过 64 位的整数、位数超出 float64 的小数）保留为原文的 json.Number。
// 两个后端与 HTTP 两侧得到同一种数值表示。交给用户代码的 any 值经 Plain 换掉 json.Number。
package jsonvalue

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"reflect"
	"strconv"
	"strings"
)

// Unmarshal 把 data 解码进 v，v 里 any 类型的值（map[string]any、[]any 与数字）按 Normalize 归一化。
func Unmarshal(data []byte, v any) error {
	return Decode(bytes.NewReader(data), v)
}

// Decode 从 r 读取一个 JSON 值解码进 v，v 里 any 类型的值按 Normalize 归一化。
func Decode(r io.Reader, v any) error {
	return decode(json.NewDecoder(r), v)
}

// DecodeStrict 同 Decode，遇到 v 没有的字段时报错。
func DecodeStrict(r io.Reader, v any) error {
	decoder := json.NewDecoder(r)
	decoder.DisallowUnknownFields()
	return decode(decoder, v)
}

func decode(decoder *json.Decoder, v any) error {
	decoder.UseNumber()
	if err := decoder.Decode(v); err != nil {
		return err
	}
	return replaceValues(reflect.ValueOf(v), Normalize)
}

// replaceValues 把 v 里的 any 值（map[string]any、[]any、json.Number）原地换成 replace 的结果。
func replaceValues(v reflect.Value, replace func(any) (any, error)) error {
	switch v.Kind() {
	case reflect.Pointer:
		if !v.IsNil() {
			return replaceValues(v.Elem(), replace)
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			// 嵌入的未导出结构体：encoding/json 会解码它提升上来的导出字段。
			if field := v.Type().Field(i); field.IsExported() || field.Anonymous && field.Type.Kind() == reflect.Struct {
				if err := replaceValues(v.Field(i), replace); err != nil {
					return err
				}
			}
		}
	case reflect.Slice, reflect.Array:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			return nil
		}
		for i := 0; i < v.Len(); i++ {
			if err := replaceValues(v.Index(i), replace); err != nil {
				return err
			}
		}
	case reflect.Map:
		for _, key := range v.MapKeys() {
			item := reflect.New(v.Type().Elem()).Elem()
			item.Set(v.MapIndex(key))
			if err := replaceValues(item, replace); err != nil {
				return fmt.Errorf("field %q: %w", fmt.Sprint(key), err)
			}
			v.SetMapIndex(key, item)
		}
	case reflect.Interface:
		if v.IsNil() || !v.CanSet() {
			return nil
		}
		replaced, err := replace(v.Interface())
		if err != nil {
			return err
		}
		v.Set(reflect.ValueOf(replaced))
	}
	return nil
}

func DecodeMap(data []byte) (map[string]any, error) {
	if len(data) == 0 {
		return nil, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value map[string]any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	if err := requireEOF(decoder); err != nil {
		return nil, err
	}
	normalized, err := Normalize(value)
	if err != nil {
		return nil, err
	}
	return normalized.(map[string]any), nil
}

func Normalize(value any) (any, error) {
	switch value := value.(type) {
	case json.Number:
		return normalizeNumber(value)
	case map[string]any:
		result := make(map[string]any, len(value))
		for key, item := range value {
			normalized, err := Normalize(item)
			if err != nil {
				return nil, fmt.Errorf("field %q: %w", key, err)
			}
			result[key] = normalized
		}
		return result, nil
	case []any:
		result := make([]any, len(value))
		for index, item := range value {
			normalized, err := Normalize(item)
			if err != nil {
				return nil, fmt.Errorf("index %d: %w", index, err)
			}
			result[index] = normalized
		}
		return result, nil
	default:
		return value, nil
	}
}

func NormalizeMap(value map[string]any) (map[string]any, error) {
	if value == nil {
		return nil, nil
	}
	normalized, err := Normalize(value)
	if err != nil {
		return nil, err
	}
	return normalized.(map[string]any), nil
}

// normalizeNumber 返回与原文数值相同的 int64、uint64 或 float64；没有这样的值时原样返回 json.Number。
// 超出 float64 范围的数字报错：读到它的代码无法把它放进任何数值类型。
func normalizeNumber(value json.Number) (any, error) {
	text := value.String()
	if strings.ContainsAny(text, ".eE") {
		parsed, err := strconv.ParseFloat(text, 64)
		if err != nil || math.IsInf(parsed, 0) || math.IsNaN(parsed) {
			return nil, fmt.Errorf("invalid JSON number %q", text)
		}
		if !sameDecimal(text, strconv.FormatFloat(parsed, 'g', -1, 64)) {
			return value, nil
		}
		return parsed, nil
	}
	if strings.HasPrefix(text, "-") {
		parsed, err := strconv.ParseInt(text, 10, 64)
		if err != nil {
			return wideInteger(value)
		}
		return parsed, nil
	}
	parsed, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return wideInteger(value)
	}
	if parsed <= math.MaxInt64 {
		return int64(parsed), nil
	}
	return parsed, nil
}

// sameDecimal 判断两个 JSON 数字写法是不是同一个数：1.10、1.1 与 11e-1 相同。
func sameDecimal(a, b string) bool {
	aNegative, aDigits, aExponent := decimalParts(a)
	bNegative, bDigits, bExponent := decimalParts(b)
	return aNegative == bNegative && aDigits == bDigits && aExponent == bExponent
}

// decimalParts 把 JSON 数字拆成符号、去掉首尾零的有效数字与 10 的指数；零没有符号、数字与指数。
func decimalParts(text string) (negative bool, digits string, exponent int) {
	text, negative = strings.CutPrefix(text, "-")
	if i := strings.IndexAny(text, "eE"); i >= 0 {
		// 超出 int 的指数只出现在零或超出 float64 范围的数字上，前者不看指数，后者比较的是有效数字。
		exponent, _ = strconv.Atoi(text[i+1:])
		text = text[:i]
	}
	integer, fraction, _ := strings.Cut(text, ".")
	exponent -= len(fraction)
	digits = strings.TrimLeft(integer+fraction, "0")
	trimmed := strings.TrimRight(digits, "0")
	exponent += len(digits) - len(trimmed)
	if trimmed == "" {
		return false, "", 0
	}
	return negative, trimmed, exponent
}

// Plain 返回 value 的副本，其中剩下的 json.Number 换成 float64；value 本身不变。交给用户代码的 map[string]any
// 与 any 都经过它：用户代码读到的数字只有 int64、uint64 与 float64。解码进具体类型（*big.Int、json.Number
// 字段）时不经过它，读到原文的全部数字。
func Plain(value any) (any, error) {
	switch value := value.(type) {
	case json.Number:
		parsed, err := value.Float64()
		if err != nil {
			return nil, fmt.Errorf("invalid JSON number %q", value)
		}
		return parsed, nil
	case map[string]any:
		if value == nil {
			return value, nil
		}
		result := make(map[string]any, len(value))
		for key, item := range value {
			plain, err := Plain(item)
			if err != nil {
				return nil, fmt.Errorf("field %q: %w", key, err)
			}
			result[key] = plain
		}
		return result, nil
	case []any:
		if value == nil {
			return value, nil
		}
		result := make([]any, len(value))
		for index, item := range value {
			plain, err := Plain(item)
			if err != nil {
				return nil, fmt.Errorf("index %d: %w", index, err)
			}
			result[index] = plain
		}
		return result, nil
	default:
		return value, nil
	}
}

// PlainMap 是 map[string]any 的 Plain；nil 仍是 nil。
func PlainMap(value map[string]any) (map[string]any, error) {
	plain, err := Plain(value)
	if err != nil {
		return nil, err
	}
	return plain.(map[string]any), nil
}

// PlainValues 把 v（指针）指向的值里全部 any 换成 Plain 的结果，用于刚解码、即将交给用户代码的应答。
func PlainValues(v any) error {
	return replaceValues(reflect.ValueOf(v), Plain)
}

func requireEOF(decoder *json.Decoder) error {
	var extra any
	//lint:allow jsonnumber 只判断后面还有没有内容，不用这个值
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return fmt.Errorf("multiple JSON values")
		}
		return err
	}
	return nil
}

// maxPlainFloatInteger 是 encoding/json 仍写成不带指数的整数上限；超过它的 float64 写成 1e+21，*big.Int 读不了。
const maxPlainFloatInteger = 1e21

// wideInteger 处理 64 位整数放不下的整数：encoding/json 把小于 1e21 的整数值 float64 写成不带指数的整数，这类文本还原成
// float64；其余保留原文。
func wideInteger(value json.Number) (any, error) {
	text := value.String()
	parsed, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsInf(parsed, 0) || !json.Valid([]byte(text)) {
		return nil, fmt.Errorf("integer %q does not fit in 64 bits", text)
	}
	if math.Abs(parsed) < maxPlainFloatInteger && strconv.FormatFloat(parsed, 'f', -1, 64) == text {
		return parsed, nil
	}
	return value, nil
}
