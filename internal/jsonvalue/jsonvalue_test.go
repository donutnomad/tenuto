package jsonvalue

import (
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestDecodeMapNormalizesJSONNumbers(t *testing.T) {
	got, err := DecodeMap([]byte(`{"small":42,"negative":-7,"maximum":18446744073709551615,"ratio":1.5,"nested":[9007199254740993]}`))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"small": int64(42), "negative": int64(-7), "maximum": uint64(math.MaxUint64),
		"ratio": float64(1.5), "nested": []any{int64(9007199254740993)},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("decoded = %#v", got)
	}
}

// encoding/json 把小于 1e21 的整数值 float64 写成不带指数的整数：超出 64 位整数范围的也按原值读回。
func TestLargeIntegralFloatsRoundTrip(t *testing.T) {
	for _, value := range []float64{1e19, 1e20, 5e20, -1e19} {
		data, err := json.Marshal(map[string]any{"v": value})
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := DecodeMap(data)
		if err != nil {
			t.Errorf("decode %s: %v", data, err)
			continue
		}
		again, err := json.Marshal(decoded)
		if err != nil || string(again) != string(data) {
			t.Errorf("round trip of %s = %s (%T), %v", data, again, decoded["v"], err)
		}
	}
}

// int64、uint64、float64 表示会改变数值的数字保留原文；写法不同、数值相同的照常解成数值类型。
func TestNumbersKeepTheirValue(t *testing.T) {
	t.Parallel()
	for text, want := range map[string]any{
		"1.0": float64(1), "1.10": float64(1.1), "1e2": float64(100), "11E-1": float64(1.1), "-0.0": math.Copysign(0, -1),
		"0.1": float64(0.1), "1e+21": float64(1e21), "100000000000000000000": float64(1e20),
		"18446744073709551615": uint64(math.MaxUint64), "-9223372036854775808": int64(math.MinInt64),
		"18446744073709551616":      json.Number("18446744073709551616"),
		"100000000000000000001":     json.Number("100000000000000000001"),
		"-9223372036854775809":      json.Number("-9223372036854775809"),
		"1000000000000000000000":    json.Number("1000000000000000000000"),
		"0.12345678901234567890123": json.Number("0.12345678901234567890123"),
		"12345678901234567890.0":    json.Number("12345678901234567890.0"),
		"1e-400":                    json.Number("1e-400"),
	} {
		got, err := DecodeMap([]byte(`{"v":` + text + `}`))
		if err != nil {
			t.Errorf("%s: %v", text, err)
			continue
		}
		if !reflect.DeepEqual(got["v"], want) {
			t.Errorf("%s = %#v, want %#v", text, got["v"], want)
		}
	}
	for _, text := range []string{"1e400", "-1e400", "1" + strings.Repeat("0", 400)} {
		if got, err := DecodeMap([]byte(`{"v":` + text + `}`)); err == nil {
			t.Errorf("%.20s accepted as %#v", text, got["v"])
		}
	}
}

func TestPlainReplacesNumbersInACopy(t *testing.T) {
	t.Parallel()
	source, err := DecodeMap([]byte(`{"big":100000000000000000001,"list":[0.12345678901234567890123,7],"nil":null}`))
	if err != nil {
		t.Fatal(err)
	}
	plain, err := PlainMap(source)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"big": float64(1e20), "list": []any{float64(0.12345678901234568), int64(7)}, "nil": nil}
	if !reflect.DeepEqual(plain, want) {
		t.Errorf("plain = %#v", plain)
	}
	if source["big"] != json.Number("100000000000000000001") || source["list"].([]any)[0] != json.Number("0.12345678901234567890123") {
		t.Errorf("source changed: %#v", source)
	}
	if empty, err := PlainMap(nil); err != nil || empty != nil {
		t.Errorf("PlainMap(nil) = %#v, %v", empty, err)
	}
}
