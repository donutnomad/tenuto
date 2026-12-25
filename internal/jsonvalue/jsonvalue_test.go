package jsonvalue

import (
	"encoding/json"
	"math"
	"reflect"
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

func TestDecodeMapRejectsIntegerOutsideUint64(t *testing.T) {
	_, err := DecodeMap([]byte(`{"value":18446744073709551616}`))
	if err == nil {
		t.Fatal("out-of-range integer accepted")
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

// float64 不能原样表示的超大整数报错，不静默改值。
func TestIntegerThatFloat64CannotHoldIsRejected(t *testing.T) {
	for _, text := range []string{"100000000000000000001", "-9223372036854775809"} {
		if got, err := DecodeMap([]byte(`{"v":` + text + `}`)); err == nil {
			t.Errorf("%s accepted as %#v", text, got["v"])
		}
	}
}
