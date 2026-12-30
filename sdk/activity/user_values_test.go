package activity

import (
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"math/big"
	"reflect"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/internal/jsonvalue"
	"github.com/donutnomad/tenuto/internal/runtimectx"
)

const wideInteger = "123456789012345678901234567890"

func decodedInput(t *testing.T, data string) map[string]any {
	t.Helper()
	input, err := jsonvalue.DecodeMap([]byte(data))
	if err != nil {
		t.Fatal(err)
	}
	return input
}

// 具体类型的字段读到原文的全部数字，any 里是 float64；输出里按值存放的 big.Int 是数字。
func TestTypedActivityKeepsDigits(t *testing.T) {
	t.Parallel()
	type input struct {
		Amount *big.Int
		Value  big.Int
		Rate   json.Number
		Any    any
	}
	type output struct {
		Amount big.Int
		Rate   json.Number
	}
	const fraction = "0.1234567890123456789012345"
	// Activity 契约还不接受 *big.Int 字段，直接测 RegisterActivity 用的两个转换。
	var got input
	err := mapToStruct(decodedInput(t,
		`{"Amount":`+wideInteger+`,"Value":`+wideInteger+`,"Rate":`+fraction+`,"Any":[`+wideInteger+`]}`), &got, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got.Amount.String() != wideInteger || got.Value.String() != wideInteger || got.Rate != fraction || !reflect.DeepEqual(got.Any, []any{1.2345678901234568e29}) {
		t.Errorf("input = %v %v %s %#v", got.Amount, &got.Value, got.Rate, got.Any)
	}
	out, err := structToMap(output{Amount: *got.Amount, Rate: got.Rate})
	if err != nil {
		t.Fatal(err)
	}
	if out["Amount"] != json.Number(wideInteger) || out["Rate"] != json.Number(fraction) {
		t.Errorf("output = %#v", out)
	}
}

// Register 登记的 Activity 收发 map：读到的数字类型与 encoding/json 相同，按值存放的 big.Int 编码成数字。
func TestMapActivitySeesPlainNumbers(t *testing.T) {
	t.Parallel()
	input := decodedInput(t, `{"wide":`+wideInteger+`,"small":7}`)
	registry := NewRegistry()
	err := registry.Register("maps", func(_ context.Context, in map[string]any) (map[string]any, error) {
		if !reflect.DeepEqual(in, map[string]any{"wide": 1.2345678901234568e29, "small": int64(7)}) {
			t.Errorf("input = %#v", in)
		}
		value, _ := new(big.Int).SetString(wideInteger, 10)
		return map[string]any{"wide": *value}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	fn, err := registry.Get("maps")
	if err != nil {
		t.Fatal(err)
	}
	out, err := fn(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if out["wide"] != json.Number(wideInteger) || input["wide"] != json.Number(wideInteger) {
		t.Errorf("output = %#v, input = %#v", out, input)
	}
}

type method interface{ name() string }

type cash struct{}

func (cash) name() string { return "cash" }

// Activity 输入里的接口字段用 ctx 带来的解码函数；没有登记时报错指出登记位置。
func TestActivityInputUsesClientUnmarshalers(t *testing.T) {
	t.Parallel()
	type input struct{ Method method }
	unmarshalers := jsonv2.UnmarshalFromFunc(func(decoder *jsontext.Decoder, target *method) error {
		*target = cash{}
		return decoder.SkipValue()
	})
	ctx := runtimectx.WithJSONUnmarshalers(context.Background(), unmarshalers)
	var got input
	if err := mapToStruct(map[string]any{"Method": map[string]any{}}, &got, runtimectx.JSONUnmarshalersFrom(ctx)); err != nil || got.Method != (cash{}) {
		t.Errorf("registered: %#v, %v", got, err)
	}
	got = input{}
	err := mapToStruct(map[string]any{"Method": map[string]any{}}, &got, nil)
	if err == nil || !strings.Contains(err.Error(), "activity.method") || !strings.Contains(err.Error(), "client.Options.JSONUnmarshalers") {
		t.Errorf("unregistered: %v", err)
	}
}
