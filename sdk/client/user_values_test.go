package client

import (
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"math/big"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/protocol"
)

type shape interface{ sides() int }

type square struct{}

func (square) sides() int { return 4 }

// 参数与结果的两种载体（JSON 对象与 payload）都保留原文数字，并使用登记的解码函数。
func TestUserValueEncodingAndDecoding(t *testing.T) {
	t.Parallel()
	const wide, fraction = "123456789012345678901234567890", "0.1234567890123456789012345"
	value, _ := new(big.Int).SetString(wide, 10)
	type argument struct {
		Amount big.Int
		Rate   json.Number
		Shape  any
	}
	object, err := encodeObject("argument", []any{argument{Amount: *value, Rate: fraction, Shape: map[string]any{}}})
	if err != nil {
		t.Fatal(err)
	}
	payloads, err := encodePayloads([]any{argument{Amount: *value, Rate: fraction, Shape: map[string]any{}}})
	if err != nil {
		t.Fatal(err)
	}
	type result struct {
		Amount *big.Int
		Rate   json.Number
		Shape  shape
	}
	unmarshalers := jsonv2.UnmarshalFromFunc(func(decoder *jsontext.Decoder, target *shape) error {
		*target = square{}
		return decoder.SkipValue()
	})
	decoders := map[string]func(*result, *jsonv2.Unmarshalers) error{
		"object":  func(out *result, u *jsonv2.Unmarshalers) error { return decodeObject(object, out, u) },
		"payload": func(out *result, u *jsonv2.Unmarshalers) error { return payloadDecoder(u)(payloads[0], out) },
	}
	for name, decode := range decoders {
		var out result
		if err := decode(&out, unmarshalers); err != nil || out.Amount.String() != wide || out.Rate != fraction || out.Shape != (square{}) {
			t.Errorf("%s = %#v, %v", name, out, err)
		}
		if err := decode(&result{}, nil); err == nil || !strings.Contains(err.Error(), "client.Options.JSONUnmarshalers") {
			t.Errorf("%s unregistered: %v", name, err)
		}
		var untyped map[string]any
		var err error
		if name == "object" {
			err = decodeObject(object, &untyped, nil)
		} else {
			err = decodePayload(payloads[0], &untyped, nil)
		}
		if err != nil || untyped["Amount"] != float64(1.2345678901234568e29) {
			t.Errorf("%s untyped = %#v, %v", name, untyped, err)
		}
	}
	// 没有类型的 payload 编码仍然拒绝。
	var out result
	if err := decodePayload(protocol.Payload{Encoding: "other"}, &out, nil); err == nil {
		t.Error("unknown encoding accepted")
	}
}
