// Package kinds 是端到端用例里自带 JSON 编码的类型与接口。
package kinds

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"math/big"

	"github.com/donutnomad/tenuto/sdk/apperror"
	"github.com/shopspring/decimal"
)

// Raw 原样保存自己收到的 JSON。
type Raw struct{ text []byte }

func (r Raw) MarshalJSON() ([]byte, error) {
	if r.text == nil {
		return []byte("null"), nil
	}
	return r.text, nil
}

func (r *Raw) UnmarshalJSON(data []byte) error {
	r.text = bytes.Clone(data)
	return nil
}

func (r Raw) Text() string { return string(r.text) }

// Method 是有方法的接口，解码函数见 Unmarshalers。
type Method interface{ Last4() string }

type Card struct{ Number string }

func (c Card) Last4() string { return c.Number }

func (c Card) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]string{"type": "card", "last4": c.Number})
}

var Unmarshalers = jsonv2.UnmarshalFromFunc(func(decoder *jsontext.Decoder, method *Method) error {
	var wire *struct{ Type, Last4 string }
	if err := jsonv2.UnmarshalDecode(decoder, &wire); err != nil {
		return err
	}
	switch {
	case wire == nil:
		*method = nil
	case wire.Type == "card":
		*method = Card{Number: wire.Last4}
	default:
		return errors.New("unknown payment method " + wire.Type)
	}
	return nil
})

type Payload struct {
	Wide      *big.Int
	Value     big.Int
	Raw       Raw
	Method    Method
	NilWide   *big.Int
	NilMethod Method
	Price     decimal.Decimal
	List      []*big.Int
	Values    []big.Int
	ByName    map[string]Raw
	Methods   []Method
}

// @Activity(type="json.echo",queue="json")
func Echo(_ context.Context, in Payload) (Payload, error) { return in, nil }

// Direct 是单个不透明值作为载荷时用的对象。
type Direct struct {
	Wide *big.Int
	Raw  Raw
}

// Fail 以不可重试的应用错误返回收到的值。
// @Activity(type="json.fail",queue="json")
func Fail(_ context.Context, in Direct) (Direct, error) {
	return Direct{}, apperror.NewNonRetryable("failed", "Failed", nil, in)
}
