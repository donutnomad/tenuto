// Package money 是带自己编码的金额类型，给声明类型的端到端测试用。
package money

import (
	"encoding/json"
	"errors"
	"math/big"
	"strconv"

	"github.com/shopspring/decimal"
)

type Currency string

type Amount struct{ cents int64 }

func (a Amount) MarshalJSON() ([]byte, error) {
	return json.Marshal("c" + strconv.FormatInt(a.cents, 10))
}

func (a *Amount) UnmarshalJSON(data []byte) error {
	var text string
	if err := json.Unmarshal(data, &text); err != nil {
		return err
	}
	if len(text) < 2 || text[0] != 'c' {
		return errors.New("not an amount: " + text)
	}
	var err error
	a.cents, err = strconv.ParseInt(text[1:], 10, 64)
	return err
}

func FromCents(n int64) Amount { return Amount{n} }

func Parse(s string) (*Amount, error) {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return nil, errors.New("bad amount " + s)
	}
	return &Amount{n}, nil
}

func (a Amount) Add(b Amount) Amount { return Amount{a.cents + b.cents} }

func (a Amount) Sub(b Amount) Amount { return Amount{a.cents - b.cents} }

func (a Amount) Plus(b *Amount) Amount {
	if b == nil {
		return a
	}
	return a.Add(*b)
}

func (a Amount) Text(c Currency) string { return string(c) + strconv.FormatInt(a.cents, 10) }

func (a Amount) Scale(by decimal.Decimal) Amount {
	return Amount{decimal.NewFromInt(a.cents).Mul(by).IntPart()}
}

func (a Amount) Decimal() decimal.Decimal { return decimal.New(a.cents, -2) }

func (a Amount) Big() *big.Int { return big.NewInt(a.cents) }

func (a Amount) Times(n *big.Int) Amount { return Amount{a.cents * n.Int64()} }
