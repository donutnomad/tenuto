// Package acts 是端到端测试的 Activity。
package acts

import (
	"context"

	"github.com/donutnomad/tenuto/sdk/worker/testdata/typeflow/money"
)

type Order struct{ Price money.Amount }

type Quote struct{ Fee money.Amount }

// @Activity(type="types.quote",queue="types")
func Price(_ context.Context, in Order) (Quote, error) {
	return Quote{Fee: in.Price.Sub(money.FromCents(900))}, nil
}

type Text struct{ Fee string }

// Broken 的结果字段名与 Quote 相同，写法不是金额。
//
// @Activity(type="types.broken",queue="types")
func Broken(context.Context, Order) (Text, error) { return Text{Fee: "nope"}, nil }
