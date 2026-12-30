// Package codecs 是“自带编码”的几处判定用同一批类型对照的输入。
package codecs

import (
	"context"
	"time"
)

type ByValue struct{ n int }

func (ByValue) MarshalJSON() ([]byte, error) { return []byte("{}"), nil }

type ByValueTwo struct{ n int }

func (ByValueTwo) MarshalJSON() ([]byte, error) { return []byte("{}"), nil }

type ByPointer struct{ n int }

func (*ByPointer) UnmarshalJSON([]byte) error { return nil }

type Text int

func (Text) MarshalText() ([]byte, error) { return nil, nil }

type Embedded struct{ time.Time }

type EmbeddedPointer struct{ *ByPointer }

type Alias = ByValue

type Defined ByValue

type DefinedEmbedded Embedded

// Ambiguous 的两个嵌入字段同层重名，方法不提升。
type Ambiguous struct {
	ByValue
	ByValueTwo
}

type AliasTime = time.Time

type CodecError struct{ n int }

func (CodecError) Error() string { return "" }

func (CodecError) MarshalJSON() ([]byte, error) { return nil, nil }

type Shape interface{ Sides() int }

type Contextual interface{ Run(context.Context) }
