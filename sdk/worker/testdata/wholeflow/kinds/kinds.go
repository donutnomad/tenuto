// Package kinds 是整个作为输入与结果的自带编码类型。
package kinds

import (
	"context"
	"encoding/json"
	"time"
)

// Doc 的内容只经它自己的编码读写，字段都不导出。
type Doc struct {
	raw json.RawMessage
}

func NewDoc(raw string) Doc { return Doc{raw: json.RawMessage(raw)} }

func (d Doc) Text() string { return string(d.raw) }

func (d Doc) MarshalJSON() ([]byte, error) {
	if d.raw == nil {
		return []byte("null"), nil
	}
	return d.raw, nil
}

func (d *Doc) UnmarshalJSON(data []byte) error {
	d.raw = append(json.RawMessage(nil), data...)
	return nil
}

// Sealed 只有指针接收者的编码方法。
type Sealed struct {
	n json.Number
}

func (s *Sealed) Number() string { return s.n.String() }

func (s *Sealed) MarshalJSON() ([]byte, error) { return []byte(`{"sealed":` + s.n.String() + `}`), nil }

func (s *Sealed) UnmarshalJSON(data []byte) error {
	var wire struct {
		Sealed json.Number `json:"sealed"`
	}
	err := json.Unmarshal(data, &wire)
	s.n = wire.Sealed
	return err
}

// Loose 不是结构体，写出什么到运行时才知道。
type Loose []byte

func (l Loose) MarshalJSON() ([]byte, error) { return l, nil }

func (l *Loose) UnmarshalJSON(data []byte) error {
	*l = append(Loose(nil), data...)
	return nil
}

type Shape interface{ Sides() int }

type Square struct {
	Side json.Number `json:"side"`
}

func (Square) Sides() int { return 4 }

// Date 的编码方法从 time.Time 提升而来。
type Date struct{ time.Time }

type Calendar struct {
	Day  Date   `json:"day"`
	Days []Date `json:"days"`
}

type Request struct {
	Text  string `json:"text"`
	Loose Loose  `json:"loose"`
	Shape Shape  `json:"shape"`
}

// @Activity(type="whole.doc",queue="whole")
func MakeDoc(_ context.Context, in Request) (Doc, error) { return NewDoc(in.Text), nil }

// @Activity(type="whole.sealed",queue="whole")
func MakeSealed(_ context.Context, in Request) (Sealed, error) {
	return Sealed{n: json.Number(in.Text)}, nil
}

// @Activity(type="whole.none",queue="whole")
func MakeNone(_ context.Context, in Request) (*Doc, error) { return nil, nil }

// @Activity(type="whole.shape",queue="whole")
func MakeShape(_ context.Context, in Request) (Shape, error) {
	return Square{Side: json.Number(in.Text)}, nil
}

// @Activity(type="whole.loose",queue="whole")
func MakeLoose(_ context.Context, in Request) (Loose, error) { return Loose(in.Text), nil }

// @Activity(type="whole.request",queue="whole")
func MakeRequest(_ context.Context, in Request) (Request, error) {
	return Request{Loose: Loose(in.Text)}, nil
}

// @Activity(type="whole.calendar",queue="whole")
func MakeCalendar(_ context.Context, in Request) (Calendar, error) {
	day := Date{time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)}
	return Calendar{Day: day, Days: []Date{day}}, nil
}
