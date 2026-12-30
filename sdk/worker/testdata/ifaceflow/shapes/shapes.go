// Package shapes 的 Shape 不出现在任何结构体字段里。
package shapes

import "context"

type Shape interface{ Sides() int }

type Request struct {
	Sides int
}

type Square struct {
	Sides int `json:"sides"`
}

// @Activity(type="shape.get",queue="json")
func Get(_ context.Context, in Request) (Square, error) {
	return Square{Sides: in.Sides}, nil
}
