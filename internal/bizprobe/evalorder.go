package bizprobe

import (
	"fmt"
	"strconv"
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// 同一语句里变量读取与调用的次序、循环体与内层作用域重新声明同名变量的差分探针（corpus.go 登记）。

type OrdOut struct {
	List  []string
	Ints  []int
	Waits []time.Duration
}

type OrdBox struct {
	N    int
	Tags []string
}

func ordFill(out *OrdBox) error {
	out.N = 7
	out.Tags = []string{"filled"}
	return nil
}

func ordBump(box *OrdBox) int { box.N += 3; return box.N }

func ordPair(box OrdBox, err error) int {
	if err != nil {
		return -1
	}
	return box.N
}

func ordLoad() (OrdBox, error) {
	var out OrdBox
	return out, ordFill(&out)
}

// ---- 变量在同一语句的调用之后读取 ----

func OrdStatements(ctx workflow.Context, in map[string]any) (OrdOut, error) {
	loaded, err := ordLoad()
	ints := []int{loaded.N, len(loaded.Tags)}
	total := 1
	add := func(d int) int { total += d; return total }
	both := func() (int, int) { return total, add(5) }
	a, b := both()
	c, d := total, add(5)
	ints = append(ints, a, b, c, d)
	var box OrdBox
	ints = append(ints, ordPair(box, ordFill(&box)))
	xs := []int{total, add(1), total}
	sum := total + add(1)*2
	m := map[string]int{"a": total, "b": add(1), "c": total}
	ints = append(ints, xs[0], xs[1], xs[2], sum, m["a"], m["b"], m["c"])
	return OrdOut{Ints: ints, List: []string{fmt.Sprint(err == nil), strconv.Itoa(total) + strconv.Itoa(add(1))}}, nil
}

func OrdConditions(ctx workflow.Context, in map[string]any) (OrdOut, error) {
	out := OrdBox{N: 1}
	var log []string
	if out.N < ordBump(&out) {
		log = append(log, "if")
	}
	n := 1
	inc := func(d int) int { n += d; return n }
	if n == inc(1) && n == inc(1) || n > 9 && n == inc(1) {
		log = append(log, "and")
	} else if n != inc(1) {
		log = append(log, "else-if")
	}
	limit := 6
	shrink := func() int { limit--; return limit }
	for i := 0; i < limit && limit > shrink(); i++ {
		log = append(log, strconv.Itoa(i))
	}
	for i := 0; limit != shrink() || i < 2; i++ {
		log = append(log, "for"+strconv.Itoa(i))
	}
	switch n {
	case inc(1):
		log = append(log, "one")
	case inc(-1):
		log = append(log, "two")
	}
	switch {
	case n > inc(1):
		log = append(log, "gt")
	case n == inc(1):
		log = append(log, "eq")
	}
	return OrdOut{List: log, Ints: []int{n, limit, out.N}}, nil
}

// ---- 结构体字面量的字段按源码次序求值 ----

type OrdFields struct {
	A, B, C int
	Box     OrdBox
}

func OrdLiteralFields(ctx workflow.Context, in map[string]any) (OrdOut, error) {
	seen := 0
	mark := func(d int) int { seen = seen*10 + d; return seen }
	name := func(s string) []string { seen++; return []string{s, strconv.Itoa(seen)} }
	f := OrdFields{C: mark(1), A: mark(2), Box: OrdBox{Tags: name("x"), N: mark(3)}, B: mark(4)}
	lines := []OrdFields{{B: mark(5), A: seen}, {A: mark(6), B: seen}}
	first, second := lines[0], lines[1]
	return OrdOut{Ints: []int{f.A, f.B, f.C, f.Box.N, first.A, first.B, second.A, second.B, seen}, List: f.Box.Tags}, nil
}

// ---- 循环体重新声明循环变量 ----

func OrdLoopVariables(ctx workflow.Context, in map[string]any) (OrdOut, error) {
	var ints []int
	var list []string
	fs := []func() int{}
	for i := 0; i < 3; i++ {
		fs = append(fs, func() int { i++; return i })
		i := i * 10
		i++
		fs = append(fs, func() int { i++; return i })
		ints = append(ints, i)
	}
	for i := 0; i < 3; i++ {
		i := "s" + strconv.Itoa(i)
		if i == "s1" {
			continue
		}
		list = append(list, i)
	}
	for i, v := range []int{5, 6} {
		fs = append(fs, func() int { return i*100 + v })
		i, v := i*10, v+1
		fs = append(fs, func() int { return i*100 + v })
	}
	for _, f := range fs {
		ints = append(ints, f(), f())
	}
	return OrdOut{Ints: ints, List: list}, nil
}

// ---- 闭包引用它写下时作用域里的变量，之后的同名声明是另一个变量 ----

func OrdLateShadow(ctx workflow.Context, in map[string]any) (OrdOut, error) {
	var ints []int
	var list []string
	x := 1
	if len(in) == 0 {
		get := func() int { return x }
		set := func(v int) { x = v }
		x := 50
		set(7)
		x++
		ints = append(ints, get(), x)
	}
	name := "outer"
	func() {
		defer func() { list = append(list, name) }()
		name := []string{"inner"}
		list = append(list, name...)
	}()
	if v := x; v > 0 {
		defer func() { x = v }()
		get := func() int { return v * 10 }
		if v := v + 1; v > 0 {
			ints = append(ints, get(), v)
		}
	}
	return OrdOut{Ints: ordAppend(ints, x), List: list}, nil
}

func ordAppend(xs []int, x int) []int {
	xs = append(xs, x)
	return xs
}

// ---- 整数 key 的 map 里的 time.Duration ----

func OrdDurationByAttempt(ctx workflow.Context, in map[string]any) (OrdOut, error) {
	waits := map[int]time.Duration{1: time.Second, 2: 1500 * time.Millisecond}
	waits[3] = waits[1] + waits[2]*2
	made := make(map[int32]time.Duration)
	made[4] += time.Minute
	total := time.Duration(0)
	for _, wait := range waits {
		total += wait
	}
	missing, ok := waits[9]
	return OrdOut{Waits: []time.Duration{waits[1], waits[2], waits[3], waits[7], made[4], total, missing}, List: []string{fmt.Sprint(ok, len(waits), waits[2] > waits[1])}}, nil
}
