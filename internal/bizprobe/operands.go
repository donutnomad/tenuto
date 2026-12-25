package bizprobe

import (
	"fmt"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// 求值次序、作用域、指针形参、error 身份与 any 容器的差分探针（corpus.go 登记）。

type OpOut struct {
	List []string
	Ints []int
}

type OpLine struct {
	Q    int
	Name string
}

type OpOrder struct {
	Total int
	Line  OpLine
	Next  *OpLine
	Data  []int
}

// ---- 求值次序 ----

func OpCompound(ctx workflow.Context, in map[string]any) (OpOut, error) {
	xs := []int{1, 2, 3, 4}
	i := 0
	next := func() int { i++; return i }
	xs[next()] += 100
	xs[next()]++
	replace := func() int { xs[0] = 50; return 1 }
	xs[0] += replace()

	keys := 0
	key := func() string { keys++; return fmt.Sprint("k", keys) }
	m := map[string]int{"k2": 500}
	m[key()]++
	a, b := m["k1"], m["k2"]

	total := 1
	add := func() int { total += 10; return 5 }
	total += add()
	return OpOut{Ints: []int{xs[0], xs[1], xs[2], xs[3], i, a, b, keys, total}}, nil
}

func OpAppendOrder(ctx workflow.Context, in map[string]any) (OpOut, error) {
	xs := []int{1}
	grow := func() int { xs = append(xs, 2); return 3 }
	xs = append(xs, grow())
	xs = append(xs, len(xs), grow())
	return OpOut{Ints: xs}, nil
}

func OpCopyTargets(ctx workflow.Context, in map[string]any) (OpOut, error) {
	b := make([]int, 5)
	copy(b[2:], []int{1, 2, 3})
	o := OpOrder{Data: make([]int, 2)}
	n := copy(o.Data, []int{7, 8, 9})
	m := map[string][]int{"a": {0, 0}}
	copy(m["a"], b[3:])
	d, a := o.Data, m["a"]
	return OpOut{Ints: []int{b[1], b[2], b[4], n, d[0], d[1], a[0], a[1]}}, nil
}

func opRelease(m map[string]int, d []int, k string) {
	defer delete(m, k)
	defer copy(d, []int{9})
	k = "b"
	m[k] = 2
}

func OpDeferBuiltins(ctx workflow.Context, in map[string]any) (OpOut, error) {
	m := map[string]int{"a": 1}
	d := []int{0, 5}
	opRelease(m, d, "a")
	return OpOut{Ints: []int{len(m), m["b"], d[0], d[1]}}, nil
}

// ---- 作用域与同名声明 ----

func opTrue() bool {
	true := false
	return true
}

func OpScopes(ctx workflow.Context, in map[string]any) (OpOut, error) {
	total := 1
	{
		total := 100
		total++
	}
	switch {
	default:
		total := 7
		total++
	}
	for i := 0; i < 2; i++ {
		total++
		{
			total := total * 10
			total++
		}
	}
	len := func(s string) int { return 42 }
	int64 := 3
	return OpOut{Ints: []int{total, len("a"), int64}, List: []string{fmt.Sprint(opTrue())}}, nil
}

func OpFuncMaps(ctx workflow.Context, in map[string]any) (OpOut, error) {
	handlers := map[string]func(int) int{
		"double": func(n int) int { return n * 2 },
		"next":   func(n int) int { return n + 1 },
	}
	name := "double"
	a := handlers[name](5)
	next := handlers["next"]
	missing, ok := handlers["none"]
	groups := map[string][]int{}
	g := groups["x"]
	g = append(g, 1, 2)
	groups["x"] = g
	nested := map[string]map[string]int{"x": {"y": 4}}
	inner := nested["x"]
	return OpOut{Ints: []int{a, next(1), len(groups["x"]), inner["y"]}, List: []string{fmt.Sprint(missing == nil, ok)}}, nil
}

type OpID = int

func OpByteRune(ctx workflow.Context, in map[string]any) (OpOut, error) {
	b := make([]byte, 2)
	b[1] = 'a'
	var r rune = 'é'
	var id OpID = 4
	counts := map[rune]int{'x': 1}
	counts['x']++
	var v any = b[1]
	kind := "other"
	switch v.(type) {
	case byte:
		kind = "byte"
	case rune:
		kind = "rune"
	}
	return OpOut{List: []string{fmt.Sprint(len(b), b[1], r, id, counts['x']), kind}}, nil
}

// ---- 指针形参 ----

func opFill(o *OpOrder) { o.Total = 3; o.Line.Q++ }

func opAdd(l *OpLine, n int) { l.Q += n }

func opSwap(a, b *OpLine) { a.Q, b.Q = b.Q, a.Q }

func opKeep(l *OpLine) OpOrder { return OpOrder{Next: l} }

func opSame(a, b *OpLine) bool { return a == b }

func OpPointerParams(ctx workflow.Context, in map[string]any) (OpOut, error) {
	var o OpOrder
	opFill(&o)
	opFill(&o)
	opAdd(&o.Line, 10)

	a, b := OpLine{Q: 1}, OpLine{Q: 2}
	opSwap(&a, &b)
	swapped := fmt.Sprint(a.Q, b.Q)
	a, b = b, a
	opAdd(&a, 10)

	kept := opKeep(&a)
	kept.Next.Q += 5
	copied := a
	opAdd(&a, 1)
	list := []OpLine{a}
	opAdd(&a, 1000)
	first := list[0]
	return OpOut{
		Ints: []int{o.Total, o.Line.Q, a.Q, b.Q, copied.Q, first.Q, kept.Next.Q},
		List: []string{swapped, fmt.Sprint(opSame(&a, &a), opSame(&a, &b), opSame(kept.Next, &a))},
	}, nil
}

func OpPointerClosures(ctx workflow.Context, in map[string]any) (OpOut, error) {
	fs := []func() int{}
	for i := 0; i < 3; i++ {
		l := OpLine{Q: i}
		opAdd(&l, 10)
		fs = append(fs, func() int { opAdd(&l, 1); return l.Q })
	}
	out := []int{}
	for _, f := range fs {
		f()
		n := f()
		out = append(out, n)
	}
	return OpOut{Ints: out}, nil
}

// ---- error 身份 ----

func opNoError() error { return nil }

func OpErrorIdentity(ctx workflow.Context, in map[string]any) (OpOut, error) {
	errA, errB := fmt.Errorf("x"), fmt.Errorf("x")
	pick := func(n int) error {
		switch n {
		case 1:
			return errA
		case 2:
			return errB
		}
		return nil
	}
	name := func(e error) string {
		switch e {
		case nil:
			return "nil"
		case errA:
			return "A"
		case errB:
			return "B"
		}
		return "?"
	}
	e1, e2, e0 := pick(1), pick(2), pick(0)
	list := []error{errA, errB, nil}
	l0, l1 := list[0], list[1]
	var boxed any = errA
	var none any = opNoError()
	_, isErr := none.(error)
	return OpOut{List: []string{
		fmt.Sprint(e1 == errA, e1 == errB, e2 == errB, e0 == nil, e0 == errA, l0 == errA, l1 == errA, boxed == any(l0), boxed == any(l1)),
		fmt.Sprint(none == nil, isErr),
		name(e1), name(e2), name(e0), name(fmt.Errorf("x")),
	}}, nil
}

// ---- any 容器里的结构体与失败的断言 ----

func opKind(v any) string {
	switch x := v.(type) {
	case nil:
		return "nil"
	case OpLine:
		return fmt.Sprint("line ", x.Q)
	case *OpLine:
		return fmt.Sprint("ptr ", x == nil)
	case error:
		return "err " + x.Error()
	case int:
		return "int"
	case map[string]any:
		return fmt.Sprint("map ", len(x))
	case []any:
		return fmt.Sprint("list ", len(x))
	}
	return "other"
}

func OpAnyContainers(ctx workflow.Context, in map[string]any) (OpOut, error) {
	line := OpLine{Q: 1}
	kept := opKeep(&line)
	items := []any{OpLine{Q: 1}, kept.Next, fmt.Errorf("x"), nil, 3, OpOrder{}, map[string]any{"a": 1}, []any{1}}
	items = append(items, line)
	kinds := []string{}
	for _, item := range items {
		kinds = append(kinds, opKind(item))
	}
	var typedNil *OpLine
	kinds = append(kinds, opKind(typedNil))

	m := map[string]any{"line": line, "text": "x"}
	got, ok := m["line"].(OpLine)
	got.Q = 100
	again := m["line"].(OpLine)
	zero, bad := m["text"].(OpOrder)
	kinds = append(kinds, fmt.Sprint(ok, again.Q, bad, zero.Line.Q, zero.Next == nil, len(zero.Data), items[0] == m["line"]))
	return OpOut{List: kinds}, nil
}

// ---- byte slice 载荷与 error 容器 ----

type OpHash []byte

type OpBytes struct {
	Raw   []byte
	Hash  OpHash
	List  [][]byte
	Named map[string]OpHash
	Empty []byte
	Text  []OpStatus
}

type OpStatus string

func OpByteSlices(ctx workflow.Context, in OpBytes) (OpBytes, error) {
	in.Empty = []byte{}
	raw, list := in.Raw, in.List
	raw = append(raw, 7)
	list = append(list, []byte{1, 2}, nil)
	in.Raw, in.List = raw, list
	in.Text = []OpStatus{"a", "b"}
	return in, nil
}

func opSum(xs []int, errs []error) int {
	total := 0
	for _, x := range xs {
		total += x
	}
	for _, err := range errs {
		if err != nil {
			total++
		}
	}
	return total
}

func OpErrorContainers(ctx workflow.Context, in map[string]any) (OpOut, error) {
	first := fmt.Errorf("a")
	errs := []error{first, nil}
	errs = append(errs, fmt.Errorf("b: %w", errs[0]))
	byName := map[string]error{"a": first}
	byName["n"] = nil
	missing, ok := byName["none"]
	stored, found := byName["n"]
	last := errs[2]
	same := byName["a"]
	return OpOut{
		Ints: []int{opSum(nil, errs), opSum([]int{4}, nil), len(byName)},
		List: []string{last.Error(), fmt.Sprint(missing == nil, ok, stored == nil, found, same == first)},
	}, nil
}
