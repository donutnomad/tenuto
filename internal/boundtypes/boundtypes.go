// Package boundtypes 是 Workflow 代码里 decimal.Decimal 与 *big.Int 背后的宿主函数。
//
// Workflow 代码会被重放，这里的每个结果和每个上限都要永远不变：同一份已存储的 Program 必须算出同样的值。
// 值以 JSON 原文传递。宿主包名与函数名写进 Program 存下来，已发布的名字保持原样。
package boundtypes

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/donutnomad/wlang/registry"
	"github.com/shopspring/decimal"
)

// Func 是一个绑定方法、函数或变量背后的宿主函数。
type Func struct {
	// Host 是 "包.函数"，最后一个点分隔两者。
	Host string
	// NewReceiver 标记修改接收者的方法：源码只能写 new(T).Add(a, b)，宿主函数收到 (a, b)。
	NewReceiver bool
}

// Type 是一个 Workflow 代码能调用的类型。
type Type struct {
	ID string
	// Zero 是零值的 JSON。
	Zero                 json.RawMessage
	Methods, Funcs, Vars map[string]Func
}

const (
	decimalPackage = "github.com/shopspring/decimal"
	decimalID      = decimalPackage + ".Decimal"
	bigPackage     = "math/big"
	bigID          = bigPackage + ".Int"
)

// 运算、比较和 String 的操作数上限。decimal 对齐指数时要算 10 的幂，比较 "1e30000000" 耗时十秒以上，
// 会占住 Worker。改动任何一个值都会让已在运行的 Run 重放出不同结果。
const (
	maxDigits   = 10_000
	maxExponent = 10_000
	// 解析大整数的耗时随长度超线性增长，先看长度再解析。多出的 32 字节留给引号、符号、小数点和指数。
	maxTextLength = maxDigits + 32
)

// binding 是一个类型的宿主函数。方法放在宿主包 <类型 ID>，函数与变量放在宿主包 <import path>：
// 两种名字都带 "/"，和 Workflow 代码里的包名（Go 标识符）不会重名。
type binding struct {
	id, zero             string
	methods, funcs, vars []registry.FuncSpec
	newReceiver          map[string]bool
}

// fn 构造一个 FuncSpec；returns 给 json.RawMessage 结果指定类型。
func fn(name string, impl any, returns ...string) registry.FuncSpec {
	return registry.FuncSpec{GoName: name, Impl: impl, ReturnTypes: returns, Pure: true, Deterministic: true}
}

func bindings() []binding {
	type d = decimal.Decimal
	return []binding{
		{
			id: decimalID, zero: `"0"`,
			methods: []registry.FuncSpec{
				fn("Add", binary(decimalOperand, decimalResult(d.Add)), decimalID),
				fn("Sub", binary(decimalOperand, decimalResult(d.Sub)), decimalID),
				fn("Mul", binary(decimalOperand, decimalResult(d.Mul)), decimalID),
				fn("Neg", unary(decimalOperand, func(x d) json.RawMessage { return encodeDecimal(x.Neg()) }), decimalID),
				fn("Cmp", binary(decimalOperand, d.Cmp)),
				fn("Compare", binary(decimalOperand, d.Compare)),
				fn("Equal", binary(decimalOperand, d.Equal)),
				fn("GreaterThan", binary(decimalOperand, d.GreaterThan)),
				fn("GreaterThanOrEqual", binary(decimalOperand, d.GreaterThanOrEqual)),
				fn("LessThan", binary(decimalOperand, d.LessThan)),
				fn("LessThanOrEqual", binary(decimalOperand, d.LessThanOrEqual)),
				fn("Sign", unary(decimalOperand, d.Sign)),
				fn("IsZero", unary(decimalOperand, d.IsZero)),
				fn("IsPositive", unary(decimalOperand, d.IsPositive)),
				fn("IsNegative", unary(decimalOperand, d.IsNegative)),
				fn("String", unary(decimalOperand, d.String)),
			},
			funcs: []registry.FuncSpec{
				fn("NewFromInt", func(n int64) json.RawMessage { return encodeDecimal(decimal.NewFromInt(n)) }, decimalID),
				fn("NewFromString", func(s string) (json.RawMessage, error) {
					x, err := parseDecimal(s)
					return keepDecimal(x), err
				}, decimalID),
				fn("RequireFromString", func(s string) json.RawMessage {
					x, err := parseDecimal(s)
					if err != nil {
						panic(err)
					}
					return keepDecimal(x)
				}, decimalID),
			},
			// decimal.Zero 是可写的全局变量，这里返回常量。
			vars: []registry.FuncSpec{fn("Zero", func() json.RawMessage { return json.RawMessage(`"0"`) }, decimalID)},
		},
		{
			id: bigID, zero: `0`,
			methods: []registry.FuncSpec{
				fn("Add", binary(bigOperand, bigResult((*big.Int).Add)), "*"+bigID),
				fn("Sub", binary(bigOperand, bigResult((*big.Int).Sub)), "*"+bigID),
				fn("Mul", binary(bigOperand, bigResult((*big.Int).Mul)), "*"+bigID),
				fn("Neg", unary(bigOperand, func(x *big.Int) json.RawMessage { return encodeBig(new(big.Int).Neg(x)) }), "*"+bigID),
				fn("Cmp", binary(bigOperand, (*big.Int).Cmp)),
				fn("Sign", unary(bigOperand, (*big.Int).Sign)),
				fn("String", func(raw json.RawMessage) string {
					if raw == nil {
						return (*big.Int)(nil).String()
					}
					return bigOperand(raw).String()
				}),
			},
			funcs:       []registry.FuncSpec{fn("NewInt", func(n int64) json.RawMessage { return encodeBig(big.NewInt(n)) }, "*"+bigID)},
			newReceiver: map[string]bool{"Add": true, "Sub": true, "Mul": true, "Neg": true},
		},
	}
}

func (b binding) importPath() string { return b.id[:strings.LastIndex(b.id, ".")] }

// Types 返回 Workflow 代码能调用的类型。
func Types() []Type {
	var out []Type
	for _, b := range bindings() {
		table := func(pkg string, specs []registry.FuncSpec, newReceiver map[string]bool) map[string]Func {
			funcs := make(map[string]Func, len(specs))
			for _, spec := range specs {
				funcs[spec.GoName] = Func{Host: pkg + "." + spec.GoName, NewReceiver: newReceiver[spec.GoName]}
			}
			return funcs
		}
		out = append(out, Type{
			ID:      b.id,
			Zero:    json.RawMessage(b.zero),
			Methods: table(b.id, b.methods, b.newReceiver),
			Funcs:   table(b.importPath(), b.funcs, nil),
			Vars:    table(b.importPath(), b.vars, nil),
		})
	}
	return out
}

// BindChecks 给内置类型登记解码时的核对：只看写法，不看上限，超限的值可以原样传递，调用方法时才拒绝。
func BindChecks(reg *registry.Registry) error {
	if err := reg.BindJSONCheck(decimalID, checkDecimal); err != nil {
		return err
	}
	return reg.BindJSONCheck(bigID, checkBig)
}

// longDecimal 是超长 decimal 文本的写法。
var longDecimal = regexp.MustCompile(`^"?[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?"?$`)

// checkDecimal 接受 decimal.Decimal.UnmarshalJSON 能读的写法。超长文本只扫描不解析：解析耗时超线性增长，
// 位数超限的值在运算时拒绝。
func checkDecimal(raw json.RawMessage) error {
	if len(raw) > maxTextLength {
		if !longDecimal.Match(raw) {
			return errors.New(broken("decimal.Decimal", raw))
		}
		return nil
	}
	var x decimal.Decimal
	if err := x.UnmarshalJSON(raw); err != nil {
		return errors.New(broken("decimal.Decimal", raw))
	}
	return nil
}

// checkBig 接受 big.Int.UnmarshalJSON 能读的写法：十进制整数或 null。自己扫描是为了超长文本也只走一遍。
func checkBig(raw json.RawMessage) error {
	text := string(raw)
	if text == "null" {
		return nil
	}
	if len(text) <= maxDigits {
		if err := new(big.Int).UnmarshalJSON(raw); err != nil {
			return errors.New(broken("big.Int", raw))
		}
		return nil
	}
	if text[0] == '-' {
		text = text[1:]
	}
	if strings.Trim(text, "0123456789") != "" {
		return errors.New(broken("big.Int", raw))
	}
	return nil
}

// Bind 把 Types 里列出的宿主包绑进 reg。extra 是声明类型的函数，按包路径给出：一个包只能绑定一次，与内置类型
// 同包的要在这里合并。
func Bind(reg *registry.Registry, extra map[string][]registry.FuncSpec) error {
	packages := maps.Clone(extra)
	if packages == nil {
		packages = map[string][]registry.FuncSpec{}
	}
	for _, b := range bindings() {
		packages[b.id] = b.methods
		packages[b.importPath()] = slices.Concat(b.funcs, b.vars, packages[b.importPath()])
	}
	for _, path := range slices.Sorted(maps.Keys(packages)) {
		if err := reg.BindGoPackage(path, registry.PackageSpec{Functions: packages[path]}); err != nil {
			return err
		}
	}
	return nil
}

// DecimalOperand、BigOperand、KeepDecimal 与 EncodeBig 让声明类型的方法按内置类型同样的上限和写法收发数值。
func DecimalOperand(raw json.RawMessage) decimal.Decimal { return decimalOperand(raw) }

func BigOperand(raw json.RawMessage) *big.Int { return bigOperand(raw) }

func KeepDecimal(x decimal.Decimal) json.RawMessage { return keepDecimal(x) }

// EncodeBig 把 nil 写成 nil，程序收到 nil 指针。
func EncodeBig(x *big.Int) json.RawMessage {
	if x == nil {
		return nil
	}
	return encodeBig(x)
}

// unary 把一元运算变成收 JSON 原文的宿主函数。
func unary[T, R any](operand func(json.RawMessage) T, op func(T) R) func(json.RawMessage) R {
	return func(x json.RawMessage) R { return op(operand(x)) }
}

// binary 把二元运算变成收 JSON 原文的宿主函数。
func binary[T, R any](operand func(json.RawMessage) T, op func(T, T) R) func(json.RawMessage, json.RawMessage) R {
	return func(x, y json.RawMessage) R { return op(operand(x), operand(y)) }
}

func decimalResult(op func(x, y decimal.Decimal) decimal.Decimal) func(x, y decimal.Decimal) json.RawMessage {
	return func(x, y decimal.Decimal) json.RawMessage { return encodeDecimal(op(x, y)) }
}

func bigResult(op func(z, x, y *big.Int) *big.Int) func(x, y *big.Int) json.RawMessage {
	return func(x, y *big.Int) json.RawMessage { return encodeBig(op(new(big.Int), x, y)) }
}

// 下面的函数用 panic 让调用失败：单结果的宿主函数没有 error 返回位，wlang 把 panic 变成带函数名的 E_PANIC。

// decimalOperand 解码参与运算的 decimal，拒绝超过上限的值。
func decimalOperand(raw json.RawMessage) decimal.Decimal {
	if raw == nil {
		panic("nil pointer: *decimal.Decimal operand")
	}
	checkLength("decimal.Decimal", len(raw))
	var x decimal.Decimal
	if err := x.UnmarshalJSON(raw); err != nil {
		panic(broken("decimal.Decimal", raw))
	}
	digits := 0
	for _, c := range raw {
		if c == 'e' || c == 'E' {
			break
		}
		if c >= '0' && c <= '9' {
			digits++
		}
	}
	if digits > maxDigits {
		panic(overLimit("decimal.Decimal", "more than 10,000 digits"))
	}
	if !expandable(x) {
		panic(overLimit("decimal.Decimal", "an exponent beyond ±10,000"))
	}
	return x
}

// bigOperand 解码参与运算的 big.Int，拒绝超过上限的值。
func bigOperand(raw json.RawMessage) *big.Int {
	if raw == nil {
		panic("nil pointer: *big.Int operand")
	}
	digits := len(raw)
	if digits > 0 && raw[0] == '-' {
		digits--
	}
	if digits > maxDigits {
		panic(overLimit("big.Int", "more than 10,000 digits"))
	}
	x := new(big.Int)
	if err := x.UnmarshalJSON(raw); err != nil {
		panic(broken("big.Int", raw))
	}
	return x
}

// parseDecimal 是带长度上限的 decimal.NewFromString。超长文本让调用失败，而不是返回 error：
// Go 里它会解析成功，返回 error 会让 Workflow 走进 Go 不会走的分支。
func parseDecimal(s string) (decimal.Decimal, error) {
	checkLength("decimal.Decimal", len(s))
	return decimal.NewFromString(s)
}

func checkLength(typ string, length int) {
	if length > maxTextLength {
		panic(overLimit(typ, "more than 10,000 digits"))
	}
}

// expandable 报告 x 的指数在上限内，可以安全地展开。
func expandable(x decimal.Decimal) bool {
	return x.Exponent() >= -maxExponent && x.Exponent() <= maxExponent
}

// keepDecimal 编码刚解析出的值。指数超限时 String 会展开出几千万位，这时保留科学计数法：
// 值可以原样传递，参与运算时再拒绝。
func keepDecimal(x decimal.Decimal) json.RawMessage {
	switch {
	case expandable(x):
		return encodeDecimal(x)
	case x.Sign() == 0:
		return json.RawMessage(`"0"`)
	}
	return json.RawMessage(`"` + x.Coefficient().String() + "e" + strconv.Itoa(int(x.Exponent())) + `"`)
}

// encodeDecimal 固定写成带引号的字符串，不受 decimal.MarshalJSONWithoutQuotes 影响。
func encodeDecimal(x decimal.Decimal) json.RawMessage {
	return json.RawMessage(`"` + x.String() + `"`)
}

func encodeBig(x *big.Int) json.RawMessage { return x.Append(nil, 10) }

func overLimit(typ, what string) string {
	return fmt.Sprintf("%s operand has %s; do this calculation in an Activity", typ, what)
}

func broken(typ string, raw []byte) string {
	const shown = 40
	text := string(raw)
	if len(text) > shown {
		text = text[:shown] + "..."
	}
	return fmt.Sprintf("%q is not a %s", text, typ)
}
