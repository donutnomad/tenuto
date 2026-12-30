package boundtypes

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/wlang/capability"
	"github.com/donutnomad/wlang/go2wlang"
	"github.com/donutnomad/wlang/registry"
	"github.com/donutnomad/wlang/wflang"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var rawType = reflect.TypeOf(json.RawMessage(nil))

func host(t testing.TB, id, name string) reflect.Value {
	t.Helper()
	for _, b := range bindings() {
		if b.id != id {
			continue
		}
		for _, list := range [][]registry.FuncSpec{b.methods, b.funcs, b.vars} {
			for _, spec := range list {
				if spec.GoName == name {
					return reflect.ValueOf(spec.Impl)
				}
			}
		}
	}
	t.Fatalf("%s.%s is not bound", id, name)
	return reflect.Value{}
}

// call 调用宿主函数，把 panic 作为 error 返回。
func call(f reflect.Value, args ...any) (out []any, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%v", r)
		}
	}()
	in := make([]reflect.Value, len(args))
	for i, a := range args {
		in[i] = reflect.ValueOf(a)
	}
	for _, v := range f.Call(in) {
		out = append(out, v.Interface())
	}
	return out, nil
}

// text 是真实库结果经编码后应有的样子。
func text(v any) any {
	switch x := v.(type) {
	case decimal.Decimal:
		return json.RawMessage(`"` + x.String() + `"`)
	case *big.Int:
		return json.RawMessage(x.String())
	}
	return v
}

func decimalSamples(r *rand.Rand) []string {
	samples := []string{
		`null`, `0`, `"0"`, `-0`, `"-0"`, `"-0.000"`, `"1.50"`, `1.50`, `"100"`, `"-100.00100"`, `".5"`, `"+7"`, `"1e3"`, `"1.5E-7"`,
		`1e20`, `"1e-300"`, `"1e300"`, `"123456789012345678901234567890"`, `-123456789012345678901234567890.123456789`,
		`"0.000000000000000000000000000001"`, `"999999999999999999"`, `"1000000000000000000"`,
	}
	for range 40 {
		s := strconv.FormatInt(r.Int64N(2_000_000)-1_000_000, 10)
		if r.IntN(2) == 0 {
			s += strconv.FormatInt(r.Int64(), 10)
		}
		if r.IntN(2) == 0 {
			s += "." + strconv.FormatInt(r.Int64N(1_000_000), 10) + strings.Repeat("0", r.IntN(3))
		}
		if r.IntN(3) == 0 {
			s += "e" + strconv.Itoa(r.IntN(80)-40)
		}
		if r.IntN(2) == 0 {
			s = `"` + s + `"`
		}
		samples = append(samples, s)
	}
	return samples
}

func bigSamples(r *rand.Rand) []string {
	samples := []string{
		`null`, `0`, `-0`, `1`, `-1`, `9223372036854775807`, `-9223372036854775808`, `18446744073709551616`,
		`123456789012345678901234567890`, `-123456789012345678901234567890`, "1" + strings.Repeat("0", 200),
	}
	for range 40 {
		s := strconv.FormatInt(r.Int64()-r.Int64(), 10)
		for range r.IntN(4) {
			s += strconv.FormatInt(r.Int64(), 10)
		}
		samples = append(samples, s)
	}
	return samples
}

func TestDifferential(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for id, set := range map[string]struct {
		samples []string
		value   func(string) reflect.Value
	}{
		decimalID: {decimalSamples(r), func(s string) reflect.Value {
			var x decimal.Decimal
			require.NoError(t, json.Unmarshal([]byte(s), &x), s)
			return reflect.ValueOf(x)
		}},
		bigID: {bigSamples(r), func(s string) reflect.Value {
			x := new(big.Int)
			if s != "null" {
				require.NoError(t, x.UnmarshalJSON([]byte(s)), s)
			}
			return reflect.ValueOf(x)
		}},
	} {
		var typ Type
		for _, current := range Types() {
			if current.ID == id {
				typ = current
			}
		}
		for name, f := range typ.Methods {
			impl := host(t, id, name)
			for _, a := range set.samples {
				for _, b := range set.samples {
					receiver := set.value(a)
					args := []any{json.RawMessage(a)}
					var operands []reflect.Value
					if impl.Type().NumIn() == 2 {
						args = append(args, json.RawMessage(b))
						operands = []reflect.Value{set.value(b)}
					}
					if f.NewReceiver {
						operands = append([]reflect.Value{receiver}, operands...)
						receiver = reflect.ValueOf(new(big.Int))
					}
					want := text(receiver.MethodByName(name).Call(operands)[0].Interface())
					got, err := call(impl, args...)
					require.NoError(t, err, "%s.%s(%s, %s)", id, name, a, b)
					require.Equal(t, want, got[0], "%s.%s(%s, %s)", id, name, a, b)
					if len(args) == 1 {
						break
					}
				}
			}
		}
	}
}

func TestConstructors(t *testing.T) {
	inputs := []string{"", "0", "-0", "-0.00", "1.50", "+3", ".5", "5.", "1e3", "1E-3", "abc", "1.2.3", "1e", "e5", "--1", " 1", "1_000",
		"0x10", ".-5", "1e99999999999", "123456789012345678901234567890.5000"}
	for _, s := range inputs {
		want, wantErr := decimal.NewFromString(s)
		got, err := call(host(t, decimalID, "NewFromString"), s)
		require.NoError(t, err, s)
		assert.Equal(t, text(want), got[0], s)
		assert.Equal(t, wantErr, got[1], s)
		required, err := call(host(t, decimalID, "RequireFromString"), s)
		if wantErr != nil {
			assert.EqualError(t, err, wantErr.Error(), s)
		} else {
			require.NoError(t, err, s)
			assert.Equal(t, text(want), required[0], s)
		}
	}
	for _, n := range []int64{0, 1, -1, 1<<63 - 1, -1 << 63} {
		got, err := call(host(t, decimalID, "NewFromInt"), n)
		require.NoError(t, err)
		assert.Equal(t, text(decimal.NewFromInt(n)), got[0])
		got, err = call(host(t, bigID, "NewInt"), n)
		require.NoError(t, err)
		assert.Equal(t, text(big.NewInt(n)), got[0])
	}
	got, err := call(host(t, decimalID, "Zero"))
	require.NoError(t, err)
	assert.Equal(t, text(decimal.Zero), got[0])
}

func TestTableMatchesTheRealTypes(t *testing.T) {
	reg := wflang.DefaultRegistry()
	require.NoError(t, Bind(reg, nil))
	reals := map[string]struct {
		typ         reflect.Type
		funcs, vars map[string]any
	}{
		decimalID: {
			reflect.TypeOf(decimal.Decimal{}),
			map[string]any{"NewFromInt": decimal.NewFromInt, "NewFromString": decimal.NewFromString, "RequireFromString": decimal.RequireFromString},
			map[string]any{"Zero": decimal.Zero},
		},
		bigID: {reflect.TypeOf(new(big.Int)), map[string]any{"NewInt": big.NewInt}, map[string]any{}},
	}
	require.Len(t, Types(), len(reals))
	for _, typ := range Types() {
		real, ok := reals[typ.ID]
		require.True(t, ok, typ.ID)
		value := real.typ
		if value.Kind() == reflect.Pointer {
			value = value.Elem()
		}
		assert.Equal(t, typ.ID, value.PkgPath()+"."+value.Name())
		zero, err := json.Marshal(reflect.New(value).Interface())
		require.NoError(t, err)
		assert.JSONEq(t, string(zero), string(typ.Zero))
		// hostType 是宿主签名里代替真实类型的类型。
		hostType := func(rt reflect.Type) reflect.Type {
			if rt == real.typ {
				return rawType
			}
			return rt
		}
		check := func(name string, f Func, want reflect.Type, skip int) {
			got := host(t, typ.ID, name).Type()
			var in, out []reflect.Type
			for i := skip; i < want.NumIn(); i++ {
				in = append(in, hostType(want.In(i)))
			}
			for i := range want.NumOut() {
				out = append(out, hostType(want.Out(i)))
			}
			assert.Equal(t, reflect.FuncOf(in, out, false), got, "%s.%s", typ.ID, name)
			dot := strings.LastIndex(f.Host, ".")
			assert.Equal(t, name, f.Host[dot+1:])
			assert.True(t, reg.HasPackageFunc(f.Host[:dot], name), f.Host)
		}
		for name, f := range typ.Methods {
			method, ok := real.typ.MethodByName(name)
			require.True(t, ok, "%s has no method %s", typ.ID, name)
			skip := 0
			if f.NewReceiver {
				skip = 1
			}
			check(name, f, method.Type, skip)
		}
		for name, f := range typ.Funcs {
			require.Contains(t, real.funcs, name)
			check(name, f, reflect.TypeOf(real.funcs[name]), 0)
		}
		for name, f := range typ.Vars {
			require.Contains(t, real.vars, name)
			check(name, f, reflect.FuncOf(nil, []reflect.Type{reflect.TypeOf(real.vars[name])}, false), 0)
		}
		assert.Len(t, typ.Funcs, len(real.funcs))
		assert.Len(t, typ.Vars, len(real.vars))
	}
}

func TestLimits(t *testing.T) {
	nines := strings.Repeat("9", maxDigits)
	accepted := map[string][]string{
		decimalID: {nines, `"-` + nines + `"`, `"0.` + nines[1:] + `"`, `"1e10000"`, `"1e-10000"`, `"` + nines + `e10000"`, `"` + nines + `e-10000"`},
		bigID:     {nines, "-" + nines},
	}
	refused := map[string]map[string]string{
		decimalID: {
			nines + "9": "more than 10,000 digits", `"0.` + nines + `"`: "more than 10,000 digits",
			`"` + strings.Repeat("9", 5_000_000) + `"`: "more than 10,000 digits",
			`"1e10001"`: "exponent beyond", `"1e-10001"`: "exponent beyond", `"1e30000000"`: "exponent beyond",
			`"0e30000000"`: "exponent beyond", `1e-2000000000`: "exponent beyond",
		},
		bigID: {nines + "9": "more than 10,000 digits", strings.Repeat("9", 5_000_000): "more than 10,000 digits"},
	}
	start := time.Now()
	for _, typ := range Types() {
		for name := range typ.Methods {
			impl := host(t, typ.ID, name)
			args := func(x string) []any {
				out := []any{json.RawMessage(x)}
				if impl.Type().NumIn() == 2 {
					out = append(out, json.RawMessage(`1`))
				}
				return out
			}
			for _, x := range accepted[typ.ID] {
				_, err := call(impl, args(x)...)
				require.NoError(t, err, "%s %.20s", name, x)
			}
			for x, want := range refused[typ.ID] {
				_, err := call(impl, args(x)...)
				require.ErrorContains(t, err, want, "%s %.20s", name, x)
				require.ErrorContains(t, err, "Activity")
				if impl.Type().NumIn() == 2 {
					_, err = call(impl, json.RawMessage(`1`), json.RawMessage(x))
					require.ErrorContains(t, err, want, "%s second %.20s", name, x)
				}
			}
		}
	}
	// 宽松的上限只用来发现超限值被展开（单次十秒以上）。
	assert.Less(t, time.Since(start), 60*time.Second)

	// 指数超限的文本可以解析和传递，不展开。
	for s, want := range map[string]string{
		"1e30000000": `"1e30000000"`, "-1.50e2000000000": `"-150e1999999998"`, "0e30000000": `"0"`, "1e-30000000": `"1e-30000000"`,
	} {
		for _, name := range []string{"NewFromString", "RequireFromString"} {
			got, err := call(host(t, decimalID, name), s)
			require.NoError(t, err)
			assert.Equal(t, json.RawMessage(want), got[0], s)
		}
	}
	for _, name := range []string{"NewFromString", "RequireFromString"} {
		_, err := call(host(t, decimalID, name), strings.Repeat("9", 5_000_000))
		require.ErrorContains(t, err, "more than 10,000 digits")
	}

	// 结果可以超限，下一次运算拒绝它。
	product, err := call(host(t, decimalID, "Mul"), json.RawMessage(nines), json.RawMessage(nines))
	require.NoError(t, err)
	_, err = call(host(t, decimalID, "Sign"), product[0])
	require.ErrorContains(t, err, "more than 10,000 digits")
}

func TestNilAndBrokenOperands(t *testing.T) {
	for _, typ := range Types() {
		name := typ.ID[strings.LastIndex(typ.ID, "/")+1:]
		for method := range typ.Methods {
			impl := host(t, typ.ID, method)
			args := []any{json.RawMessage(nil)}
			if impl.Type().NumIn() == 2 {
				args = append(args, json.RawMessage(`1`))
			}
			got, err := call(impl, args...)
			if typ.ID == bigID && method == "String" {
				require.NoError(t, err)
				assert.Equal(t, (*big.Int)(nil).String(), got[0])
				continue
			}
			require.ErrorContains(t, err, "nil pointer", "%s.%s", name, method)
			args[0] = json.RawMessage(`{"a":"` + strings.Repeat("x", 100) + `"}`)
			_, err = call(impl, args...)
			require.ErrorContains(t, err, "is not a "+name, method)
			assert.Less(t, len(err.Error()), 100)
		}
	}
	for _, x := range []string{`""`, `"abc"`, `true`, `[]`} {
		_, err := call(host(t, decimalID, "Sign"), json.RawMessage(x))
		require.ErrorContains(t, err, "is not a decimal.Decimal", x)
	}
	for _, x := range []string{`"5"`, `1.0`, `1e3`, `true`} {
		_, err := call(host(t, bigID, "Sign"), json.RawMessage(x))
		require.ErrorContains(t, err, "is not a big.Int", x)
	}
}

// 修改全局变量，不能并行。
func TestLibraryGlobalsHaveNoEffect(t *testing.T) {
	quotes, precision, negative, zero := decimal.MarshalJSONWithoutQuotes, decimal.DivisionPrecision, decimal.PowPrecisionNegativeExponent, decimal.Zero
	t.Cleanup(func() {
		decimal.MarshalJSONWithoutQuotes, decimal.DivisionPrecision, decimal.PowPrecisionNegativeExponent, decimal.Zero = quotes, precision, negative, zero
	})
	decimal.MarshalJSONWithoutQuotes, decimal.DivisionPrecision, decimal.PowPrecisionNegativeExponent, decimal.Zero = true, 1, 1, decimal.NewFromInt(7)

	for _, c := range []struct {
		name string
		args []any
		want string
	}{
		{"Add", []any{json.RawMessage(`"0.123456789"`), json.RawMessage(`1`)}, `"1.123456789"`},
		{"NewFromInt", []any{int64(3)}, `"3"`},
		{"RequireFromString", []any{"1.50"}, `"1.5"`},
		{"Zero", nil, `"0"`},
	} {
		got, err := call(host(t, decimalID, c.name), c.args...)
		require.NoError(t, err)
		assert.Equal(t, json.RawMessage(c.want), got[0], c.name)
	}
}

const flowSource = `package boundtypes

import (
	"math/big"
	"github.com/shopspring/decimal"
)

type Order struct {
	Price, Fee decimal.Decimal
	Total, Limit *big.Int
}

`

func TestTranslatedWorkflows(t *testing.T) {
	bound := map[string]go2wlang.BoundType{}
	for _, typ := range Types() {
		table := func(funcs map[string]Func) map[string]go2wlang.BoundFunc {
			out := map[string]go2wlang.BoundFunc{}
			for name, f := range funcs {
				out[name] = go2wlang.BoundFunc{Host: f.Host, NewReceiver: f.NewReceiver}
			}
			return out
		}
		bound[typ.ID] = go2wlang.BoundType{Zero: typ.Zero, Methods: table(typ.Methods), Funcs: table(typ.Funcs), Vars: table(typ.Vars)}
	}
	// 翻译会 Chdir，这个测试及其子测试保持串行。
	dir, err := os.Getwd()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.Chdir(dir)) })

	cases := []struct{ name, body, in, want, err string }{
		{
			name: "decimal",
			body: `func Flow(_ int, in Order) []any {
	sum := in.Price.Add(in.Fee).Mul(decimal.NewFromInt(3)).Sub(decimal.RequireFromString("0.5")).Neg()
	parsed, err := decimal.NewFromString("2.50")
	if err != nil {
		return nil
	}
	_, bad := decimal.NewFromString("x")
	var unset decimal.Decimal
	return []any{sum, sum.String(), sum.Cmp(decimal.Zero), sum.IsNegative(), parsed.GreaterThan(sum), parsed.Equal(parsed), unset.IsZero(), bad.Error(), unset}
}`,
			in:   `{"Price":1.10,"Fee":"0.20"}`,
			want: `["-3.4","-3.4",-1,true,true,true,true,"can't convert x to decimal","0"]`,
		},
		{
			name: "big.Int",
			body: `func Flow(_ int, in Order) []any {
	sum := new(big.Int).Add(in.Total, in.Total)
	sum = new(big.Int).Mul(sum, big.NewInt(10))
	sum = new(big.Int).Sub(sum, big.NewInt(1))
	neg := new(big.Int).Neg(sum)
	return []any{sum, sum.String(), neg.Sign(), sum.Cmp(in.Total), in.Limit.String()}
}`,
			in:   `{"Total":123456789012345678901234567890}`,
			want: `[2469135780246913578024691357799,"2469135780246913578024691357799",-1,1,"<nil>"]`,
		},
		{name: "null pointer", body: `func Flow(_ int, in Order) string { return in.Limit.String() }`, in: `{"Limit":null}`, want: `"<nil>"`},
		{name: "nil operand", body: `func Flow(_ int, in Order) int { return in.Limit.Sign() }`, in: `{}`, err: `"Sign" panicked: nil pointer: *big.Int operand`},
		{name: "over the limit", body: `func Flow(_ int, in Order) int { return in.Price.Cmp(in.Fee) }`, in: `{"Price":"1e30000000"}`, err: "do this calculation in an Activity"},
		{name: "require panics", body: `func Flow(_ int, in Order) decimal.Decimal { return decimal.RequireFromString("x") }`, in: `{}`, err: `"RequireFromString" panicked: can't convert x to decimal`},
	}
	for _, level := range capability.Levels() {
		for _, c := range cases {
			t.Run(string(level)+"/"+c.name, func(t *testing.T) {
				res, err := go2wlang.TranslateFileDetailed([]byte(flowSource+c.body), go2wlang.Options{
					FuncName: "Flow", Lang: string(level), Dir: dir, Filename: filepath.Join(dir, "flow.go"),
					TranslateHelpers: true, HostPackages: []string{}, OpaqueTypes: true, BoundTypes: bound,
				})
				require.NoError(t, err)
				reg := wflang.DefaultRegistry()
				require.NoError(t, Bind(reg, nil))
				prog, err := wflang.NewEngine(wflang.EngineOptions{Registry: reg}).CompileJSON(res.JSON)
				require.NoError(t, err, string(res.JSON))
				input, err := reg.DecodeJSONValueAt(level, res.Entry.Input, json.RawMessage(c.in))
				require.NoError(t, err)
				value, err := prog.Run(context.Background(), wflang.RunOptions{Vars: map[string]any{res.Entry.InputVar: input}})
				if c.err != "" {
					require.ErrorContains(t, err, c.err)
					return
				}
				require.NoError(t, err, string(res.JSON))
				out, err := reg.EncodeJSONValueAt(level, value)
				require.NoError(t, err)
				assert.JSONEq(t, c.want, string(out), string(res.JSON))
			})
		}
	}
}

// BenchmarkWorstCase 是单次被接受的调用里最贵的几种。
func BenchmarkWorstCase(b *testing.B) {
	nines := strings.Repeat("9", maxDigits)
	high, low := json.RawMessage(`"`+nines+`e10000"`), json.RawMessage(`"`+nines+`e-10000"`)
	for _, c := range []struct {
		id, name string
		args     []any
	}{
		{decimalID, "Add", []any{high, low}},
		{decimalID, "Mul", []any{high, high}},
		{decimalID, "Mul", []any{low, low}},
		{decimalID, "Cmp", []any{high, low}},
		{decimalID, "String", []any{high}},
		{bigID, "Mul", []any{json.RawMessage(nines), json.RawMessage(nines)}},
		{decimalID, "NewFromString", []any{strings.Repeat("9", maxTextLength-6) + "e10000"}},
		{decimalID, "NewFromString", []any{strings.Repeat("9", maxTextLength-7) + "e-10000"}},
	} {
		b.Run(c.id[strings.LastIndex(c.id, ".")+1:]+"/"+c.name, func(b *testing.B) {
			f := host(b, c.id, c.name)
			for b.Loop() {
				if _, err := call(f, c.args...); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// 解码时只核对写法：超限的值能原样传递，坏写法在进入 Workflow 时就失败。
func TestBindChecks(t *testing.T) {
	long := strings.Repeat("9", maxDigits+100)
	for name, tc := range map[string]struct {
		check func(json.RawMessage) error
		good  []string
		bad   []string
	}{
		"decimal": {checkDecimal, []string{`"1.5"`, `2`, `null`, `"1e30000000"`, `"` + long + `"`, long}, []string{`"abc"`, `true`, `{}`, `"` + long + `x"`}},
		"big":     {checkBig, []string{`12`, `-12`, `null`, long, "-" + long}, []string{`"12"`, `1.5`, `true`, `{}`, long + ".5", long + "e1"}},
	} {
		for _, raw := range tc.good {
			if err := tc.check(json.RawMessage(raw)); err != nil {
				t.Errorf("%s %.40s: %v", name, raw, err)
			}
		}
		for _, raw := range tc.bad {
			if tc.check(json.RawMessage(raw)) == nil {
				t.Errorf("%s %.40s: accepted", name, raw)
			}
		}
	}
	reg := registry.New()
	if err := BindChecks(reg); err != nil {
		t.Fatal(err)
	}
}
