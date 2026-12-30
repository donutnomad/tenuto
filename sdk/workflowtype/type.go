// Package workflowtype 声明 Workflow 代码里可以调用方法的类型。
//
// 声明包为每个类型调用一次 New（生成器按 @WorkflowType 标注写出这些调用），生成器、Server 与 Worker 用同一份声明：
// 生成器据此接受调用并记下签名，执行 Program 的进程据此绑定宿主函数。
package workflowtype

import (
	"encoding"
	"encoding/json"
	"fmt"
	"go/token"
	"maps"
	"math/big"
	"net/url"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/shopspring/decimal"

	"github.com/donutnomad/tenuto/internal/jsonvalue"
)

// Type 是一个声明过的类型与它开放的方法、函数。零值无效，用 New 构造。
type Type struct {
	id            string
	rtype         reflect.Type
	zero          json.RawMessage
	methods       []function
	funcs         []function
	referencedIDs []string
}

// Methods 是开放的方法：Go 方法名到方法表达式，如 "Add": money.Amount.Add。
type Methods map[string]any

// Funcs 是开放的包级函数：Go 函数名到函数值，如 "FromCents": money.FromCents。
type Funcs map[string]any

// function 是一个开放的方法或函数。
type function struct {
	name      string
	value     any
	signature string
}

var (
	errorType   = reflect.TypeFor[error]()
	decimalType = reflect.TypeFor[decimal.Decimal]()
	bigType     = reflect.TypeFor[big.Int]()
	timeType    = reflect.TypeFor[time.Time]()
)

// New 声明 T。声明不合规则时 panic：它写在包级，和 regexp.MustCompile 一样在启动时暴露。
func New[T any](methods Methods, funcs Funcs) Type {
	declared, err := declare(reflect.TypeFor[T](), methods, funcs)
	if err != nil {
		panic("workflowtype: " + err.Error())
	}
	return declared
}

func declare(rtype reflect.Type, methods Methods, funcs Funcs) (Type, error) {
	if rtype.PkgPath() == "" || rtype.Kind() == reflect.Interface || !token.IsExported(rtype.Name()) || strings.Contains(rtype.Name(), "[") {
		return Type{}, fmt.Errorf("%s: only exported, non-generic, named non-interface types can be declared", rtype)
	}
	id := typeID(rtype)
	if rtype == timeType || rtype == decimalType || rtype == bigType {
		return Type{}, fmt.Errorf("%s is built in and cannot be declared", id)
	}
	if !encodes(rtype) || !decodes(rtype) {
		hint := "give it MarshalJSON and UnmarshalJSON (or the Text pair)"
		if rtype.Kind() == reflect.Struct && !encodes(rtype) && !decodes(rtype) {
			hint = "a struct without its own encoding needs no declaration: Workflow code already reads its fields and calls its methods"
		}
		return Type{}, fmt.Errorf("%s has no encoding and decoding methods of its own; %s", id, hint)
	}
	// 没赋值的值要能直接参与计算，它的 JSON 写进 Program。
	zero := reflect.New(rtype)
	data, err := jsonvalue.MarshalUser(zero.Interface())
	if err == nil {
		err = jsonvalue.UnmarshalUser(data, reflect.New(rtype).Interface(), nil)
	}
	if err != nil {
		return Type{}, fmt.Errorf("%s: its zero value must encode and decode back: %w", id, err)
	}
	out := Type{id: id, rtype: rtype, zero: data}
	for _, name := range slices.Sorted(maps.Keys(methods)) {
		value := methods[name]
		method, ok := rtype.MethodByName(name)
		if !ok {
			return Type{}, fmt.Errorf("%s has no method %s with a value receiver", id, name)
		}
		if value == nil || reflect.TypeOf(value) != method.Type || goName(value) != id+"."+name {
			return Type{}, fmt.Errorf("%s: method %q must be the method expression %s.%s", id, name, rtype.Name(), name)
		}
		if err := out.add(&out.methods, name, id+"."+name, value, 1); err != nil {
			return Type{}, err
		}
	}
	for _, name := range slices.Sorted(maps.Keys(funcs)) {
		value := funcs[name]
		qualified := rtype.PkgPath() + "." + name
		if value == nil || reflect.TypeOf(value).Kind() != reflect.Func || !token.IsExported(name) || goName(value) != qualified {
			return Type{}, fmt.Errorf("%s: function %q must be the exported function %s of the package of %s", id, name, qualified, rtype.Name())
		}
		if err := out.add(&out.funcs, name, qualified, value, 0); err != nil {
			return Type{}, err
		}
	}
	return out, nil
}

// add 核对 value 的参数与结果并记下它的签名文本，skip 是方法的接收者个数。
func (t *Type) add(list *[]function, name, qualified string, value any, skip int) error {
	signature := reflect.TypeOf(value)
	if signature.IsVariadic() {
		return fmt.Errorf("%s is variadic", qualified)
	}
	render := func(typ reflect.Type) (string, error) {
		text, referenced, err := typeText(typ)
		if err != nil {
			return "", fmt.Errorf("%s: %w", qualified, err)
		}
		if referenced != "" && referenced != t.id {
			t.referencedIDs = append(t.referencedIDs, referenced)
		}
		return text, nil
	}
	var params, results []string
	for i := skip; i < signature.NumIn(); i++ {
		text, err := render(signature.In(i))
		if err != nil {
			return err
		}
		params = append(params, text)
	}
	for i := range signature.NumOut() {
		if signature.Out(i) == errorType && i == signature.NumOut()-1 {
			results = append(results, "error")
			continue
		}
		text, err := render(signature.Out(i))
		if err != nil {
			return err
		}
		results = append(results, text)
	}
	// 没有结果的函数只能靠改参数起作用，而传给它的指针指向副本。
	if len(results) == 0 {
		return fmt.Errorf("%s has no result: a change made through a pointer does not reach the Workflow variable", qualified)
	}
	*list = append(*list, function{name: name, value: value, signature: Signature(qualified, params, results)})
	return nil
}

// Signature 拼出签名文本。生成器按 go/types 渲染业务一侧的签名时用同一写法。
func Signature(qualified string, params, results []string) string {
	text := qualified + "(" + strings.Join(params, ", ") + ")"
	switch len(results) {
	case 0:
		return text
	case 1:
		return text + " " + results[0]
	}
	return text + " (" + strings.Join(results, ", ") + ")"
}

// typeText 渲染一个参数或结果类型；referenced 是它要求同时声明的类型。
func typeText(typ reflect.Type) (text, referenced string, err error) {
	switch {
	case typ == decimalType:
		return typeID(typ), "", nil
	case typ == reflect.PointerTo(decimalType):
		return "", "", fmt.Errorf("type %s cannot be used here (pass decimal.Decimal by value)", typ)
	case typ.Kind() == reflect.Pointer && typ.Elem() == bigType:
		return "*" + typeID(bigType), "", nil
	case typ.Kind() == reflect.Pointer && typ.Elem().PkgPath() != "" && hasCodec(typ.Elem()):
		text, referenced, err = typeText(typ.Elem())
		return "*" + text, referenced, err
	}
	if typ.PkgPath() != "" && hasCodec(typ) {
		if typ == timeType || typ == bigType || strings.Contains(typ.Name(), "[") {
			return "", "", fmt.Errorf("type %s cannot be used here (big.Int is passed as *big.Int)", typ)
		}
		return typeID(typ), typeID(typ), nil
	}
	switch typ.Kind() {
	case reflect.Bool, reflect.String, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		if typ.PkgPath() == "" {
			return typ.Kind().String(), "", nil
		}
		return typeID(typ) + "(" + typ.Kind().String() + ")", "", nil
	}
	return "", "", fmt.Errorf("type %s is not allowed: use bool, string, integers, declared types, decimal.Decimal, *big.Int and a final error", typ)
}

// ID 返回类型的 import path 与名字，如 example.com/money.Amount。
func (t Type) ID() string { return t.id }

func typeID(typ reflect.Type) string { return typ.PkgPath() + "." + typ.Name() }

// goName 返回函数值在运行时里的名字。包路径最后一段里的点被写成 %2e。
func goName(value any) string {
	fn := runtime.FuncForPC(reflect.ValueOf(value).Pointer())
	if fn == nil {
		return ""
	}
	name, err := url.PathUnescape(fn.Name())
	if err != nil {
		return fn.Name()
	}
	return name
}

func encodes(typ reflect.Type) bool {
	pointer := reflect.PointerTo(typ)
	return pointer.Implements(reflect.TypeFor[json.Marshaler]()) || pointer.Implements(reflect.TypeFor[encoding.TextMarshaler]())
}

func decodes(typ reflect.Type) bool {
	pointer := reflect.PointerTo(typ)
	return pointer.Implements(reflect.TypeFor[json.Unmarshaler]()) || pointer.Implements(reflect.TypeFor[encoding.TextUnmarshaler]())
}

func hasCodec(typ reflect.Type) bool {
	return typ.Kind() != reflect.Interface && (encodes(typ) || decodes(typ))
}
