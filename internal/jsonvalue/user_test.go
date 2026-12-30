package jsonvalue

import (
	"bytes"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"math"
	"math/big"
	"reflect"
	"strings"
	"testing"
	"time"
)

type valueMarshaler struct{ A int }

func (valueMarshaler) MarshalJSON() ([]byte, error) { return []byte(`{ "custom" : "value" }`), nil }

type pointerMarshaler struct{ A int }

func (*pointerMarshaler) MarshalJSON() ([]byte, error) { return []byte(`"pointer"`), nil }

type textValue struct{ S string }

func (t textValue) MarshalText() ([]byte, error) { return []byte("text:" + t.S), nil }

type pointerText struct{ S string }

func (t *pointerText) MarshalText() ([]byte, error) { return []byte("ptext:" + t.S), nil }

type Embedded struct {
	Shared string
	Inner  int `json:"inner,omitempty"`
}

type outer struct {
	*Embedded
	time.Duration
	Shared  string `json:"shared_outer"`
	private int
}

type embeddedBig struct{ big.Int }

type compatValues struct {
	NilSlice      []int
	EmptySlice    []int
	NilMap        map[string]int
	EmptyMap      map[string]int
	OmitSlice     []int          `json:",omitempty"`
	OmitMap       map[string]int `json:",omitempty"`
	OmitStruct    struct{}       `json:",omitempty"`
	OmitArray     [0]int         `json:",omitempty"`
	OmitPointer   *int           `json:",omitempty"`
	OmitString    string         `json:",omitempty"`
	OmitZero      time.Time      `json:",omitzero"`
	Outer         outer
	Bytes         []byte
	NilBytes      []byte
	ByteArray     [3]byte
	Floats        []float64
	Float32       float32
	HTML          string
	InvalidUTF8   string
	Sorted        map[string]any
	IntKeys       map[int]string
	TextKeys      map[textValue]int
	Time          time.Time
	Duration      time.Duration
	Value         valueMarshaler
	ValuePointer  *valueMarshaler
	Pointer       pointerMarshaler
	PointerRef    *pointerMarshaler
	PointerInMap  map[string]pointerMarshaler
	PointerInList []pointerMarshaler
	Text          textValue
	PointerText   pointerText
	Raw           json.RawMessage
	NilRaw        json.RawMessage
	Number        json.Number
	BigPointer    *big.Int
	NilBigPointer *big.Int
	Quoted        int    `json:",string"`
	QuotedBool    bool   `json:",string"`
	QuotedString  string `json:",string"`
	Float         big.Float
	Rat           big.Rat
	Any           any
	NilInterface  interface{ M() }
	EmbeddedBig   embeddedBig
}

func compatSample() compatValues {
	n := big.NewInt(42)
	return compatValues{
		EmptySlice: []int{}, EmptyMap: map[string]int{}, OmitSlice: []int{}, OmitMap: map[string]int{},
		Outer: outer{Embedded: &Embedded{Shared: "embedded", Inner: 3}, Duration: time.Second, Shared: "outer"},
		Bytes: []byte("hello"), ByteArray: [3]byte{1, 2, 3},
		Floats:  []float64{0, -0.0, 1, 1.5, 1e20, 1e21, 1e-6, 1e-7, math.MaxFloat64, math.SmallestNonzeroFloat64},
		Float32: 0.1, HTML: "<a href='x'>&\u2028\u2029</a>", InvalidUTF8: "bad\xff\xfe",
		Sorted:   map[string]any{"b": 1, "a": []any{valueMarshaler{}, pointerMarshaler{}}, "é": nil, "Z": textValue{"z"}},
		IntKeys:  map[int]string{10: "ten", 9: "nine", -1: "minus"},
		TextKeys: map[textValue]int{{"b"}: 2, {"a"}: 1},
		Time:     time.Date(2026, 1, 2, 3, 4, 5, 6, time.FixedZone("x", 3600)), Duration: time.Minute,
		ValuePointer: &valueMarshaler{}, PointerRef: &pointerMarshaler{},
		PointerInMap: map[string]pointerMarshaler{"a": {}}, PointerInList: []pointerMarshaler{{}},
		Text: textValue{"t"}, PointerText: pointerText{"p"},
		Raw: json.RawMessage(`{"z": 1, "a": "<>"}`), Number: "123456789012345678901234567890",
		BigPointer: n, Quoted: 7, QuotedBool: true, QuotedString: "q<",
		Any: map[string]any{"n": json.Number("1.10"), "u": uint64(math.MaxUint64)},
	}
}

// 除按值存放的 big.Int 外，用户值的编码与 encoding/json 逐字节相同：History 里已有的载荷与命令比对依赖它。
func TestMarshalUserMatchesEncodingJSON(t *testing.T) {
	t.Parallel()
	sample := compatSample()
	values := []any{sample, &sample, map[string]any{"v": sample}, []any{&sample}, nil, (*compatValues)(nil), "x", 1.5, []int(nil),
		map[string]int(nil), valueMarshaler{}, pointerMarshaler{}, &pointerMarshaler{}, (*big.Int)(nil), big.NewInt(-3), embeddedBig{}, &embeddedBig{}}
	for i, value := range values {
		want, wantErr := json.Marshal(value)
		got, gotErr := MarshalUser(value)
		if (wantErr == nil) != (gotErr == nil) || !bytes.Equal(want, got) {
			t.Errorf("value %d:\n got %s %v\nwant %s %v", i, got, gotErr, want, wantErr)
		}
	}
	for _, value := range []any{math.NaN(), make(chan int), map[string]any{"f": func() {}}} {
		if _, err := MarshalUser(value); err == nil {
			t.Errorf("%T encoded", value)
		}
	}
}

func TestMarshalUserEncodesBigIntByValueAsNumber(t *testing.T) {
	t.Parallel()
	value, _ := new(big.Int).SetString("123456789012345678901234567890", 10)
	type holder struct{ N big.Int }
	for name, input := range map[string]any{
		"field":     holder{*value},
		"map":       map[string]any{"N": *value},
		"map value": map[string]big.Int{"N": *value},
		"nested":    map[string]any{"N": []any{*value}},
		"pointer":   &holder{*value},
	} {
		got, err := MarshalUser(input)
		if err != nil || !strings.Contains(string(got), "123456789012345678901234567890") {
			t.Errorf("%s = %s, %v", name, got, err)
		}
	}
}

type decodeTarget struct {
	Name     string
	Tagged   int `json:"tagged"`
	Quoted   int `json:",string"`
	Embedded     // 提升字段
	Slice    []int
	Map      map[string]int
	Time     time.Time
	Big      big.Int
	Bytes    []byte
	Array    [2]int
	Pointer  *int
	Raw      json.RawMessage
}

// 解码与 encoding/json 一致：大小写不敏感的字段匹配、重复键、null 与错误类型。
func TestUnmarshalUserMatchesEncodingJSON(t *testing.T) {
	t.Parallel()
	inputs := []string{
		`{"NAME":"a","TaGgEd":1,"quoted":"5","shared":"s","slice":[1,2],"map":{"a":1},"time":"2026-01-02T03:04:05Z","big":12,"bytes":"aGk=","array":[1,2,3],"pointer":1,"raw":{ "a":1 }}`,
		`{"name":"a","name":"b","map":{"a":1},"map":{"b":2},"slice":[1,2,3],"slice":[4]}`,
		`{"name":null,"slice":null,"map":null,"pointer":null,"tagged":null,"unknown":1}`,
		`{"tagged":"x","name":"after"}`,
		`{"name":"bad` + "\xff" + `"}`,
		`[1]`, `{"name":`, `{} {}`, ``,
	}
	for _, input := range inputs {
		var want, client, activity decodeTarget
		wantErr := json.Unmarshal([]byte(input), &want)
		for name, got := range map[string]struct {
			target *decodeTarget
			decode func([]byte, any, *jsonv2.Unmarshalers) error
		}{"activity": {&activity, UnmarshalUser}, "client": {&client, UnmarshalUserExact}} {
			err := got.decode([]byte(input), got.target, nil)
			if reflect.TypeOf(err) != reflect.TypeOf(wantErr) {
				t.Errorf("%s %q: err = %T %v, want %T %v", name, input, err, err, wantErr, wantErr)
			}
			// 语法错误时 encoding/json 不写任何字段；这里的输入都来自已经解析过的 JSON。
			if _, syntax := errors.AsType[*json.SyntaxError](wantErr); !syntax && !reflect.DeepEqual(*got.target, want) {
				t.Errorf("%s %q:\n got %#v\nwant %#v", name, input, *got.target, want)
			}
		}
	}
}

func TestUnmarshalUserNumbers(t *testing.T) {
	t.Parallel()
	const input = `{"I":9007199254740993,"H":100000000000000000001,"F":1.5,"L":[7]}`
	var activity, client map[string]any
	if err := UnmarshalUser([]byte(input), &activity, nil); err != nil {
		t.Fatal(err)
	}
	if want := (map[string]any{"I": float64(9007199254740993), "H": float64(1e20), "F": 1.5, "L": []any{float64(7)}}); !reflect.DeepEqual(activity, want) {
		t.Errorf("activity = %#v", activity)
	}
	if err := UnmarshalUserExact([]byte(input), &client, nil); err != nil {
		t.Fatal(err)
	}
	if want := (map[string]any{"I": int64(9007199254740993), "H": float64(1e20), "F": 1.5, "L": []any{int64(7)}}); !reflect.DeepEqual(client, want) {
		t.Errorf("client = %#v", client)
	}
	type typed struct {
		H *big.Int
		F json.Number
		A any
	}
	var out typed
	if err := UnmarshalUserExact([]byte(`{"H":100000000000000000000000000001,"F":0.1234567890123456789012345,"A":5}`), &out, nil); err != nil {
		t.Fatal(err)
	}
	if out.H.String() != "100000000000000000000000000001" || out.F != "0.1234567890123456789012345" || out.A != int64(5) {
		t.Errorf("typed = %v %v %#v", out.H, out.F, out.A)
	}
}

type method interface{ kind() string }

type card struct{}

func (card) kind() string { return "card" }

type payment struct{ Method method }

func TestUnmarshalUserInterfaces(t *testing.T) {
	t.Parallel()
	calls := 0
	registered := jsonv2.UnmarshalFromFunc(func(decoder *jsontext.Decoder, target *method) error {
		calls++
		value, err := decoder.ReadValue()
		if err == nil && string(value) != "null" {
			*target = card{}
		}
		return err
	})
	for _, decode := range []func([]byte, any, *jsonv2.Unmarshalers) error{UnmarshalUser, UnmarshalUserExact} {
		var out payment
		err := decode([]byte(`{"Method":{}}`), &out, nil)
		if err == nil || !strings.Contains(err.Error(), "jsonvalue.method") || !strings.Contains(err.Error(), "client.Options.JSONUnmarshalers") {
			t.Errorf("unregistered: %v", err)
		}
		if err := decode([]byte(`{"Method":null}`), &out, nil); err != nil || out.Method != nil {
			t.Errorf("unregistered null: %#v, %v", out, err)
		}
		calls = 0
		if err := decode([]byte(`{"Method":{}}`), &out, registered); err != nil || out.Method != (card{}) {
			t.Errorf("registered: %#v, %v", out, err)
		}
		if err := decode([]byte(`{"Method":null}`), &out, registered); err != nil || calls != 2 {
			t.Errorf("registered null: calls = %d, %v", calls, err)
		}
		// 预先放了指针的接口与 encoding/json 一样解码进指向的值。
		preset := payment{Method: &card{}}
		if err := decode([]byte(`{"Method":{}}`), &preset, nil); err != nil {
			t.Errorf("preset pointer: %v", err)
		}
	}
}
