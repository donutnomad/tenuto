package executor

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/donutnomad/wlang/capability"
	wlregistry "github.com/donutnomad/wlang/registry"
	wltypes "github.com/donutnomad/wlang/types"
)

// payloadType 是随机生成的一个类型：同一份结构给出 wlang 描述符与 Go 的反射类型。
type payloadType struct {
	id     string
	goType reflect.Type
	kind   wltypes.TypeKind // 内置类型为空
	elem   *payloadType
	fields []payloadField
}

type payloadField struct {
	goName, jsonName string
	typ              *payloadType
}

type payloadGenerator struct {
	rng         *rand.Rand
	descriptors map[string]wltypes.TypeDescriptor
	records     int
}

// 互相只差大小写或折叠后相同的名字：K 与开尔文符号、s 与长 s、σ 与 ς。
var (
	goFieldNames   = []string{"Name", "NAME", "Id", "ID", "K", "S", "Value", "A_b", "Ab"}
	jsonFieldNames = []string{"name", "Name", "id", "iD", "k", "\u212a", "s", "\u017f", "σ", "Σ", "a_b", "AB", "value"}
	unknownKeys    = []string{"other", "F0", "na_me", "i-d", "-"}
)

func pick[T any](rng *rand.Rand, items []T) T { return items[rng.IntN(len(items))] }

func (g *payloadGenerator) builtin() *payloadType {
	return pick(g.rng, []*payloadType{
		{id: wltypes.TInt64, goType: reflect.TypeFor[int64]()},
		{id: wltypes.TString, goType: reflect.TypeFor[string]()},
		{id: wltypes.TBoolean, goType: reflect.TypeFor[bool]()},
		{id: wltypes.TAny, goType: reflect.TypeFor[any]()},
	})
}

func (g *payloadGenerator) typ(depth int) *payloadType {
	if depth == 0 {
		return g.builtin()
	}
	switch g.rng.IntN(7) {
	case 0:
		return g.record(depth - 1)
	case 1:
		elem := g.typ(depth - 1)
		return g.composite(wltypes.TypeKindSlice, "array<"+elem.id+">", elem, reflect.SliceOf(elem.goType))
	case 2:
		elem := g.typ(depth - 1)
		return g.composite(wltypes.TypeKindMap, "map<string,"+elem.id+">", elem, reflect.MapOf(reflect.TypeFor[string](), elem.goType))
	case 3:
		elem := g.record(depth - 1)
		return g.composite(wltypes.TypeKindPointer, "*"+elem.id, elem, reflect.PointerTo(elem.goType))
	default:
		return g.builtin()
	}
}

func (g *payloadGenerator) composite(kind wltypes.TypeKind, id string, elem *payloadType, goType reflect.Type) *payloadType {
	descriptor := wltypes.TypeDescriptor{ID: id, LanguageName: id, Kind: kind, Elem: elem.id}
	if kind == wltypes.TypeKindMap {
		descriptor.Key = wltypes.TString
	}
	g.descriptors[id] = descriptor
	return &payloadType{id: id, goType: goType, kind: kind, elem: elem}
}

func (g *payloadGenerator) record(depth int) *payloadType {
	g.records++
	id := "p.S" + strconv.Itoa(g.records)
	record := &payloadType{id: id, kind: wltypes.TypeKindRecord}
	descriptor := wltypes.TypeDescriptor{ID: id, LanguageName: id, Kind: wltypes.TypeKindRecord}
	var structFields []reflect.StructField
	usedGo, usedJSON := map[string]bool{}, map[string]bool{}
	for range 1 + g.rng.IntN(5) {
		goName := pick(g.rng, goFieldNames)
		jsonName, tag := goName, ""
		switch g.rng.IntN(6) {
		case 0:
		case 1:
			jsonName, tag = "-", `json:"-"`
		default:
			jsonName = pick(g.rng, jsonFieldNames)
			tag = `json:"` + jsonName + `"`
		}
		// 与编译器一样：JSON 名完全相同的两个字段不能声明。一个字段的 JSON 名等于另一个字段的 Go 名时，wlang 的
		// record 按别名取错字段，与键的对应规则无关，这里不生成。
		if usedGo[goName] || jsonName != "-" && usedJSON[jsonName] || jsonName != goName && usedGo[jsonName] || usedJSON[goName] {
			continue
		}
		usedGo[goName], usedJSON[jsonName] = true, true
		typ := g.typ(depth)
		record.fields = append(record.fields, payloadField{goName: goName, jsonName: jsonName, typ: typ})
		structFields = append(structFields, reflect.StructField{Name: goName, Type: typ.goType, Tag: reflect.StructTag(tag)})
		descriptor.Fields = append(descriptor.Fields, wltypes.FieldDescriptor{GoName: goName, JSONName: jsonName, TypeID: typ.id})
	}
	record.goType = reflect.StructOf(structFields)
	g.descriptors[id] = descriptor
	return record
}

func quoteJSON(text string) string {
	raw, _ := json.Marshal(text)
	return string(raw)
}

// value 写出一个类型正确的 JSON 值；结构体对象里混有大小写变体、重复键、null 与多余的键。
func (g *payloadGenerator) value(typ *payloadType, depth int) string {
	switch typ.kind {
	case wltypes.TypeKindRecord:
		var members []string
		for range g.rng.IntN(8) {
			if len(typ.fields) == 0 || g.rng.IntN(8) == 0 {
				members = append(members, quoteJSON(pick(g.rng, unknownKeys))+":1")
				continue
			}
			field := pick(g.rng, typ.fields)
			key := field.jsonName
			switch g.rng.IntN(6) {
			case 0:
				key = strings.ToUpper(key)
			case 1:
				key = strings.ToLower(key)
			case 2:
				key = field.goName
			case 3:
				key = pick(g.rng, jsonFieldNames)
			}
			// 键可能落到另一个字段上，值按它实际写入的字段生成，保证类型正确。
			target := goTarget(typ, key)
			if target == nil {
				members = append(members, quoteJSON(key)+":1")
				continue
			}
			item := "null"
			if g.rng.IntN(5) != 0 {
				item = g.value(target, depth+1)
			}
			members = append(members, quoteJSON(key)+":"+item)
		}
		return "{" + strings.Join(members, ",") + "}"
	case wltypes.TypeKindSlice:
		items := make([]string, g.rng.IntN(3))
		for i := range items {
			items[i] = g.value(typ.elem, depth+1)
		}
		return "[" + strings.Join(items, ",") + "]"
	case wltypes.TypeKindMap:
		var members []string
		for range g.rng.IntN(3) {
			members = append(members, quoteJSON(pick(g.rng, []string{"name", "Name", "x"}))+":"+g.value(typ.elem, depth+1))
		}
		return "{" + strings.Join(members, ",") + "}"
	case wltypes.TypeKindPointer:
		return g.value(typ.elem, depth)
	}
	switch typ.id {
	case wltypes.TInt64:
		return strconv.Itoa(g.rng.IntN(1000))
	case wltypes.TString:
		return quoteJSON(pick(g.rng, []string{"", "a", "b"}))
	case wltypes.TBoolean:
		return strconv.FormatBool(g.rng.IntN(2) == 0)
	}
	return pick(g.rng, []string{"1", `"x"`, `{"Name":1,"name":2}`, `[1,{"ID":null}]`, "true"})
}

// goTarget 由 encoding/json 判定键 key 写入哪个字段：往只有这一个键的对象里放一个任何类型都接受或拒绝的探针。
func goTarget(record *payloadType, key string) *payloadType {
	fields := make([]reflect.StructField, record.goType.NumField())
	for i := range fields {
		fields[i] = reflect.StructField{Name: record.goType.Field(i).Name, Type: reflect.TypeFor[*json.RawMessage](), Tag: record.goType.Field(i).Tag}
	}
	probe := reflect.New(reflect.StructOf(fields))
	if err := json.Unmarshal([]byte("{"+quoteJSON(key)+":0}"), probe.Interface()); err != nil {
		panic(err)
	}
	for i := range fields {
		if !probe.Elem().Field(i).IsNil() {
			for _, field := range record.fields {
				if field.goName == fields[i].Name {
					return field.typ
				}
			}
		}
	}
	return nil
}

func goDecoded(t *testing.T, goType reflect.Type, raw []byte) string {
	t.Helper()
	target := reflect.New(goType)
	if err := json.Unmarshal(raw, target.Interface()); err != nil {
		t.Fatalf("encoding/json 解码 %s: %v", raw, err)
	}
	out, err := json.Marshal(target.Elem().Interface())
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}

// 随机结构体与随机键名下，解释器解码出的值与 encoding/json 相同。载荷有两种来路：保留键顺序的 JSON 文本
// （Workflow 输入、Update 参数），以及已经解码成 map 的载荷（Signal、Activity 与子 Workflow 结果）。
func TestTypedDecodingMatchesEncodingJSONKeys(t *testing.T) {
	t.Parallel()
	for seed := range uint64(4000) {
		g := &payloadGenerator{rng: rand.New(rand.NewPCG(seed, 1)), descriptors: map[string]wltypes.TypeDescriptor{}}
		root := g.record(3)
		level := capability.V1
		if seed%2 == 0 {
			level = capability.V2
		}
		reg := wlregistry.New()
		if err := reg.BindDescriptorsAt(level, g.descriptors); err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		raw := []byte(g.value(root, 0))
		decode := func(input []byte) string {
			value, err := DecodeTypedJSONAt(level, reg, root.id, input)
			if err != nil {
				t.Fatalf("seed %d: 解码 %s: %v", seed, input, err)
			}
			encoded, err := reg.EncodeJSONValueAt(level, value)
			if err != nil {
				t.Fatalf("seed %d %s 载荷 %s 编码: %v", seed, root.goType, input, err)
			}
			return goDecoded(t, root.goType, encoded)
		}
		describe := func() string { return fmt.Sprintf("seed %d %s 载荷 %s", seed, root.goType, raw) }
		if got, want := decode(raw), goDecoded(t, root.goType, raw); got != want {
			t.Fatalf("%s\n解释器     %s\nencoding/json %s", describe(), got, want)
		}
		var object map[string]any
		decoder := json.NewDecoder(strings.NewReader(string(raw)))
		decoder.UseNumber()
		if err := decoder.Decode(&object); err != nil {
			t.Fatal(err)
		}
		sorted, err := json.Marshal(object)
		if err != nil {
			t.Fatal(err)
		}
		normalized, err := json.Marshal(NormalizeTypedPayload(reg, root.id, object))
		if err != nil {
			t.Fatal(err)
		}
		value, err := reg.DecodeJSONValueAt(level, root.id, normalized)
		if err != nil {
			t.Fatalf("%s: 规范化后解码 %s: %v", describe(), normalized, err)
		}
		encoded, err := reg.EncodeJSONValueAt(level, value)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := goDecoded(t, root.goType, encoded), goDecoded(t, root.goType, sorted); got != want {
			t.Fatalf("%s（经 map）\n解释器     %s\nencoding/json %s", describe(), got, want)
		}
	}
}

// 键的对应规则只作用于结构体字段，map[string]any 与 map<string,T> 的键原样保留。
func TestNormalizeTypedPayloadKeepsMapKeys(t *testing.T) {
	t.Parallel()
	reg := wlregistry.New()
	payload := map[string]any{"Name": json.Number("1"), "name": json.Number("2")}
	for _, typeID := range []string{wltypes.TAny, "map<string,any>"} {
		got, _ := NormalizeTypedPayload(reg, typeID, payload).(map[string]any)
		if len(got) != 2 {
			t.Errorf("%s: %v", typeID, got)
		}
	}
}
