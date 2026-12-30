package sdkgen

import (
	"encoding/json"
	"go/parser"
	"go/token"
	gotypes "go/types"
	"math/big"
	"path/filepath"
	"testing"
	"time"

	"github.com/donutnomad/wlang/go2wlang"
	wlangtypes "github.com/donutnomad/wlang/types"
	"github.com/shopspring/decimal"

	"github.com/donutnomad/tenuto/compiler/sdkgen/testdata/codecs"
	"github.com/donutnomad/tenuto/sdk/activity"
)

// 翻译器、按源码判断的 Args、按 go/types 判断的生成器与 Worker 登记时的 wire 指纹对同一个类型要得出同一个结论：
// 有一处不一致，生成通过的类型就会在登记或运行时失败。
func TestCodecDecisionsAgree(t *testing.T) {
	dir, err := filepath.Abs("testdata/codecs")
	if err != nil {
		t.Fatal(err)
	}
	module, err := findModule(dir)
	if err != nil {
		t.Fatal(err)
	}
	lookup := &typeLookup{module: module, packages: map[string]map[string]typeDecl{}, codecs: map[string]map[string][]string{}, external: map[string]string{}}
	loader := newPackageLoader()
	imports := map[string]string{"time": "time", "json": "encoding/json", "big": "math/big", "decimal": "github.com/shopspring/decimal"}
	// 用到每个导入，类型表达式才能在这个文件里求值。
	const header = `package codecs

import (
	"encoding/json"
	"math/big"
	"time"

	"github.com/donutnomad/tenuto/sdk/workflow"
	"github.com/shopspring/decimal"
)

var (
	_ json.Number
	_ big.Int
	_ time.Time
	_ decimal.Decimal
)
`
	filename := filepath.Join(dir, "probe.go")
	pkg, err := loader.loadPackage(map[string][]byte{filename: []byte(header + "var _ workflow.Context\n")}, filename, dir)
	if err != nil {
		t.Fatal(err)
	}
	scope := pkg.types.Scope()
	position := token.NoPos
	for _, file := range pkg.files {
		if samePath(pkg.fset.Position(file.Pos()).Filename, filename) {
			position = file.End() - 1
		}
	}
	wireOf := func(fingerprint func() (string, error)) bool {
		got, err := fingerprint()
		opaque, _ := activity.WireFingerprintOf[struct{ F json.RawMessage }]()
		return err == nil && got == opaque
	}
	const (
		both = codecJSON | codecText
	)
	for _, tc := range []struct {
		expr   string
		codec  codecKind
		opaque bool
		whole  wholeKind
		wire   func() (string, error)
	}{
		{"ByValue", codecJSON, true, wholeOpaque, activity.WireFingerprintOf[struct{ F codecs.ByValue }]},
		{"ByPointer", codecJSON, true, wholeOpaque, activity.WireFingerprintOf[struct{ F codecs.ByPointer }]},
		{"Text", codecText, true, wholeNever, activity.WireFingerprintOf[struct{ F codecs.Text }]},
		{"Embedded", both, true, wholeOpaque, activity.WireFingerprintOf[struct{ F codecs.Embedded }]},
		{"EmbeddedPointer", codecJSON, true, wholeOpaque, activity.WireFingerprintOf[struct{ F codecs.EmbeddedPointer }]},
		{"Alias", codecJSON, true, wholeOpaque, activity.WireFingerprintOf[struct{ F codecs.Alias }]},
		{"Defined", 0, false, wholePlain, activity.WireFingerprintOf[struct{ F codecs.Defined }]},
		{"DefinedEmbedded", both, true, wholeOpaque, activity.WireFingerprintOf[struct{ F codecs.DefinedEmbedded }]},
		{"Ambiguous", 0, false, wholePlain, activity.WireFingerprintOf[struct{ F codecs.Ambiguous }]},
		{"time.Time", both, false, wholeNever, activity.WireFingerprintOf[struct{ F time.Time }]},
		{"AliasTime", both, false, wholeNever, activity.WireFingerprintOf[struct{ F codecs.AliasTime }]},
		{"json.Number", 0, false, wholePlain, activity.WireFingerprintOf[struct{ F json.Number }]},
		{"json.RawMessage", codecJSON, true, wholeOpaque, activity.WireFingerprintOf[struct{ F json.RawMessage }]},
		{"big.Int", both, true, wholeNever, activity.WireFingerprintOf[struct{ F big.Int }]},
		{"decimal.Decimal", both, true, wholeNever, activity.WireFingerprintOf[struct{ F decimal.Decimal }]},
		{"CodecError", codecJSON, false, wholeOpaque, activity.WireFingerprintOf[struct{ F codecs.CodecError }]},
		{"Shape", 0, true, wholeOpaque, activity.WireFingerprintOf[struct{ F codecs.Shape }]},
		{"Contextual", 0, false, wholeOpaque, activity.WireFingerprintOf[struct{ F codecs.Contextual }]},
		{"interface{ M() }", 0, false, wholePlain, activity.WireFingerprintOf[struct{ F interface{ M() } }]},
	} {
		expr, err := parser.ParseExpr(tc.expr)
		if err != nil {
			t.Fatal(err)
		}
		ref := typeRef{dir: dir, imports: imports, expr: expr}
		if got := lookup.codecSet(lookup.unalias(ref, 0)); got != tc.codec {
			t.Errorf("%s: source codec = %d, want %d", tc.expr, got, tc.codec)
		}
		value, err := gotypes.Eval(pkg.fset, pkg.types, position, tc.expr)
		if err != nil {
			t.Fatalf("%s: %v (%v)", tc.expr, err, scope.Names())
		}
		if got := codecKinds(gotypes.Unalias(value.Type)); got != tc.codec {
			t.Errorf("%s: go/types codec = %d, want %d", tc.expr, got, tc.codec)
		}
		if got := lookup.wholeValue(ref); got != tc.whole {
			t.Errorf("%s: whole value = %d, want %d", tc.expr, got, tc.whole)
		}
		if got := wireOf(tc.wire); got != tc.opaque {
			t.Errorf("%s: wire opaque = %v, want %v", tc.expr, got, tc.opaque)
		}
		src := header + "type probeInput struct {\n\tF " + tc.expr + " `json:\"f\"`\n}\n\nfunc Probe(ctx workflow.Context, in probeInput) error { return nil }\n"
		translated, err := loader.translate([]byte(src), go2wlang.Options{FuncName: "Probe", Filename: filename, Dir: dir, OpaqueTypes: true})
		opaque := false
		if err == nil {
			for _, descriptor := range translated.Types {
				opaque = opaque || descriptor.Underlying == wlangtypes.TJSON
			}
		}
		if opaque != tc.opaque {
			t.Errorf("%s: translator opaque = %v (%v), want %v", tc.expr, opaque, err, tc.opaque)
		}
	}
}
