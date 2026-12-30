package workflowtype_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/shopspring/decimal"

	"github.com/donutnomad/tenuto/sdk/workflowtype"
)

type amount struct{ cents int64 }

type Amount struct{ amount }

func (a Amount) MarshalJSON() ([]byte, error)  { return json.Marshal(a.cents) }
func (a *Amount) UnmarshalJSON(d []byte) error { return json.Unmarshal(d, &a.cents) }
func (a Amount) Add(b Amount) Amount           { return Amount{amount{a.cents + b.cents}} }
func (a Amount) Sum(more ...Amount) Amount     { return a }
func (a Amount) Float() float64                { return 0 }
func (a Amount) Wait(time.Time)                {}
func (a Amount) Exact() *decimal.Decimal       { return nil }
func (a *Amount) Reset()                       { a.cents = 0 }

func Clear(a *Amount)                   { a.cents = 0 }
func FromCents(n int64) Amount          { return Amount{amount{n}} }
func Parse(s string) (*Amount, error)   { return nil, nil }
func Total(decimal.Decimal) (int, bool) { return 0, true }

type Plain struct{ N int }

func (p Plain) Double() int { return p.N * 2 }

type ZeroFails struct{}

func (ZeroFails) MarshalText() ([]byte, error) { return nil, fmt.Errorf("unset") }
func (*ZeroFails) UnmarshalText([]byte) error  { return nil }

type OnlyOut struct{}

func (OnlyOut) MarshalJSON() ([]byte, error) { return []byte(`1`), nil }

type hidden struct{ Amount }

type Iface interface{ json.Marshaler }

func TestNewAcceptsDeclaration(t *testing.T) {
	declared := workflowtype.New[Amount](
		workflowtype.Methods{"Add": Amount.Add},
		workflowtype.Funcs{"FromCents": FromCents, "Parse": Parse, "Total": Total},
	)
	if want := "github.com/donutnomad/tenuto/sdk/workflowtype_test.Amount"; declared.ID() != want {
		t.Fatalf("ID = %q, want %q", declared.ID(), want)
	}
}

func TestNewRejects(t *testing.T) {
	add := workflowtype.Methods{"Add": Amount.Add}
	for name, test := range map[string]struct {
		declare func()
		want    string
	}{
		"unexported":       {func() { workflowtype.New[hidden](nil, nil) }, "exported"},
		"interface":        {func() { workflowtype.New[Iface](nil, nil) }, "non-interface"},
		"pointer":          {func() { workflowtype.New[*Amount](nil, nil) }, "named"},
		"time":             {func() { workflowtype.New[time.Time](nil, nil) }, "built in"},
		"decimal":          {func() { workflowtype.New[decimal.Decimal](nil, nil) }, "built in"},
		"plain struct":     {func() { workflowtype.New[Plain](nil, nil) }, "needs no declaration"},
		"no decoder":       {func() { workflowtype.New[OnlyOut](nil, nil) }, "encoding and decoding"},
		"zero":             {func() { workflowtype.New[ZeroFails](nil, nil) }, "zero value"},
		"missing method":   {func() { workflowtype.New[Amount](workflowtype.Methods{"Sub": Amount.Add}, nil) }, "no method Sub"},
		"pointer receiver": {func() { workflowtype.New[Amount](workflowtype.Methods{"Reset": (*Amount).Reset}, nil) }, "value receiver"},
		"wrong expression": {func() { workflowtype.New[Amount](workflowtype.Methods{"Add": Amount.Sum}, nil) }, "method expression"},
		"closure": {func() {
			workflowtype.New[Amount](workflowtype.Methods{"Add": func(a, b Amount) Amount { return a }}, nil)
		}, "method expression"},
		"renamed func":    {func() { workflowtype.New[Amount](add, workflowtype.Funcs{"Other": FromCents}) }, "exported function"},
		"variadic":        {func() { workflowtype.New[Amount](workflowtype.Methods{"Sum": Amount.Sum}, nil) }, "variadic"},
		"float":           {func() { workflowtype.New[Amount](workflowtype.Methods{"Float": Amount.Float}, nil) }, "float64 is not allowed"},
		"no result":       {func() { workflowtype.New[Amount](nil, workflowtype.Funcs{"Clear": Clear}) }, "no result"},
		"decimal pointer": {func() { workflowtype.New[Amount](workflowtype.Methods{"Exact": Amount.Exact}, nil) }, "by value"},
		"time param":      {func() { workflowtype.New[Amount](workflowtype.Methods{"Wait": Amount.Wait}, nil) }, "cannot be used"},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if got := fmt.Sprint(recover()); !strings.Contains(got, test.want) {
					t.Fatalf("panic = %s, want %q", got, test.want)
				}
			}()
			test.declare()
		})
	}
}
