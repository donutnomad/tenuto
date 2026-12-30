package workflowtype_test

import (
	"math/big"
	"strings"
	"testing"

	"github.com/donutnomad/wlang/registry"

	"github.com/donutnomad/tenuto/sdk/workflowtype"
)

type Rate struct{ Amount }

func (r Rate) Of(a Amount) Amount { return a }

// 声明类型与内置类型在同一个包时合并绑定；一个包只能绑定一次，分开绑定会让全部 v3 Program 出错。
func TestSetBindsPackageSharedWithBuiltin(t *testing.T) {
	rat := workflowtype.New[big.Rat](nil, workflowtype.Funcs{"NewRat": big.NewRat, "NewInt": big.NewInt})
	set, err := workflowtype.NewSet(rat)
	if err != nil {
		t.Fatal(err)
	}
	if err := set.Bind(registry.New()); err != nil {
		t.Fatal(err)
	}
}

func TestNewSetRejects(t *testing.T) {
	amount := workflowtype.New[Amount](workflowtype.Methods{"Add": Amount.Add}, nil)
	rate := workflowtype.New[Rate](workflowtype.Methods{"Of": Rate.Of}, nil)
	if _, err := workflowtype.NewSet(amount, amount); err == nil || !strings.Contains(err.Error(), "twice") {
		t.Fatalf("duplicate: %v", err)
	}
	if _, err := workflowtype.NewSet(rate); err == nil || !strings.Contains(err.Error(), "not declared") {
		t.Fatalf("missing reference: %v", err)
	}
	if _, err := workflowtype.NewSet(workflowtype.Type{}); err == nil {
		t.Fatal("zero Type accepted")
	}
	set, err := workflowtype.NewSet(rate, amount)
	if err != nil {
		t.Fatal(err)
	}
	if err := set.Bind(registry.New()); err != nil {
		t.Fatal(err)
	}
}
