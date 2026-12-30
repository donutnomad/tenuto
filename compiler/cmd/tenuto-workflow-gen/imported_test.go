package main

import (
	"os"
	"path/filepath"
	"testing"
)

// 生成一个包时会顺带写出它引用的契约包的 wl_gen.go：内容与那个包自己生成的相同，只用到它的 Activity 时，它的
// 子 Workflow 桥与 Workflow 变量也都在。
func TestGenerateKeepsImportedPackage(t *testing.T) {
	t.Parallel()
	dir := multiPackage(t)
	imported := filepath.Join(dir, "stock")
	if err := os.Mkdir(imported, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(imported, "stock.go"), `package stock

import (
	"context"
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type Item struct{ ID string }

// @Activity(type="stock.reserve")
func Reserve(_ context.Context, in Item) (Item, error) { return in, nil }

// @Workflow(type="stock.refill")
func Refill(ctx workflow.Context, in Item) (Item, error) {
	return CallReserve(ctx, in, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
}
`)
	writeFile(t, filepath.Join(dir, "create.go"), `package multi

import (
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen/testdata/`+filepath.Base(dir)+`/stock"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// @Workflow(type="multi.create")
func Create(ctx workflow.Context, in stock.Item) (stock.Item, error) {
	return stock.CallReserve(ctx, in, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
}
`)
	if out, err := generate(t, generateOptions{}, imported); err != nil {
		t.Fatalf("generate: %v\n%s", err, out)
	}
	generated := filepath.Join(imported, "wl_gen.go")
	want, err := os.ReadFile(generated)
	if err != nil {
		t.Fatal(err)
	}
	if out, err := generate(t, generateOptions{}, dir); err != nil {
		t.Fatalf("generate: %v\n%s", err, out)
	}
	if got, err := os.ReadFile(generated); err != nil || string(got) != string(want) {
		t.Fatalf("引用方生成之后，%s 变成（err = %v）:\n%s\nwant:\n%s", generated, err, got, want)
	}
}
