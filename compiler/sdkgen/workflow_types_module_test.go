package sdkgen_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
)

// moduleTree 在临时目录写出若干独立模块。依赖与 replace 照抄本仓库的 go.mod，离线即可构建。
func moduleTree(t *testing.T, files map[string]string, modules map[string][]string) string {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	repository, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	mod, err := os.ReadFile(filepath.Join(repository, "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	sum, err := os.ReadFile(filepath.Join(repository, "go.sum"))
	if err != nil {
		t.Fatal(err)
	}
	_, requirements, _ := strings.Cut(string(mod), "\n")
	for dir, extra := range modules {
		files[dir+"/go.mod"] = "module example.com/" + filepath.Base(dir) + "\n" + requirements +
			"\nrequire github.com/donutnomad/tenuto v0.0.0\nreplace github.com/donutnomad/tenuto => " + repository + "\n" + strings.Join(extra, "\n") + "\n"
		files[dir+"/go.sum"] = string(sum)
	}
	for name, content := range files {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func externalMoney(add string) map[string]string {
	return map[string]string{
		"money/go.mod": "module example.com/money\n\ngo 1.23\n",
		"money/money.go": `package money

type Amount struct{ units string }

func (a Amount) MarshalJSON() ([]byte, error)  { return []byte("1" + a.units), nil }
func (a *Amount) UnmarshalJSON(d []byte) error { a.units = string(d[1:]); return nil }
` + add + `
`,
	}
}

const requireMoney = "require example.com/money v0.0.0\nreplace example.com/money => ../money"

const externalFlow = `package flows

import (
	"example.com/money"

	"github.com/donutnomad/tenuto/sdk/workflow"
)

// @Workflow(type="t.money")
func Money(ctx workflow.Context, in money.Amount) (map[string]any, error) {
	return map[string]any{"n": in.Add(in)}, nil
}
`

// 声明包在自己的模块里：它引用 internal 包，依赖在 init 里打印，环境里带着交叉编译的 GOOS。
func TestDeclarationInItsOwnModule(t *testing.T) {
	files := externalMoney("func (a Amount) Add(b Amount) Amount { return Amount{a.units + b.units} }")
	files["server/internal/noisy/noisy.go"] = "package noisy\n\nimport \"fmt\"\n\nfunc init() { fmt.Println(\"noise\") }\n"
	files["server/types/types.go"] = `package types

import (
	"example.com/money"
	_ "example.com/server/internal/noisy"
)

// @WorkflowType(methods="Add")
type Amount = money.Amount
`
	files["biz/flows/flow.go"] = externalFlow
	root := moduleTree(t, files, map[string][]string{"server": {requireMoney}, "biz": {requireMoney}})
	t.Setenv("GOWORK", "off")
	t.Setenv("GOOS", "js")
	t.Setenv("GOARCH", "wasm")
	declared, err := sdkgen.LoadTypes([]string{filepath.Join(root, "server/types")})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOOS", "")
	t.Setenv("GOARCH", "")
	if _, err := os.Stat(filepath.Join(root, "server/types/wl_gen.go")); err == nil {
		t.Fatal("-types wrote into the declaration package")
	}
	result := generateFlows(t, filepath.Join(root, "biz/flows"), declared, "")
	want := []string{"example.com/money.Amount", "example.com/money.Amount.Add(example.com/money.Amount) example.com/money.Amount"}
	if got := result.Workflows[0].Program.Bound; strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("Bound = %q, want %q", got, want)
	}

	// 声明包的 wl_gen.go 写出来之后能编译。
	plan, err := sdkgen.Scan(filepath.Join(root, "server/types"))
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Bridges) != 1 || len(plan.Specs) != 0 {
		t.Fatalf("plan = %+v", plan)
	}
	if err := os.WriteFile(plan.Bridges[0].Path, plan.Bridges[0].Content, 0o644); err != nil {
		t.Fatal(err)
	}
	vet := exec.Command("go", "vet", "./types")
	vet.Dir = filepath.Join(root, "server")
	if out, err := vet.CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s\n%s", err, out, plan.Bridges[0].Content)
	}

	// vendor 与 go.work。
	for _, args := range [][]string{{"mod", "vendor"}} {
		command := exec.Command("go", args...)
		command.Dir = filepath.Join(root, "server")
		if out, err := command.CombinedOutput(); err != nil {
			t.Fatalf("go %v: %v\n%s", args, err, out)
		}
	}
	if _, err := sdkgen.LoadTypes([]string{filepath.Join(root, "server/types")}); err != nil {
		t.Fatalf("vendor: %v", err)
	}
	if err := os.RemoveAll(filepath.Join(root, "server/vendor")); err != nil {
		t.Fatal(err)
	}
	work := filepath.Join(root, "go.work")
	mod, err := os.ReadFile(filepath.Join(root, "server/go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	_, version, _ := strings.Cut(string(mod), "\ngo ")
	version, _, _ = strings.Cut(version, "\n")
	if err := os.WriteFile(work, []byte("go "+version+"\n\nuse ./server\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOWORK", work)
	if _, err := sdkgen.LoadTypes([]string{filepath.Join(root, "server/types")}); err != nil {
		t.Fatalf("go.work: %v", err)
	}
}

func generateFlows(t *testing.T, dir string, declared *sdkgen.DeclaredTypes, refused string) sdkgen.PackageResult {
	t.Helper()
	plan, err := sdkgen.Scan(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, bridge := range plan.Bridges {
		if err := os.WriteFile(bridge.Path, bridge.Content, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	plan.Lang, plan.Types = "wflang/v2", declared
	result, err := sdkgen.Generate(plan)
	if refused != "" {
		if err == nil || !strings.Contains(err.Error(), refused) {
			t.Fatalf("err = %v, want %q", err, refused)
		}
		return result
	}
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func TestDeclaredSignatureMismatchAndMissingTypes(t *testing.T) {
	files := externalMoney("func (a Amount) Add(b Amount) Amount { return Amount{a.units + b.units} }")
	// 业务模块用的 money 里 Add 多返回一个 error。
	for name, content := range externalMoney("func (a Amount) Add(b Amount) (Amount, error) { return a, nil }") {
		files["newer/"+name] = content
	}
	files["server/types/types.go"] = "package types\n\nimport \"example.com/money\"\n\n// @WorkflowType(methods=\"Add\")\ntype Amount = money.Amount\n"
	files["biz/flows/flow.go"] = strings.Replace(externalFlow, "return map[string]any{\"n\": in.Add(in)}, nil", "n, err := in.Add(in)\n\treturn map[string]any{\"n\": n}, err", 1)
	files["plain/flows/flow.go"] = externalFlow
	root := moduleTree(t, files, map[string][]string{
		"server": {requireMoney},
		"biz":    {"require example.com/money v0.0.0\nreplace example.com/money => ../newer/money"},
		"plain":  {requireMoney},
	})
	t.Setenv("GOWORK", "off")
	declared, err := sdkgen.LoadTypes([]string{filepath.Join(root, "server/types")})
	if err != nil {
		t.Fatal(err)
	}
	generateFlows(t, filepath.Join(root, "biz/flows"), declared, "签名不一致")
	generateFlows(t, filepath.Join(root, "plain/flows"), nil, "@WorkflowType")
}
