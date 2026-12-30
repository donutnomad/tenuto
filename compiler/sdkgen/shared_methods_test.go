package sdkgen_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/program"
)

// ============================================
// Workflow 调用同一模块里其他包的方法，以及本包指针接收者的方法
// ============================================
// 测试策略:
// - Happy Path: 同一份 Go 代码原生执行与经解释器执行结果相同（链式、跨行、匿名接收者与参数、指针实参、具名基本类型、
//   常量接收者、值复制、求值顺序、defer）
// - Happy Path: 指针接收者的方法改动 rec 本身：本包与其他包、字段、指针变量、闭包、递归、defer、range 变量、多返回值
// - Happy Path: 指针来自返回值、字段、slice 与 map 时，改动作用到同一个值
// - Happy Path: 方法等待期间其他协程读写同一个接收者
// - Happy Path: 调用方没有导入接收者的包；方法里调用未导出方法、其他包函数与首次生成时还没有的桥
// - Edge Case: 只靠类型信息找到的方法也在 WatchFiles 里
// - Edge Case: 与函数改名后重名；同名候选不影响产物，候选包的类型错误不影响生成
// - Error Cases: 每种不支持的写法报 file:line 与替代写法

var methodRecords = map[string]string{
	"rec/rec.go": `package rec

import "strings"

type Status string

const Active Status = "active"

func (s Status) Done() bool { return s == "done" }

func (s Status) Join(other Status) string { return string(s) + "+" + string(other) }

type Inner struct{ N int }

type Record struct {
	State, TxHash string
	Inner         Inner
	Count         int
}

type Holder struct{ Record *Record }

func New() Record { return Record{State: "new", Inner: Inner{N: 1}} }

func Hold() Holder {
	return Holder{Record: newPointer()}
}

func newPointer() *Record {
	return &Record{State: "new", Inner: Inner{N: 1}}
}

func (r Record) Released(txHash, target string) Record {
	r.State = "released"
	r.TxHash = txHash + target + r.suffix()
	r.Inner.N += 10
	r.Count++
	return r
}

func (r Record) suffix() string { return "!" }

func (r Record) Self() Record { return r }

func (Record) Kind() string { return "rec" }

func (_ Record) Pad(string, int) string { return "pad" }

func (r Record) Named(string) string { return r.State }

func (r Record) Text(parts ...string) string { return r.State }

func (r Record) Upper() (string, int) { return strings.ToUpper(r.State), r.Count }

type Counter struct {
	N    int
	Tags []string
}

func NewCounter() *Counter { return &Counter{N: 1} }

func (c *Counter) Add(n int) { c.N += n }

type Ledger struct {
	Name  string
	Total Counter
	Best  *Counter
	Seen  map[string]int
}

func (l *Ledger) Post(name string, n int) {
	l.Name = name
	l.Total.Add(n)
	l.mark(name)
}

func (l *Ledger) mark(name string) {
	tags := l.Total.Tags
	tags = append(tags, name)
	l.Total.Tags = tags
	l.Seen = map[string]int{name: l.Total.N}
}

func (l *Ledger) Take() (int, error) {
	l.Total.N--
	return l.Total.N, nil
}

func (l *Ledger) Down(n int) int {
	if n == 0 {
		return l.Total.N
	}
	l.Total.Add(1)
	return l.Down(n - 1)
}

func (l Ledger) Label() string { return l.Name + "#" }

func (l *Ledger) Relabel() string {
	l.Name = l.Label() + "r"
	return l.Label()
}

func (*Ledger) Kind() string { return "ledger" }

func (l *Ledger) Same() *Ledger { return l }

func (l *Ledger) Sum() *Counter { return &l.Total }

func (l *Ledger) Swap(other *Ledger) { l.Name, other.Name = other.Name, l.Name }
`,
}

// pointerBody 是 methodBody 的指针接收者部分：own 是本包的类型，其余来自 rec。
const pointerBody = `package flows

import (
	"strconv"
	"strings"

	"IMPORTBASE/rec"
)

type own struct {
	State string
	Inner rec.Ledger
}

func (o *own) released(state string) {
	o.State = state
	o.Inner.Post(o.text(), len(state))
}

func (o own) text() string { return o.State + "." }

func (o *own) both(state string) string {
	o.released(state)
	return o.text() + o.Inner.Label()
}

func pointers() string {
	out := ""
	show := func(l rec.Ledger) {
		out += l.Name + ":" + strconv.Itoa(l.Total.N) + ":" + strings.Join(l.Total.Tags, "+") + ":" + strconv.Itoa(l.Seen[l.Name]) + ";"
	}

	l := rec.Ledger{Name: "new"}
	before := l
	l.Post("a", 1)
	show(l)
	show(before)
	(l.Post)(
		"b", 2,
	)
	show(l)
	l.Total.Add(10)
	show(l)

	p := l.Same()
	p.Post("p", 1)
	p.Total.Add(1)
	p.Same().Post("same", 1)
	show(l)
	out += p.Label() + l.Kind() + l.Relabel()

	post := func(ok bool) {
		if ok {
			l.Post("closure", 100)
		}
	}
	post(true)
	post(false)
	show(l)

	n, err := l.Take()
	out += strconv.Itoa(n) + strconv.FormatBool(err == nil) + strconv.Itoa(l.Down(3)) + ";"
	for _, item := range []rec.Ledger{before, l} {
		item.Post("item", 1)
		show(item)
	}
	show(l)
	func() {
		defer l.Post("deferred", 1)
		l.Post("now", 1)
		show(l)
	}()
	show(l)

	l.Best = rec.NewCounter()
	l.Best.Add(4)
	best := l.Best
	best.Add(1)
	copied := l
	copied.Best.Add(10)
	list := []*rec.Counter{best}
	list[0].Add(100)
	for _, item := range list {
		item.Add(1000)
	}
	byName := map[string]*rec.Counter{"best": best}
	byName["best"].Add(10000)
	l.Sum().Add(7)
	out += strconv.Itoa(l.Best.N) + "/" + strconv.Itoa(best.N) + "/" + strconv.Itoa(l.Total.N) + ";"
	other := rec.Ledger{Name: "other"}
	l.Swap(&other)
	l.Swap(&l)
	out += l.Name + other.Name + ";"

	// 实参在方法改动接收者之前求值。
	l.Post(l.Name+"!", l.Total.N)
	show(l)

	o := own{State: "zero"}
	out += o.text()
	o.released("one")
	out += o.both("two") + o.text()
	show(o.Inner)
	o.Inner.Total.Add(5)
	show(o.Inner)
	return out
}
`

// methodBody 是 flows 包里的普通函数：原生执行一遍，再经 Workflow 执行一遍。
const methodBody = `package flows

import (
	"strconv"

	"IMPORTBASE/rec"
)

func Compute() string {
	r := rec.New()
	out := ""
	add := func(s string) { out += s + ";" }

	a := r.Released("h", "t").Self().Released(
		"h2", "t2",
	)
	add(a.State + a.TxHash + strconv.Itoa(a.Inner.N) + strconv.Itoa(a.Count))
	add("orig:" + r.State + r.TxHash + strconv.Itoa(r.Inner.N) + strconv.Itoa(r.Count))

	b := r.
		Released("h3", "t3")
	add(b.TxHash)
	c := r.
		Self(
		)
	add(c.State)
	add((r.Kind)())
	add(r.Pad("x", 1) + r.Named("y"))
	inner := r.Released("in", "ner")
	nested := r.Released(inner.Self().Named(r.Kind()), r.Kind())
	add(nested.TxHash)

	h := rec.Hold()
	p := h.Record.Released("p", "q")
	add(p.TxHash + h.Record.State + strconv.Itoa(h.Record.Inner.N))

	// 接收者在调用时复制一次，之后的赋值不影响已经 defer 的调用。
	func() {
		v := r
		defer add(v.Named("deferred"))
		v.State = "changed"
		add(v.Named("now"))
	}()

	rs := []rec.Record{r.Released("s", "0"), r}
	for _, item := range rs {
		add(item.Self().Named("item"))
	}
	byName := map[string]rec.Record{"k": r}
	fromMap := byName["k"].Released("m", "n")
	add(fromMap.TxHash)

	upper, count := rs[0].Upper()
	add(upper + strconv.Itoa(count))

	// 接收者与实参各求值一次，从左到右。
	trail := ""
	receiver := func() rec.Record {
		trail += "r"
		return r
	}
	arg := func(v string) string {
		trail += v
		return v
	}
	once := receiver().Released(arg("1"), arg("2"))
	add(once.TxHash + trail)

	var s rec.Status = "done"
	add(strconv.FormatBool(s.Done()))
	add(strconv.FormatBool(rec.Active.Done()))
	add(rec.Active.Join(s))
	add(rec.Status("x").Join(rec.Active))
	return out + pointers()
}
`

func goAndWorkflowFiles() map[string]string {
	files := map[string]string{
		"flows/workflow.go": flowEntry("", "\treturn map[string]any{\"out\": Compute()}, nil\n"),
		"flows/compute.go":  methodBody,
		"flows/pointers.go": pointerBody,
	}
	for name, content := range methodRecords {
		files[name] = content
	}
	return files
}

// nativeOutput 原生执行 fixture 里的 flows.Compute。
func nativeOutput(t *testing.T) string {
	t.Helper()
	files := goAndWorkflowFiles()
	delete(files, "flows/workflow.go")
	files["native/main.go"] = `package main

import (
	"fmt"

	"IMPORTBASE/flows"
)

func main() { fmt.Print(flows.Compute()) }
`
	dir := sharedFixture(t, files)
	cmd := exec.Command("go", "run", "./native")
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			t.Fatalf("native: %v\n%s", err, exit.Stderr)
		}
		t.Fatalf("native: %v", err)
	}
	return string(out)
}

func TestSharedMethodsMatchNativeGo(t *testing.T) {
	t.Parallel()
	want, err := json.Marshal(nativeOutput(t))
	if err != nil {
		t.Fatal(err)
	}
	executeSharedResult(t, goAndWorkflowFiles(), func(t *testing.T, dir string, result sdkgen.PackageResult) {
		again, err := generateShared(t, dir, "")
		if err != nil {
			t.Fatal(err)
		}
		first, err := generateShared(t, dir, "")
		if err != nil {
			t.Fatal(err)
		}
		if string(mustMarshal(t, again.Workflow)) != string(mustMarshal(t, first.Workflow)) {
			t.Fatal("generating twice gives different workflows")
		}
	}, `{"out":`+string(want)+`}`)
}

// 接收者的包只有另一个包导入；方法调用未导出方法、同包与其他包的桥、其他包的函数和另一个方法。首次生成时没有任何
// wl_gen.go。
func TestSharedMethodsFromUnimportedPackage(t *testing.T) {
	t.Parallel()
	executeShared(t, map[string]string{
		"flows/workflow.go": flowEntry("\t\"IMPORTBASE/lib\"\n", `	r := lib.New()
	r, err := r.Run(ctx, "go")
	if err != nil {
		return nil, err
	}
	return map[string]any{"note": r.Note}, nil
`),
		"lib/lib.go": `package lib

import "IMPORTBASE/model"

func New() model.Record { return model.Record{Note: "n"} }
`,
		"model/model.go": flowFile("model", "\t\"IMPORTBASE/contract\"\n\t\"IMPORTBASE/own\"\n", `
type Record struct{ Note string }

func (r Record) Run(ctx workflow.Context, note string) (Record, error) {
	out, err := contract.CallNotify(ctx, contract.In{Note: r.prefix(note)}, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
	if err != nil {
		return r, err
	}
	r.Note = own.Tag{V: out.Note}.Wrap(ctx)
	return r, nil
}

func (r Record) prefix(s string) string { return r.Note + ":" + s }
`),
		"own/own.go": flowFile("own", "", `
type In struct{ V string }

type Tag struct{ V string }

// @RemoteActivity(type="t.own",queue="q")
type OwnContract func(context.Context, In) (In, error)

func (t Tag) Wrap(ctx workflow.Context) string {
	out, err := CallOwn(ctx, In{V: t.V}, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
	if err != nil {
		return err.Error()
	}
	return "[" + t.V + "," + out.V + "]"
}
`),
		"own/context.go": "package own\n\nimport \"context\"\n\nvar _ context.Context\n",
	}, `{"note":"n:go"}`, `ScheduleActivity t.own`, `"note":"[t.notify-done,`)
}

// 函数 Record_Released 与方法 Record.Released 改名后不重名；错误信息还原成原名。
func TestSharedMethodNameClash(t *testing.T) {
	t.Parallel()
	executeShared(t, map[string]string{
		"flows/workflow.go": flowEntry("\t\"IMPORTBASE/lib\"\n", `	r := lib.Record{}
	return map[string]any{"a": r.Released(), "b": lib.Record_Released()}, nil
`),
		"lib/lib.go": `package lib

type Record struct{}

func (Record) Released() string { return "method" }

func Record_Released() string { return "func" }
`,
	}, `"a":"method"`, `"b":"func"`)
}

// 方法里等待时，其他协程看到已经改过的字段，方法醒来后也看到它们的改动；Activity 桥在方法里照常调度。
func TestPointerMethodsAcrossWaits(t *testing.T) {
	t.Parallel()
	const methods = `
type Record struct{ State string }

func (r *Record) Settle(ctx workflow.Context) error {
	r.State = "settling"
	out, err := contract.CallNotify(ctx, contract.In{Note: r.State}, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
	if err != nil {
		return err
	}
	r.State += "+" + out.Note
	return nil
}
`
	body := func(typeName string) string {
		return `	rec := ` + typeName + `{}
	seen := ""
	workflow.Go(ctx, func(ctx workflow.Context) {
		seen = rec.State
		rec.State = "other"
	})
	if err := rec.Settle(ctx); err != nil {
		return nil, err
	}
	return map[string]any{"seen": seen, "state": rec.State}, nil
`
	}
	const contractImport = "\t\"IMPORTBASE/contract\"\n"
	for name, files := range map[string]map[string]string{
		"own package":   {"flows/workflow.go": flowEntry("", body("Record")), "flows/record.go": flowFile("flows", contractImport, methods)},
		"other package": {"flows/workflow.go": flowEntry("\t\"IMPORTBASE/lib\"\n", body("lib.Record")), "lib/lib.go": flowFile("lib", contractImport, methods)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			executeShared(t, files, `ScheduleActivity t.notify`, `"seen":"settling"`, `"state":"other+t.notify-done"`)
		})
	}
}

// 只按方法名找到的包不改变产物，它们的类型错误也不影响生成。
func TestSharedMethodCandidatesAreHarmless(t *testing.T) {
	t.Parallel()
	for _, lang := range []string{program.WLangLanguageV1, program.WLangLanguageV2} {
		t.Run(lang, func(t *testing.T) {
			files := map[string]string{
				"flows/workflow.go": flowEntry("\t\"IMPORTBASE/contract\"\n\t\"IMPORTBASE/lib\"\n", `	var out contract.Out
	err := workflow.ExecuteActivity(ctx, "t.direct", contract.In{}, workflow.ActivityOptions{StartToCloseTimeout: time.Second}).Get(ctx, &out)
	return map[string]any{"a": lib.Name(), "note": out.Note}, err
`),
				"lib/lib.go": "package lib\n\nfunc Name() string { return \"lib\" }\n",
				// 可达的文件不导入 other，它只在依赖里。
				"lib/dep.go":   "package lib\n\nimport \"IMPORTBASE/other\"\n\nvar _ other.T\n",
				"other/get.go": "package other\n\ntype T struct{}\n",
			}
			dir := sharedFixture(t, files)
			want, err := generateShared(t, dir, lang)
			if err != nil {
				t.Fatal(err)
			}
			// 与 Future.Get 同名同参数个数，注解写错且类型检查通不过。
			get := flowFile("other", "\t\"IMPORTBASE/broken\"\n", "\ntype T struct{}\n\nfunc (T) Get(ctx workflow.Context, b any) int { broken.F(); return \"\" }\n\n// @Activity(bogus=\"x\")\nfunc Bad() {}\n")
			writeFixture(t, dir, "other/get.go", get)
			writeFixture(t, dir, "broken/broken.go", "package broken\n\nfunc F() {}\n")
			got, err := generateShared(t, dir, lang)
			if err != nil {
				t.Fatal(err)
			}
			if string(mustMarshal(t, got.Workflow)) != string(mustMarshal(t, want.Workflow)) {
				t.Fatal("an unused method changes the workflow")
			}
			plan, err := sdkgen.Scan(filepath.Join(dir, "flows"))
			if err != nil {
				t.Fatal(err)
			}
			if !slices.ContainsFunc(plan.WatchFiles, func(file string) bool { return strings.HasSuffix(file, "/other/get.go") }) {
				t.Fatalf("WatchFiles %v lacks the candidate", plan.WatchFiles)
			}
		})
	}
}

// 分支、闭包、递归、多返回值、切片与 map 元素上的调用，指针形参与字段上的调用。
func TestSharedMethodsInExpressions(t *testing.T) {
	t.Parallel()
	executeShared(t, map[string]string{
		"flows/workflow.go": flowEntry("\t\"IMPORTBASE/base\"\n\t\"IMPORTBASE/lib\"\n", `	rec := lib.Rec{State: lib.Pending(), Money: base.Money{N: 3}}
	apply := func(r lib.Rec) lib.Rec { return r.With("c") }
	approved := true
	if approved {
		rec = rec.With("a")
	} else {
		rec = rec.With("b").With("b")
	}
	next := apply(rec)
	sum, err := next.Sum([]int{1, 2})
	if err != nil {
		return nil, err
	}
	list, byKey := []lib.Rec{rec, next}, map[string]lib.Rec{"k": next}
	total := 0
	for i := 0; i < list[1].Count(); i++ {
		total += list[i].Count() + byKey["k"].Count()
	}
	wallet := Wallet{Money: base.Money{N: 7}}
	return map[string]any{"n": count(&rec), "s": string(next.State), "sum": sum, "t": total, "f": rec.Fact(5),
		"x": rec.Money.Times(rec.Money.Times(2)), "d": lib.Done.Next().Is("pending"), "w": wallet.Money.Times(2)}, nil
`) + `
type Wallet struct{ Money base.Money }

func count(r *lib.Rec) int { return r.Count() }
`,
		"lib/lib.go": `package lib

import "IMPORTBASE/base"

type Status string

const pending Status = "pending"

const Done Status = "done"

func (s Status) Is(other Status) bool { return s == other }

func (s Status) Next() Status {
	if s.Is(pending) {
		return Done
	}
	return pending
}

func Pending() Status { return pending.Next().Next() }

type Rec struct {
	State Status
	Tags  []string
	Money base.Money
}

func (lib Rec) With(tag string) Rec {
	tags := []string{}
	for _, t := range lib.Tags {
		tags = append(tags, t)
	}
	tags = append(tags, tag)
	lib.Tags, lib.State = tags, lib.State.Next()
	return lib
}

func (r Rec) Count() int { return len(r.Tags) }

func (r Rec) Sum(xs []int) (total int, err error) {
	for _, x := range xs {
		total += r.Money.Times(x)
	}
	return
}

func (r Rec) Fact(n int) int {
	if n <= 1 {
		return 1
	}
	return n * r.Fact(n-1)
}
`,
		"base/base.go": "package base\n\ntype Money struct{ N int }\n\nfunc (m Money) Times(x int) int { return m.N * x }\n",
	}, `{"d":true,"f":120,"n":1,"s":"pending","sum":9,"t":7,"w":14,"x":18}`)
}

// 用到的方法所在文件导入的契约包注解有错时，报出这个注解的位置。
func TestSharedMethodReportsBrokenContract(t *testing.T) {
	t.Parallel()
	_, err := generateShared(t, sharedFixture(t, map[string]string{
		"flows/workflow.go": flowEntry("\t\"IMPORTBASE/lib\"\n", "\tstep := lib.Step{}\n\treturn step.Run(ctx, in)\n"),
		"lib/lib.go": `package lib

import (
	"IMPORTBASE/extra"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type Step struct{}

func (Step) Run(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	_, err := extra.CallDirect(ctx, extra.In{})
	return in, err
}
`,
		"extra/extra.go": "package extra\n\nimport \"context\"\n\ntype In struct{ N int }\n\n// @Activity(bogus=\"x\")\nfunc Direct(_ context.Context, in In) (In, error) { return in, nil }\n",
	}), "")
	if err == nil || !strings.Contains(err.Error(), "extra.go:7") || !strings.Contains(err.Error(), "bogus") {
		t.Fatalf("error = %v", err)
	}
}

// 同名方法的文件导入的契约包：声明了同一个 type 的方法 Activity 时产物不变，注解有错时照常生成。
func TestSharedMethodCandidateImportsAreHarmless(t *testing.T) {
	t.Parallel()
	dir := sharedFixture(t, map[string]string{
		"flows/workflow.go": flowEntry("\t\"IMPORTBASE/lib\"\n", `	out := map[string]any{}
	err := workflow.ExecuteActivity(ctx, "t.direct", in, workflow.ActivityOptions{StartToCloseTimeout: time.Second}).Get(ctx, &out)
	return map[string]any{"a": lib.Name(), "out": out}, err
`),
		"lib/lib.go":     "package lib\n\nfunc Name() string { return \"lib\" }\n",
		"lib/dep.go":     "package lib\n\nimport \"IMPORTBASE/other\"\n\nvar _ other.T\n",
		"other/get.go":   "package other\n\ntype T struct{}\n",
		"extra/extra.go": "package extra\n",
	})
	want, err := generateShared(t, dir, "")
	if err != nil {
		t.Fatal(err)
	}
	writeFixture(t, dir, "other/get.go", flowFile("other", "\t\"IMPORTBASE/extra\"\n", "\ntype T struct{}\n\nfunc (T) Get(ctx workflow.Context, b any) extra.In { return extra.In{} }\n"))
	const activity = "package extra\n\nimport \"context\"\n\ntype In struct{ N int }\n\ntype Service struct{}\n\n// @Activity(%s)\nfunc (*Service) Direct(_ context.Context, in In) (In, error) { return in, nil }\n"
	for name, annotation := range map[string]string{"same type": `type="t.direct"`, "broken annotation": `bogus="x"`} {
		writeFixture(t, dir, "extra/extra.go", fmt.Sprintf(activity, annotation))
		got, err := generateShared(t, dir, "")
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if string(mustMarshal(t, got.Workflow)) != string(mustMarshal(t, want.Workflow)) {
			t.Fatalf("%s: an unused method changes the workflow: %+v", name, got.Workflow.Activities)
		}
	}
}

func writeFixture(t *testing.T, dir, name, content string) {
	t.Helper()
	moduleRoot, modulePath := moduleRootAndPath(t)
	content = strings.ReplaceAll(content, "IMPORTBASE", modulePath+"/"+filepath.ToSlash(mustRel(t, moduleRoot, dir)))
	path := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// 本包指针接收者的方法：不支持的写法与方法体里的错误都报原文件的位置，不露出搬动后的名字。
func TestOwnPointerMethodRejections(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, body string
		want       []string
	}{
		{"slice element", "rs := []Rec{{}}; rs[0].Mark(\"a\"); return 0, nil", []string{"flows/workflow.go:9", "flows.Rec.Mark", "slice 元素"}},
		{"non-struct", "c := Count(1); c.Up(); return int(c), nil", []string{"flows/workflow.go:9", "pointer receiver"}},
		{"body", "r := Rec{}; r.Push(\"a\"); return len(r.Tags), nil", []string{"flows/rec.go:7", "append is only supported as the statement"}},
		{"value method on pointer body", "r := Rec{}; r.Both(); return 0, nil", []string{"flows/rec.go:11", "strings.Title is not supported"}},
		{"method value", "r := Rec{}; f := r.Mark; f(\"a\"); return 0, nil", []string{"flows/workflow.go:9", "方法 Mark"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := generateShared(t, sharedFixture(t, map[string]string{
				"flows/workflow.go": "package flows\n\nimport (\n\tworkflow \"github.com/donutnomad/tenuto/sdk/workflow\"\n)\n\n// @Workflow(type=\"t.flow\")\nfunc Flow(ctx workflow.Context, in map[string]any) (int, error) {\n\t" + tc.body + "\n}\n",
				"flows/rec.go": `package flows

import "strings"

type Rec struct{ Tags []string }

func (r *Rec) Push(tag string) { r.Tags = append(r.Tags, tag) }

func (r *Rec) Mark(tag string) { r.Tags = []string{tag} }

func (r Rec) title() string { return strings.Title(r.Tags[0]) }

func (r *Rec) Both() string { return r.title() }

type Count int

func (c *Count) Up() { *c++ }
`,
			}), "")
			if err == nil {
				t.Fatal("want generation error")
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error %q does not contain %q", err, want)
				}
			}
			if strings.Contains(err.Error(), "tenuto_shared_") || strings.Contains(err.Error(), "tenutoShared_") {
				t.Fatalf("error leaks generated names: %q", err)
			}
		})
	}
}

// 只有类型信息才找得到的方法，它的源文件也要监听；方法体有错、生成失败时同样如此。
func TestSharedMethodFilesAreWatched(t *testing.T) {
	t.Parallel()
	dir := sharedFixture(t, map[string]string{
		"flows/workflow.go": flowEntry("\t\"IMPORTBASE/lib\"\n", "\tr := lib.New()\n\treturn map[string]any{\"a\": r.Note()}, nil\n"),
		"lib/lib.go":        "package lib\n\nimport \"IMPORTBASE/model\"\n\nfunc New() model.Record { return model.Record{} }\n",
	})
	for name, body := range map[string]string{"broken": "strings.Title(\"n\")", "fixed": "strings.ToUpper(\"n\")"} {
		writeFixture(t, dir, "model/model.go", "package model\n\nimport \"strings\"\n\ntype Record struct{}\n\nfunc (r *Record) Note() string { return "+body+" }\n")
		result, err := generateShared(t, dir, "")
		if (err != nil) != (name == "broken") {
			t.Fatalf("%s: %v", name, err)
		}
		if !slices.ContainsFunc(result.WatchFiles, func(file string) bool { return strings.HasSuffix(file, "/model/model.go") }) {
			t.Fatalf("%s: WatchFiles %v lacks the method", name, result.WatchFiles)
		}
	}
}

func TestSharedMethodRejections(t *testing.T) {
	t.Parallel()
	const lib = `package lib

import (
	"context"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

var _ = workflow.Now

type Money struct{ N int }

func (m Money) Twice() int { return m.N * 2 }

func (m *Money) Add() int { m.N++; return m.N }

type Count int

func (c *Count) Up() { *c++ }

type Box struct{ Money Money }

func (m Money) Sum(xs ...int) int { return len(xs) }

func (m Money) Two(a, b int) int { return a + b }

func Pair() (int, int) { return 1, 2 }

type Namer interface{ Name() string }

func (m Money) Name() string { return "money" }

func AsNamer() Namer { return Money{} }

type Wallet struct{ Money }

type Gen[T any] struct{ V T }

func (g Gen[T]) Value() T { return g.V }

type Service struct{}

type In struct{ V int }

// @Activity(type="t.svc",queue="q")
func (s Service) Do(ctx context.Context, in In) (In, error) { return in, nil }

type secret struct{}

func (secret) Open() int { return 1 }

func Secret() secret { return secret{} }

`
	cases := []struct {
		name string
		// entry 是入口函数体；body 是共用函数 Run 的函数体（非空时入口调用它）。
		entry, body string
		want        []string
	}{
		{"pointer receiver of non-struct", "c := lib.Count(1); c.Up(); return int(c), nil", "", []string{"flows/workflow.go:10", "方法 Up", "只支持结构体", "改成值接收者"}},
		{"pointer receiver on slice element", "ms := []lib.Money{{}}; return ms[0].Add(), nil", "", []string{"flows/workflow.go:10", "lib.Money.Add", "slice 元素", "先取到变量"}},
		{"pointer receiver on element field", "", "bs := []Box{{}}; return bs[0].Money.Add(), nil", []string{"lib.go:", "lib.Money.Add", "slice 元素", "先取到变量"}},
		{"pointer method value", "m := lib.Money{}; f := m.Add; return f(), nil", "", []string{"flows/workflow.go:10", "方法 Add", "闭包"}},
		{"interface", "return len(lib.AsNamer().Name()), nil", "", []string{"flows/workflow.go:10", "方法 Name", "经接口调用"}},
		{"embedded", "w := lib.Wallet{}; return w.Twice(), nil", "", []string{"flows/workflow.go:10", "方法 Twice", "嵌入字段"}},
		{"generic", "g := lib.Gen[int]{V: 1}; return g.Value(), nil", "", []string{"flows/workflow.go:10", "方法 Value", "泛型"}},
		{"variadic", "m := lib.Money{}; return m.Sum(1, 2), nil", "", []string{"lib.go:", "variadic function lib.Money.Sum"}},
		{"multi-value arguments", "m := lib.Money{}; return m.Two(lib.Pair()), nil", "", []string{"flows/workflow.go:10", "lib.Money.Two", "先把结果接到变量"}},
		{"method value", "m := lib.Money{}; f := m.Twice; return f(), nil", "", []string{"flows/workflow.go:10", "方法 Twice", "闭包"}},
		{"unexported method value", "", "m := Money{}; f := m.hidden; return f(), nil", []string{"lib.go:", "方法 hidden", "闭包"}},
		{"method expression", "return lib.Money.Twice(lib.Money{}), nil", "", []string{"flows/workflow.go:10", "方法 Twice", "x.Twice(...)"}},
		{"activity method", "s := lib.Service{}; out, err := s.Do(nil, lib.In{}); return out.V, err", "", []string{"flows/workflow.go:10", "方法 Service.Do 是 @Activity", "lib.CallSvc"}},
		{"unexported receiver type", "return lib.Secret().Open(), nil", "", []string{"lib.go:", "未导出的类型 secret"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			entry, libSource := tc.entry, lib+"func (m Money) hidden() int { return m.N }\n\n"
			if tc.body != "" {
				entry = "return lib.Run(ctx)"
				libSource += "func Run(ctx workflow.Context) (int, error) {\n\t" + tc.body + "\n}\n"
			}
			dir := sharedFixture(t, map[string]string{
				"lib/lib.go": libSource,
				"flows/workflow.go": `package flows

import (
	"IMPORTBASE/lib"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// @Workflow(type="t.flow")
func Flow(ctx workflow.Context, in map[string]any) (int, error) {
	` + entry + `
}
`,
			})
			_, err := generateShared(t, dir, "")
			if err == nil {
				t.Fatal("want generation error")
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error %q does not contain %q", err, want)
				}
			}
			if strings.Contains(err.Error(), "tenuto_shared_") || strings.Contains(err.Error(), "tenutoShared_") {
				t.Fatalf("error leaks generated names: %q", err)
			}
		})
	}
}
