package sdkgen_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
)

// ============================================
// 一个包里的多条 @Workflow
// ============================================
// 测试策略:
// - Happy Path: 两条各自生成、按函数名排序、各自运行；父子 Workflow 在同一个包；另一个包调用其中一条
// - Happy Path: 内容版本只取决于自己用到的代码：加入另一条 Workflow（同一文件或另一文件）及它的类型与契约、
//   改另一条都不变；改共用的同包函数两条都变
// - Happy Path: 直接调用自己按递归的同包函数翻译
// - Edge Case: type 重复、桥名冲突、直接调用另一条 @Workflow（直接或经同包函数）按 file:line 报错
// ============================================

const multiHeader = `package multi

import workflow "github.com/donutnomad/tenuto/sdk/workflow"
`

const multiFirst = `
type In struct {
	N int ` + "`json:\"n\"`" + `
}

type Out struct {
	N int ` + "`json:\"n\"`" + `
}

// @Workflow(type="multi.create")
func Create(ctx workflow.Context, in In) (Out, error) {
	return Out{N: double(in.N)}, nil
}
`

const multiSecond = `
type OtherIn struct {
	Name string ` + "`json:\"name\"`" + `
	N    int    ` + "`json:\"n\"`" + `
}

// @Activity(type="multi.note")
func Note(ctx context.Context, in OtherIn) (OtherIn, error) { return in, nil }

// @Workflow(type="multi.update")
func Update(ctx workflow.Context, in OtherIn) (Out, error) {
	noted, err := CallNote(ctx, in, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
	if err != nil {
		return Out{}, err
	}
	return Out{N: double(noted.N) + len(strings.ToUpper(noted.Name))}, nil
}
`

const multiSecondHeader = `package multi

import (
	"context"
	"strings"
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)
`

const multiHelper = `package multi

func double(n int) int { return n * 2 }
`

// writeMultiPackage 在 testdata 下的临时目录写出 files（相对路径 → 源码）。
func writeMultiPackage(t *testing.T, files map[string]string) string {
	t.Helper()
	dir, err := os.MkdirTemp("testdata", "tmp-multi-")
	if err != nil {
		t.Fatal(err)
	}
	if dir, err = filepath.Abs(dir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	writeSources(t, dir, files)
	return dir
}

func writeSources(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, content := range files {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// configsByType 生成 dir，返回 Workflow Type → 配置的 JSON。
func configsByType(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, workflow := range generateChildFixture(t, dir).Workflows {
		out[workflow.Workflow.Type] = string(mustMarshal(t, workflow.Workflow))
	}
	return out
}

func started(input map[string]any) []historypkg.Event {
	event := historypkg.NewWorkflowStartedEvent(input, "", "", "", "", 0)
	event.ID = 1
	return []historypkg.Event{event}
}

func TestMultipleWorkflowsInOnePackage(t *testing.T) {
	t.Parallel()
	dir := writeMultiPackage(t, map[string]string{
		"z_create.go": multiHeader + multiFirst,
		"a_update.go": multiSecondHeader + multiSecond,
		"helper.go":   multiHelper,
	})
	result := generateChildFixture(t, dir)
	var files []string
	for _, workflow := range result.Workflows {
		files = append(files, workflow.File+"="+workflow.Workflow.Type)
	}
	if got := strings.Join(files, " "); got != "workflow.Create.json=multi.create workflow.Update.json=multi.update" {
		t.Fatalf("Workflows = %s", got)
	}
	if result.Workflow != nil {
		t.Fatal("多条 Workflow 时 Workflow 为 nil")
	}
	create, update := result.Workflows[0].Workflow, result.Workflows[1].Workflow
	if len(create.Activities) != 0 || len(update.Activities) != 1 {
		t.Fatalf("activities = %v / %v", create.Activities, update.Activities)
	}
	done := executeChildFixture(t, create, started(map[string]any{"n": 4}))
	if len(done) != 1 || fmt.Sprint(done[0].Output["n"]) != "8" {
		t.Fatalf("Create: %+v", done)
	}
	scheduled := executeChildFixture(t, update, started(map[string]any{"name": "ab", "n": 1}))
	if len(scheduled) != 1 || scheduled[0].Type != historypkg.CmdScheduleActivity {
		t.Fatalf("Update: %+v", scheduled)
	}
	buildPackage(t, dir)
}

func TestContentVersionFollowsOwnCode(t *testing.T) {
	t.Parallel()
	// 同一个文件里加入另一条 Workflow 时，文件的 import 随之增加。
	sameFile := multiSecondHeader + multiFirst + multiSecond
	for name, second := range map[string]map[string]string{
		"另一个文件": {"update.go": multiSecondHeader + multiSecond},
		"同一个文件": {"create.go": sameFile},
	} {
		t.Run(name, func(t *testing.T) {
			dir := writeMultiPackage(t, map[string]string{"create.go": multiHeader + multiFirst, "helper.go": multiHelper})
			alone := configsByType(t, dir)["multi.create"]
			writeSources(t, dir, second)
			both := configsByType(t, dir)
			if both["multi.create"] != alone {
				t.Fatalf("加入 Update 改变了 Create\n%s\n%s", alone, both["multi.create"])
			}
			for file, source := range second {
				writeSources(t, dir, map[string]string{file: strings.Replace(source, "return Out{N: double(noted.N)", "return Out{N: 1 + double(noted.N)", 1)})
			}
			changed := configsByType(t, dir)
			if changed["multi.create"] != alone || changed["multi.update"] == both["multi.update"] {
				t.Fatal("修改 Update 应只改变 Update")
			}
			writeSources(t, dir, map[string]string{"helper.go": strings.Replace(multiHelper, "n * 2", "n * 3", 1)})
			shared := configsByType(t, dir)
			if shared["multi.create"] == changed["multi.create"] || shared["multi.update"] == changed["multi.update"] {
				t.Fatal("修改共用函数应改变两条")
			}
		})
	}
}

func TestParentAndChildInOnePackage(t *testing.T) {
	t.Parallel()
	dir := writeMultiPackage(t, map[string]string{
		"workflow.go": multiHeader + multiFirst + `
// @Workflow(type="multi.parent")
func Parent(ctx workflow.Context, in In) (Out, error) {
	return ExecuteCreateChild(ctx, in)
}
`,
		"helper.go": multiHelper,
		"caller/workflow.go": `package caller

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

// @Workflow(type="caller")
func Caller(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	return nil, nil
}
`,
	})
	configs := generateChildFixture(t, dir).Workflows
	parent := configs[1].Workflow
	commands := executeChildFixture(t, parent, started(map[string]any{"n": 2}))
	if len(commands) != 1 || commands[0].WorkflowType != "multi.create" {
		t.Fatalf("Parent 应启动 multi.create: %+v", commands)
	}

	moduleRoot, modulePath := moduleRootAndPath(t)
	rel, err := filepath.Rel(moduleRoot, dir)
	if err != nil {
		t.Fatal(err)
	}
	importPath := modulePath + "/" + filepath.ToSlash(rel)
	writeSources(t, dir, map[string]string{"caller/workflow.go": `package caller

import (
	"` + importPath + `"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

// @Workflow(type="caller")
func Caller(ctx workflow.Context, in multi.In) (multi.Out, error) {
	return multi.ExecuteCreateChild(ctx, in)
}
`})
	caller := generateChildFixture(t, filepath.Join(dir, "caller")).Workflow
	commands = executeChildFixture(t, caller, started(map[string]any{"n": 2}))
	if len(commands) != 1 || commands[0].WorkflowType != "multi.create" {
		t.Fatalf("Caller 应启动 multi.create: %+v", commands)
	}
	buildPackage(t, filepath.Join(dir, "caller"))
}

func TestWorkflowSelfCallIsRecursion(t *testing.T) {
	t.Parallel()
	dir := writeMultiPackage(t, map[string]string{"workflow.go": multiHeader + `
// @Workflow(type="multi.self")
func Self(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	return down(ctx, in, 2)
}

func down(ctx workflow.Context, in map[string]any, n int) (map[string]any, error) {
	if n > 0 {
		return down(ctx, in, n-1)
	}
	if in["again"] == true {
		return Self(ctx, map[string]any{"again": false})
	}
	return in, nil
}
`})
	config := generateChildFixture(t, dir).Workflow
	done := executeChildFixture(t, config, started(map[string]any{"again": true}))
	if len(done) != 1 || done[0].Type != historypkg.CmdCompleteWorkflow || done[0].Output["again"] != false {
		t.Fatalf("Self: %+v", done)
	}
}

func TestMultipleWorkflowRejections(t *testing.T) {
	t.Parallel()
	const two = `
// @Workflow(type="%s")
func First(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	%s
}

// @Workflow(type="%s")
func Second(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	return in, nil
}

func relay(ctx workflow.Context, in map[string]any) (map[string]any, error) {
	return Second(ctx, in)
}
`
	cases := []struct {
		name, firstType, body, secondType string
		want                              []string
	}{
		{"type 重复", "dup", "return in, nil", "dup", []string{`workflow.go:10: @Workflow type="dup" 重复声明（另一处在 `, "workflow.go:5"}},
		{"桥名冲突", "a.transfer", "return in, nil", "b.transfer", []string{"workflow.go:10: 生成的桥名 ExecuteTransferChild 与 ", "workflow.go:5 冲突"}},
		{"直接调用", "one", "return Second(ctx, in)", "two", []string{"workflow.go:7:", "Second 是 @Workflow，不能直接调用；用 ExecuteTwoChild 启动子 Workflow"}},
		{"经同包函数调用", "one", "return relay(ctx, in)", "two", []string{"workflow.go:16:", "用 ExecuteTwoChild 启动"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := writeMultiPackage(t, map[string]string{"workflow.go": multiHeader + fmt.Sprintf(two, tc.firstType, tc.body, tc.secondType)})
			plan, err := sdkgen.Scan(dir)
			if err == nil {
				for _, bridge := range plan.Bridges {
					writeSources(t, dir, map[string]string{filepath.Base(bridge.Path): string(bridge.Content)})
				}
				_, err = sdkgen.Generate(plan)
			}
			if err == nil {
				t.Fatal("want generation error")
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error %q does not contain %q", err, want)
				}
			}
		})
	}
}
