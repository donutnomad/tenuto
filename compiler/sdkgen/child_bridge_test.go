package sdkgen_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/internal/executor/interpreter"
	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
)

// ============================================
// 子 Workflow 桥 ExecuteXxxChild
// ============================================
// 测试策略:
// - Happy Path: 父 Workflow 的生成为被调用的同模块子 Workflow 包写出桥文件；调用点（协程里 = 赋值、带选项、:=、
//   if 初始化）改写成 ExecuteChildWorkflow(ctx, "<type>", ...).Get(ctx, &out)；activities 为空；包可编译；二次生成字节稳定
// - Happy Path: 改写后的 Program 与手写的等价 ExecuteChildWorkflow 源码生成的 Program 逐字节相同（命令与 History 相同）
// - Happy Path: 同包桥（Workflow 递归调用自己）改写与执行
// - Happy Path: 跨模块：子 Workflow 在另一个 Go 模块（replace 到本地目录），父 Workflow 的生成器按 go 命令解析目录、
//   读出 Workflow Type 与输出类型，不写那个模块的文件
// - Edge Case: 只返回 error、没有输入的 Workflow 不生成桥
// ============================================

func TestChildBridgeCrossPackageRewrite(t *testing.T) {
	t.Parallel()
	dir := copyFixture(t, "childbridge")
	first := generateChildFixture(t, dir)

	transferBridge := filepath.Join(dir, "transfer", "wl_gen.go")
	ownBridge := filepath.Join(dir, "wl_gen.go")
	bridges := map[string]string{}
	for _, bridge := range first.Bridges {
		bridges[bridge.Path] = string(bridge.Content)
	}
	for path, want := range map[string]string{
		transferBridge: `func ExecuteTransferChild(ctx workflow.Context, in In, opts ...workflow.ChildWorkflowOptions) (Out, error) {`,
		ownBridge:      `func ExecuteSettleChild(ctx workflow.Context, in SettleIn, opts ...workflow.ChildWorkflowOptions) (SettleOut, error) {`,
	} {
		if !strings.Contains(bridges[path], want) {
			t.Fatalf("%s 缺少 %q\n%s", path, want, bridges[path])
		}
	}
	if !strings.Contains(bridges[transferBridge], `var _ func(workflow.Context, In) (Out, error) = Transfer`) ||
		strings.Contains(bridges[transferBridge], "sdk/activity") {
		t.Fatalf("只有 @Workflow 的包：桥带签名断言、不导入 activity\n%s", bridges[transferBridge])
	}
	if len(first.Workflow.Activities) != 0 {
		t.Fatalf("子 Workflow 桥不进入 activities: %+v", first.Workflow.Activities)
	}
	programJSON := string(mustMarshal(t, first.Workflow.Program))
	if strings.Count(programJSON, `"ExecuteChildWorkflow"`) != 4 || strings.Contains(programJSON, "ExecuteTransferChild") {
		t.Fatalf("四个桥调用都应改写成 ExecuteChildWorkflow\n%s", programJSON)
	}
	buildPackage(t, dir)

	second := generateChildFixture(t, dir)
	if string(mustMarshal(t, first.Workflow)) != string(mustMarshal(t, second.Workflow)) {
		t.Fatal("二次生成 workflow 不稳定")
	}
	for i := range first.Bridges {
		if string(first.Bridges[i].Content) != string(second.Bridges[i].Content) {
			t.Fatalf("二次生成桥文件不稳定: %s", first.Bridges[i].Path)
		}
	}

	// 手写等价源码：每处桥调用换成生成器改写出的 ExecuteChildWorkflow，行号不变。
	source := filepath.Join(dir, "workflow.go")
	original, err := os.ReadFile(source)
	if err != nil {
		t.Fatal(err)
	}
	handWritten := strings.NewReplacer(
		`a, errA = transfer.ExecuteTransferChild(ctx, transfer.In{ID: in.ID + "-a", Amount: in.A})`,
		`errA = workflow.ExecuteChildWorkflow(ctx, "custodian.transfer", transfer.In{ID: in.ID + "-a", Amount: in.A}).Get(ctx, &a)`,
		`b, errB = transfer.ExecuteTransferChild(ctx, transfer.In{ID: in.ID + "-b", Amount: in.B}, workflow.ChildWorkflowOptions{ParentClosePolicy: workflow.ParentClosePolicyAbandon})`,
		`errB = workflow.ExecuteChildWorkflow(ctx, "custodian.transfer", transfer.In{ID: in.ID + "-b", Amount: in.B}, workflow.ChildWorkflowOptions{ParentClosePolicy: workflow.ParentClosePolicyAbandon}).Get(ctx, &b)`,
		`last, err := transfer.ExecuteTransferChild(ctx, transfer.In{ID: in.ID + "-fee", Amount: 1})`,
		`var last transfer.Out; err := workflow.ExecuteChildWorkflow(ctx, "custodian.transfer", transfer.In{ID: in.ID + "-fee", Amount: 1}).Get(ctx, &last)`,
		`if _, err := transfer.ExecuteTransferChild(ctx, transfer.In{ID: last.TxID}); err != nil {
		return SettleOut{}, err
	}`,
		`{ var bridgeOut1 transfer.Out; if err := workflow.ExecuteChildWorkflow(ctx, "custodian.transfer", transfer.In{ID: last.TxID}).Get(ctx, &bridgeOut1); err != nil {
		return SettleOut{}, err
	} }`,
	).Replace(string(original))
	if strings.Contains(handWritten, "ExecuteTransferChild") {
		t.Fatalf("手写源码替换不完整\n%s", handWritten)
	}
	if err := os.WriteFile(source, []byte(handWritten), 0o644); err != nil {
		t.Fatal(err)
	}
	manual := generateChildFixture(t, dir)
	if got, want := string(mustMarshal(t, manual.Workflow)), string(mustMarshal(t, first.Workflow)); got != want {
		t.Fatalf("桥生成的 Workflow 与手写 ExecuteChildWorkflow 不同\n--- bridge\n%s\n--- manual\n%s", want, got)
	}

	// 解释器：首批两个子 Workflow 并发启动，第二个带 Abandon；输出按结构体解码后分支。
	wf := first.Workflow
	events := []historypkg.Event{historypkg.NewWorkflowStartedEvent(map[string]any{"id": "s1", "a": 10, "b": 20}, "", "", "", "", 0)}
	events[0].ID = 1
	commands := executeChildFixture(t, wf, events)
	if len(commands) != 2 || commands[0].WorkflowType != "custodian.transfer" || commands[1].WorkflowType != "custodian.transfer" ||
		commands[1].ParentClosePolicy != "abandon" || commands[0].Input["id"] != "s1-a" || commands[1].Input["id"] != "s1-b" {
		t.Fatalf("首批命令 = %+v", commands)
	}
	declined := appendChildOutcome(appendChildStarts(events, commands), commands[0].ChildID, nil)
	declined = appendChildOutcome(declined, commands[1].ChildID, map[string]any{"status": "confirmed", "tx_id": "x"})
	if done := executeChildFixture(t, wf, declined); len(done) != 1 || done[0].Type != historypkg.CmdCompleteWorkflow || done[0].Output["result"] != "declined" {
		t.Fatalf("子 Workflow 以 Declined 失败应走 declined 分支: %+v", done)
	}
	partial := appendChildOutcome(appendChildStarts(events, commands), commands[0].ChildID, map[string]any{"status": "pending", "tx_id": ""})
	partial = appendChildOutcome(partial, commands[1].ChildID, map[string]any{"status": "confirmed", "tx_id": "x"})
	if done := executeChildFixture(t, wf, partial); len(done) != 1 || done[0].Output["result"] != "partial" {
		t.Fatalf("a.Status != confirmed 应走 partial 分支: %+v", done)
	}
	confirmed := appendChildOutcome(appendChildStarts(events, commands), commands[0].ChildID, map[string]any{"status": "confirmed", "tx_id": "x"})
	confirmed = appendChildOutcome(confirmed, commands[1].ChildID, map[string]any{"status": "confirmed", "tx_id": "y"})
	fee := executeChildFixture(t, wf, confirmed)
	if len(fee) != 1 || fee[0].WorkflowType != "custodian.transfer" || fee[0].Input["id"] != "s1-fee" {
		t.Fatalf("两个子 Workflow 都确认后应启动下一个: %+v", fee)
	}
}

func TestChildBridgeSamePackageRecursion(t *testing.T) {
	t.Parallel()
	dir := copyFixture(t, "childbridge")
	result := generateChildFixture(t, filepath.Join(dir, "countdown"))
	events := []historypkg.Event{historypkg.NewWorkflowStartedEvent(map[string]any{"n": 2}, "", "", "", "", 0)}
	events[0].ID = 1
	commands := executeChildFixture(t, result.Workflow, events)
	if len(commands) != 1 || commands[0].WorkflowType != "countdown" || fmt.Sprint(commands[0].Input["n"]) != "1" {
		t.Fatalf("应以 n=1 启动自己: %+v", commands)
	}
	events = appendChildOutcome(appendChildStarts(events, commands), commands[0].ChildID, map[string]any{"total": 1})
	done := executeChildFixture(t, result.Workflow, events)
	if len(done) != 1 || done[0].Type != historypkg.CmdCompleteWorkflow || fmt.Sprint(done[0].Output["total"]) != "3" {
		t.Fatalf("total 应为 3: %+v", done)
	}
}

func TestChildBridgeSkipsOtherSignatures(t *testing.T) {
	t.Parallel()
	dir := copyFixture(t, "childbridge")
	src := `package noinput

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

// @Workflow(type="no-output")
func NoOutput(ctx workflow.Context, in map[string]any) error { return nil }
`
	pkg := filepath.Join(dir, "noinput")
	if err := os.MkdirAll(pkg, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pkg, "workflow.go"), []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, err := sdkgen.Scan(pkg)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Bridges) != 1 {
		t.Fatalf("bridges = %d, want 1", len(plan.Bridges))
	}
	if content := string(plan.Bridges[0].Content); strings.Contains(content, "ExecuteNoOutputChild") || !strings.Contains(content, "var NoOutputWorkflow = ") {
		t.Fatalf("只返回 error 的 Workflow 没有子 Workflow 桥，只有定义变量:\n%s", content)
	}
}

// TestChildBridgeAcrossModules 在临时目录里建两个模块：custodian 提供子 Workflow，app 的父 Workflow 调用它的桥。
func TestChildBridgeAcrossModules(t *testing.T) {
	moduleRoot, _ := moduleRootAndPath(t)
	root := t.TempDir()
	goMod, err := os.ReadFile(filepath.Join(moduleRoot, "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	goSum, err := os.ReadFile(filepath.Join(moduleRoot, "go.sum"))
	if err != nil {
		t.Fatal(err)
	}
	// 两个模块沿用本仓库的依赖版本（离线可解析），tenuto 指向本地源码。
	requires := goMod[strings.Index(string(goMod), "require"):]
	writeModule := func(dir, module, extra string) {
		t.Helper()
		content := "module " + module + "\n\ngo 1.27\n\nrequire github.com/donutnomad/tenuto v0.0.0-00010101000000-000000000000\n\n" +
			string(requires) + "\nreplace github.com/donutnomad/tenuto => " + moduleRoot + "\n" + extra
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "go.sum"), goSum, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	custodian := filepath.Join(root, "custodian")
	app := filepath.Join(root, "app")
	writeModule(custodian, "example.com/custodian", "")
	writeModule(app, "example.com/app",
		"require example.com/custodian v0.0.0-00010101000000-000000000000\n\nreplace example.com/custodian => ../custodian\n")
	writeFile := func(path, content string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	fixture, err := os.ReadFile(filepath.Join("testdata", "childbridge", "transfer", "workflow.go"))
	if err != nil {
		t.Fatal(err)
	}
	writeFile(filepath.Join(custodian, "transfer", "workflow.go"), string(fixture))
	// 子 Workflow 所在的包还有另一条 @Workflow。
	writeFile(filepath.Join(custodian, "transfer", "refund.go"), `package transfer

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

// @Workflow(type="custodian.refund")
func Refund(ctx workflow.Context, in In) (Out, error) {
	return Out{Status: "refunded"}, nil
}
`)
	writeFile(filepath.Join(app, "payout", "workflow.go"), `package payout

import (
	"example.com/custodian/transfer"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type In struct {
	ID string `+"`json:\"id\"`"+`
}

type Out struct {
	Result string `+"`json:\"result\"`"+`
}

// @Workflow(type="payout")
func Payout(ctx workflow.Context, in In) (Out, error) {
	out, err := transfer.ExecuteTransferChild(ctx, transfer.In{ID: in.ID, Amount: 1})
	if err != nil {
		return Out{}, err
	}
	if out.Status == "confirmed" {
		return Out{Result: "paid:" + out.TxID}, nil
	}
	return Out{Result: "other"}, nil
}
`)
	t.Setenv("GOFLAGS", "-mod=mod")
	t.Setenv("GOPROXY", "off")

	// custodian 模块先生成自己的桥（随模块源码发布）。
	generateChildFixture(t, filepath.Join(custodian, "transfer"))
	before, err := os.ReadFile(filepath.Join(custodian, "transfer", "wl_gen.go"))
	if err != nil {
		t.Fatal(err)
	}

	plan, err := sdkgen.Scan(filepath.Join(app, "payout"))
	if err != nil {
		t.Fatal(err)
	}
	for _, bridge := range plan.Bridges {
		if strings.HasPrefix(bridge.Path, custodian) {
			t.Fatalf("不写其他模块的文件: %s", bridge.Path)
		}
	}
	watched := false
	for _, file := range plan.WatchFiles {
		watched = watched || file == filepath.Join(custodian, "transfer", "workflow.go")
	}
	if !watched {
		t.Fatalf("watch 应包含子 Workflow 源码: %v", plan.WatchFiles)
	}
	result := generateChildFixture(t, filepath.Join(app, "payout"))
	after, err := os.ReadFile(filepath.Join(custodian, "transfer", "wl_gen.go"))
	if err != nil || string(after) != string(before) {
		t.Fatalf("custodian 的桥文件被改动: %v", err)
	}
	if _, ok := result.Workflow.Program.Types["example.com/custodian/transfer.Out"]; !ok {
		t.Fatalf("Program 类型表缺少子 Workflow 的输出类型: %v", keys(result.Workflow.Program.Types))
	}
	build := exec.Command("go", "build", "./...")
	build.Dir = app
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("app 模块不可编译: %v\n%s", err, output)
	}

	events := []historypkg.Event{historypkg.NewWorkflowStartedEvent(map[string]any{"id": "p1"}, "", "", "", "", 0)}
	events[0].ID = 1
	commands := executeChildFixture(t, result.Workflow, events)
	if len(commands) != 1 || commands[0].WorkflowType != "custodian.transfer" {
		t.Fatalf("应启动 custodian.transfer: %+v", commands)
	}
	events = appendChildOutcome(appendChildStarts(events, commands), commands[0].ChildID, map[string]any{"status": "confirmed", "tx_id": "tx-p1"})
	done := executeChildFixture(t, result.Workflow, events)
	if len(done) != 1 || done[0].Output["result"] != "paid:tx-p1" {
		t.Fatalf("应按 out.Status 分支: %+v", done)
	}
}

func generateChildFixture(t *testing.T, dir string) sdkgen.PackageResult {
	t.Helper()
	plan, err := sdkgen.Scan(dir)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	for _, bridge := range plan.Bridges {
		if err := os.WriteFile(bridge.Path, bridge.Content, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	result, err := sdkgen.Generate(plan)
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	return result
}

func executeChildFixture(t *testing.T, wf *program.WorkflowConfig, events []historypkg.Event) []historypkg.Command {
	t.Helper()
	commands, err := interpreter.NewWorkflowExecutor(wf, events).Execute()
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	return commands
}

// appendChildStarts 追加 WorkflowTaskCompleted 与每条 StartChildWorkflow 命令的 ChildWorkflowStarted。
func appendChildStarts(events []historypkg.Event, commands []historypkg.Command) []historypkg.Event {
	out := append([]historypkg.Event(nil), events...)
	out = append(out, historypkg.Event{ID: int64(len(out) + 1), WorkflowTaskCompleted: &historypkg.WorkflowTaskCompletedEvent{}})
	for _, command := range commands {
		event := historypkg.NewChildWorkflowStartedEvent(command.WorkflowType, command.ChildID, "run-"+command.ChildID, "", command.Input)
		event.ID = int64(len(out) + 1)
		out = append(out, event)
	}
	return out
}

// appendChildOutcome 追加子 Workflow 的终态：output 为 nil 时以 Declined 失败。
func appendChildOutcome(events []historypkg.Event, childID string, output map[string]any) []historypkg.Event {
	var scheduled int64
	for _, event := range events {
		if event.ChildWorkflowStarted != nil && event.ChildWorkflowStarted.ChildID == childID {
			scheduled = event.ID
		}
	}
	event := historypkg.NewChildWorkflowCompletedEvent(childID, "run-"+childID, scheduled, output)
	if output == nil {
		event = historypkg.NewChildWorkflowFailedEvent(childID, "run-"+childID, scheduled, protocol.Failure{Message: "over limit", Type: "Declined"})
	}
	event.ID = int64(len(events) + 1)
	return append(append([]historypkg.Event(nil), events...), event)
}

func keys[V any](values map[string]V) []string {
	out := make([]string, 0, len(values))
	for key := range values {
		out = append(out, key)
	}
	return out
}
