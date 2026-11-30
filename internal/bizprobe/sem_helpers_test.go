package bizprobe

import (
	"context"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/internal/executor"
	"github.com/donutnomad/tenuto/internal/executor/interpreter"
	"github.com/donutnomad/tenuto/internal/jsonvalue"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
)

// update 重写生成的源码、golden 与录制的 History：go test ./internal/bizprobe -update。
var update = flag.Bool("update", false, "rewrite generated matrix source, Program golden files and recorded histories")

// selfContainedSources 里的函数只引用本文件的类型与函数，按单文件生成（与 go2wlang 单文件类型检查相同）；其余文件的
// 函数跨文件引用类型，按包目录生成（与 tenuto-workflow-gen 相同）。按包目录生成每次都要加载整个包，单文件快一个数量级。
var selfContainedSources = map[string]bool{"diff.go": true, "probe.go": true}

type generated struct {
	file   string
	result sdkgen.Result
	err    error
}

// genCache 按 Workflow 函数名缓存生成结果：同一个函数的多组输入、golden 与重放共用一份程序。
var genCache = map[string]generated{}

// generate 生成本包里名为 name 的 Workflow 函数的 Program。
func generate(t *testing.T, name string) (sdkgen.Result, error) {
	t.Helper()
	if cached, ok := genCache[name]; ok {
		return cached.result, cached.err
	}
	dir, err := filepath.Abs(".")
	if err != nil {
		t.Fatal(err)
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*.go"))
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		src, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(src), "\nfunc "+name+"(") {
			continue
		}
		base := filepath.Base(file)
		opts := sdkgen.Options{WorkflowType: name, FuncName: name, Filename: base}
		if !selfContainedSources[base] {
			// 按包目录生成时文件名与包内其他文件一样用绝对路径，同一个文件不会以两个名字出现；产物里不含路径。
			opts.Dir, opts.Filename = dir, file
		}
		result, err := sdkgen.GenerateFromSource(src, opts)
		genCache[name] = generated{file: base, result: result, err: err}
		return result, err
	}
	t.Fatalf("no func %s in %s", name, dir)
	return sdkgen.Result{}, nil
}

func mustGenerate(t *testing.T, name string) sdkgen.Result {
	t.Helper()
	result, err := generate(t, name)
	if err != nil {
		t.Fatalf("%s: generate: %v", name, err)
	}
	return result
}

// runNative 原生调用 fn，返回规范化的输出 JSON；fn panic 时返回 "panic"。输入按 encoding/json 解码。
func runNative(t *testing.T, fn any, input string) (outcome string) {
	t.Helper()
	value := reflect.ValueOf(fn)
	in := reflect.New(value.Type().In(1))
	if err := json.Unmarshal([]byte(input), in.Interface()); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if recover() != nil {
			outcome = "panic"
		}
	}()
	results := value.Call([]reflect.Value{reflect.Zero(value.Type().In(0)), in.Elem()})
	if err, _ := results[1].Interface().(error); err != nil {
		return "error: " + err.Error()
	}
	return canonicalJSON(t, results[0].Interface())
}

// runInputWorkflow 在一个 Workflow Task 里执行只依赖输入的 Workflow，返回冷重放（按 History 新建执行器）与 sticky
// 会话（ExecutionSession 激活）的结果；输入按存储读回 History 的方式解码（jsonvalue，整数是 int64）。Workflow Task
// 以 workflow_panic 失败时结果是 "panic"。
func runInputWorkflow(t *testing.T, result sdkgen.Result, input string) (cold, sticky string) {
	t.Helper()
	var payload map[string]any
	if err := jsonvalue.Unmarshal([]byte(input), &payload); err != nil {
		t.Fatal(err)
	}
	first := firstWorkflowTask(payload)
	commands, err := interpreter.NewWorkflowExecutor(result.Workflow, first).Execute()
	cold = probeOutcome(t, commands, err)

	session := interpreter.NewExecutionSession(context.Background(), result.Workflow, 1)
	defer session.Close()
	if _, err := session.Restore(context.Background(), interpreter.NewSliceHistoryIterator(nil)); err != nil {
		t.Fatal(err)
	}
	activation, err := session.Activate(context.Background(), history.WorkflowActivation{ActivationID: "first", ExecutionGeneration: 1, Events: first, ThroughEventID: 3})
	sticky = probeOutcome(t, activation.Commands, err)
	return cold, sticky
}

func firstWorkflowTask(input map[string]any) []history.Event {
	return []history.Event{
		executionSessionEvent(1, history.NewWorkflowStartedEvent(input, "", "", "", "", 0)),
		executionSessionEvent(2, history.NewWorkflowTaskScheduledEvent(0)),
		executionSessionEvent(3, history.NewWorkflowTaskStartedEvent(2, "worker", "build", 0)),
	}
}

func probeOutcome(t *testing.T, commands []history.Command, err error) string {
	t.Helper()
	if err != nil {
		if executor.WorkflowTaskBlockedCause(err) == history.WorkflowTaskFailedCauseWorkflowPanic {
			return "panic"
		}
		return "execute: " + err.Error()
	}
	for _, command := range commands {
		switch command.Type {
		case history.CmdCompleteWorkflow:
			return canonicalJSON(t, command.Output)
		case history.CmdFailWorkflow:
			return "error: " + command.Error
		}
	}
	return "no terminal command"
}

func canonicalJSON(t *testing.T, value any) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	// 数字按字面量比较（UseNumber），超过 2^53 的整数不在比较前丢失精度。
	decoder := json.NewDecoder(strings.NewReader(string(encoded)))
	decoder.UseNumber()
	var generic any
	if err := decoder.Decode(&generic); err != nil {
		t.Fatal(err)
	}
	encoded, err = json.Marshal(generic)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}

func executionSessionEvent(id int64, event history.Event) history.Event {
	event.ID = id
	event.Timestamp = time.Unix(id, 0).UTC()
	return event
}

func acceptedArgsEvent(id int64, name, updateID string, args protocol.Payloads) history.Event {
	return history.Event{ID: id, Timestamp: time.Unix(id, 0).UTC(), WorkflowUpdateAccepted: &history.WorkflowUpdateAcceptedEvent{
		Name: name, UpdateID: updateID, Args: &args,
	}}
}

// updateOutcomeOutput 解开 Update 完成命令的 Success payload（JSON 解码后数字是 float64）。
func updateOutcomeOutput(t *testing.T, cmd history.Command) map[string]any {
	t.Helper()
	if cmd.UpdateOutcome == nil || cmd.UpdateOutcome.Success == nil {
		t.Fatalf("complete command must carry outcome success: %+v", cmd)
	}
	var out map[string]any
	if err := cmd.UpdateOutcome.Success.Decode(&out); err != nil {
		t.Fatalf("decode update output: %v", err)
	}
	return out
}

func findUpdateCompletes(commands []history.Command) []history.Command {
	var out []history.Command
	for _, c := range commands {
		if c.Type == history.CmdCompleteWorkflowUpdate {
			out = append(out, c)
		}
	}
	return out
}
