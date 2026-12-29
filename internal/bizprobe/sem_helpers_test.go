package bizprobe

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/internal/bizprobe/semtest"
	"github.com/donutnomad/tenuto/internal/executor"
	"github.com/donutnomad/tenuto/internal/executor/interpreter"
	"github.com/donutnomad/tenuto/internal/jsonvalue"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
)

// selfContainedSources 里的函数只引用本文件的类型与函数，按单文件生成（与 go2wlang 单文件类型检查相同）；其余文件的
// 函数跨文件引用类型，按包目录生成（与 tenuto-workflow-gen 相同）。按包目录生成每次都要加载整个包，单文件快一个数量级。
var selfContainedSources = map[string]bool{"diff.go": true, "probe.go": true}

type generated struct {
	result sdkgen.Result
	err    error
}

// genCache 按 Workflow 函数名（与语义级别）缓存生成结果：同一个函数的多组输入与 golden 共用一份程序，并行的用例也只生成
// 一次。值是 func() generated。
var genCache sync.Map

// generate 生成本包里名为 name 的 Workflow 函数的 Program（wflang/v1）。
func generate(t *testing.T, name string) (sdkgen.Result, error) {
	t.Helper()
	return generateLang(t, name, "")
}

// generateLang 按语义级别 lang 生成（空串等于 wflang/v1）。
func generateLang(t *testing.T, name, lang string) (sdkgen.Result, error) {
	t.Helper()
	once, _ := genCache.LoadOrStore(name+"@"+lang, sync.OnceValue(func() generated { return generateSource(name, lang) }))
	cached := once.(func() generated)()
	return cached.result, cached.err
}

func generateSource(name, lang string) generated {
	dir, err := filepath.Abs(".")
	if err != nil {
		return generated{err: err}
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*.go"))
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		src, err := os.ReadFile(file)
		if err != nil {
			return generated{err: err}
		}
		if !strings.Contains(string(src), "\nfunc "+name+"(") {
			continue
		}
		base := filepath.Base(file)
		opts := sdkgen.Options{WorkflowType: name, FuncName: name, Filename: base, Lang: lang}
		if !selfContainedSources[base] {
			// 按包目录生成时文件名与包内其他文件一样用绝对路径，同一个文件不会以两个名字出现；产物里不含路径。
			opts.Dir, opts.Filename = dir, file
		}
		result, err := sdkgen.GenerateFromSource(src, opts)
		return generated{result: result, err: err}
	}
	return generated{err: fmt.Errorf("no func %s in %s", name, dir)}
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
	return semtest.CanonicalJSON(results[0].Interface())
}

func decodeStored(t *testing.T, raw string) map[string]any {
	t.Helper()
	var payload map[string]any
	if err := jsonvalue.Unmarshal([]byte(raw), &payload); err != nil {
		t.Fatal(err)
	}
	return payload
}

// newSession 返回从空 History 恢复的 sticky 会话。
func newSession(t *testing.T, result sdkgen.Result) executor.ExecutionSession {
	t.Helper()
	session := interpreter.NewExecutionSession(context.Background(), result.Workflow, 1)
	t.Cleanup(func() { _ = session.Close() })
	if _, err := session.Restore(context.Background(), interpreter.NewSliceHistoryIterator(nil)); err != nil {
		t.Fatal(err)
	}
	return session
}

// runInputWorkflow 在一个 Workflow Task 里执行只依赖输入的 Workflow，返回冷重放（按 History 新建执行器）与 sticky
// 会话（ExecutionSession 激活）的 semtest.Outcome；输入按存储读回 History 的方式解码（jsonvalue，整数是 int64）。
func runInputWorkflow(t *testing.T, result sdkgen.Result, input string) (cold, sticky string) {
	t.Helper()
	first := semtest.FirstWorkflowTask(decodeStored(t, input))
	cold = semtest.Outcome(interpreter.NewWorkflowExecutor(result.Workflow, first).Execute())
	activation, err := newSession(t, result).Activate(context.Background(), history.WorkflowActivation{ActivationID: "first", ExecutionGeneration: 1, Events: first, ThroughEventID: 3})
	return cold, semtest.Outcome(activation.Commands, err)
}

// runTwoTasks 执行两个 Workflow Task：第一个从空输入开始；afterFirst 按第一个 Workflow Task 的命令给出它完成时写入的
// 命令事件（committed，排在 WorkflowTaskCompleted 之后，编号从 5 开始）与之后到达、唤醒第二个 Workflow Task 的事件
// （arrivals）。事件编号由这里分配。返回第二个 Workflow Task 在冷重放与 sticky 会话上经 outcome 得到的结果。
func runTwoTasks(t *testing.T, result sdkgen.Result, afterFirst func(first []history.Command) (committed, arrivals []history.Event),
	outcome func([]history.Command, error) string) (cold, sticky string) {
	t.Helper()
	first := semtest.FirstWorkflowTask(map[string]any{})
	commands, err := interpreter.NewWorkflowExecutor(result.Workflow, first).Execute()
	if err != nil {
		t.Fatalf("first workflow task: %v", err)
	}
	committedEvents, arrivalEvents := afterFirst(commands)
	next := int64(4)
	number := func(events ...history.Event) []history.Event {
		var out []history.Event
		for _, event := range events {
			out = append(out, semtest.Event(next, event))
			next++
		}
		return out
	}
	completed := number(append([]history.Event{history.NewWorkflowTaskCompletedEvent(2, "worker")}, committedEvents...)...)
	second := number(arrivalEvents...)
	scheduled := next
	second = append(second, number(history.NewWorkflowTaskScheduledEvent(0), history.NewWorkflowTaskStartedEvent(scheduled, "worker", "build", 0))...)

	all := append(append(append([]history.Event(nil), first...), completed...), second...)
	cold = outcome(interpreter.NewWorkflowExecutor(result.Workflow, all).Execute())

	session := newSession(t, result)
	activation, err := session.Activate(context.Background(), history.WorkflowActivation{ActivationID: "first", ExecutionGeneration: 1, Events: first, ThroughEventID: 3})
	if err != nil {
		t.Fatal(err)
	}
	if err := session.Commit(history.WorkflowTaskCompletionAck{
		Accepted: true, CommittedThroughEventID: 3 + int64(len(completed)), CommittedEvents: completed,
		ActivationID: activation.ActivationID, CommandDigest: activation.CommandDigest, ExecutionGeneration: 1,
	}); err != nil {
		t.Fatal(err)
	}
	activation, err = session.Activate(context.Background(), history.WorkflowActivation{ActivationID: "second", ExecutionGeneration: 1, Events: second, ThroughEventID: next - 1})
	return cold, outcome(activation.Commands, err)
}

// arrive 是只有外部事件唤醒第二个 Workflow Task、第一个 Workflow Task 不写命令事件的 afterFirst。
func arrive(events ...history.Event) func([]history.Command) (committed, arrivals []history.Event) {
	return func([]history.Command) ([]history.Event, []history.Event) { return nil, events }
}

func acceptedArgsEvent(name, updateID string, args string) history.Event {
	payloads := protocol.Payloads{{Encoding: protocol.PayloadEncodingJSONPlainV1, Data: []byte(args)}}
	return history.Event{WorkflowUpdateAccepted: &history.WorkflowUpdateAcceptedEvent{Name: name, UpdateID: updateID, Args: &payloads}}
}

// updateOutcome 返回唯一一个 Update 完成命令的结果：成功时是输出的规范 JSON，失败时是 "failure <Type>: <Message>"；
// Workflow Task 失败或没有完成命令时按 semtest.Outcome 描述。
func updateOutcome(commands []history.Command, err error) string {
	completes := findUpdateCompletes(commands)
	if err != nil || len(completes) != 1 {
		return semtest.Outcome(commands, err)
	}
	outcome := completes[0].UpdateOutcome
	if outcome.Failure != nil {
		return "failure " + outcome.Failure.Type + ": " + outcome.Failure.Message
	}
	var out map[string]any
	if err := outcome.Success.Decode(&out); err != nil {
		return "decode: " + err.Error()
	}
	return semtest.CanonicalJSON(out)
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
