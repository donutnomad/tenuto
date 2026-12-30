package interpreter

import (
	"context"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
)

// 随机 Workflow 程序加随机事件到达顺序：historySim 在每个 Workflow Task 比对冷重放与 sticky 的命令（sticky 随机跳过一部分
// Task，模拟由其他 Worker 完成），结束后再做一次 Query 重放。程序覆盖协程、Channel、Selector、WaitGroup、Await、Timer、
// Signal、子 Workflow、Activity、GetVersion、MutableSideEffect、WithCancel、DisconnectedContext、Update（含首个 Task 之前
// 到达）与取消请求。种子固定，失败时打印种子与程序。
func TestRandomProgramsStickyMatchesColdReplay(t *testing.T) {
	t.Parallel()
	const seeds = 12
	var commandCount [4]int // Update 完成、撤销请求、Workflow 完成、结束之前等过 handler 的 Workflow 完成
	for seed := range seeds {
		gen := &programGen{r: rand.New(rand.NewSource(int64(seed)))}
		body := gen.program()
		ok := t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Cleanup(func() {
				if t.Failed() {
					t.Log(body)
				}
			})
			s := newHistorySim(t, body)
			r := rand.New(rand.NewSource(int64(seed) * 7919))
			done := map[string]bool{}
			updates := 0
			sendUpdate := func() {
				updates++
				payload, err := protocol.NewJSONPayload(updates)
				if err != nil {
					t.Fatal(err)
				}
				s.add(acceptedArgsEvent(0, "u", fmt.Sprint("u", updates), protocol.Payloads{payload}))
			}
			if r.Intn(3) == 0 {
				sendUpdate()
			}
			for range 20 {
				commands := s.wft(r.Intn(4) == 0)
				if s.rejected {
					return
				}
				for _, c := range commands {
					switch c.Type {
					case history.CmdCompleteWorkflowUpdate:
						commandCount[0]++
					case history.CmdRequestCancelActivity, history.CmdCancelTimer, history.CmdRequestCancelChildWorkflow:
						commandCount[1]++
					case history.CmdCompleteWorkflow:
						commandCount[2]++
					}
				}
				if _, completed := findCompleteCmd(commands); completed {
					break
				}
				pending := []func(){func() { s.signal("s0") }, func() { s.signal("s1") }, sendUpdate}
				for _, e := range s.events {
					switch {
					case e.ActivityScheduled != nil && !done[e.ActivityScheduled.ActivityID]:
						id := e.ActivityScheduled.ActivityID
						pending = append(pending, func() { done[id] = true; s.completeActivity(id) })
					case e.TimerScheduled != nil && !done[e.TimerScheduled.TimerID]:
						id := e.TimerScheduled.TimerID
						pending = append(pending, func() {
							done[id] = true
							s.add(history.Event{TimerFired: &history.TimerFiredEvent{TimerID: id}})
						})
					case e.ChildWorkflowStarted != nil && !done[e.ChildWorkflowStarted.ChildID]:
						id := e.ChildWorkflowStarted.ChildID
						pending = append(pending, func() {
							done[id] = true
							s.add(history.Event{ChildWorkflowCompleted: &history.ChildWorkflowCompletedEvent{ChildID: id, Output: map[string]any{"v": 1}}})
						})
					}
				}
				r.Shuffle(len(pending), func(i, j int) { pending[i], pending[j] = pending[j], pending[i] })
				for _, fire := range pending[:1+r.Intn(3)] {
					fire()
				}
				if r.Intn(25) == 0 && !done["cancel"] {
					done["cancel"] = true
					s.add(history.NewWorkflowCancellationRequestedEvent("test"))
				}
			}
			result, rejected, message := QueryEvaluator{}.EvaluateQuery(context.Background(), s.wf, slices.Clone(s.events), "log", nil)
			if rejected {
				t.Fatalf("query rejected: %s", message)
			}
			if last := s.events[len(s.events)-1]; last.WorkflowCompleted != nil {
				if gen.drains && !gen.returnsEarly {
					commandCount[3]++
					unfinished := map[string]bool{}
					for _, e := range s.events {
						if e.WorkflowUpdateAccepted != nil {
							unfinished[e.WorkflowUpdateAccepted.UpdateID] = true
						} else if e.WorkflowUpdateCompleted != nil {
							delete(unfinished, e.WorkflowUpdateCompleted.UpdateID)
						}
					}
					if len(unfinished) > 0 {
						t.Fatalf("workflow completed before its update handlers: %v", unfinished)
					}
				}
				if want := fmt.Sprint(last.WorkflowCompleted.Output["log"]); !strings.HasPrefix(fmt.Sprint(result["log"]), want) {
					t.Fatalf("query log = %v, output log = %v", result["log"], want)
				}
			}
		})
		if !ok {
			return
		}
	}
	if slices.Contains(commandCount[:], 0) {
		t.Fatalf("generated programs no longer cover updates / cancellations / completions: %v", commandCount)
	}
}

// programGen 生成随机的 Workflow 函数。每条语句把结果记进 log，log 是 Workflow 的输出。
type programGen struct {
	r     *rand.Rand
	n     int
	depth int
	// drains 表示程序末尾等 AllHandlersFinished；returnsEarly 表示前面有一个不等就返回的分支。
	drains, returnsEarly bool
}

func (g *programGen) stmt() string {
	g.n++
	var code string
	switch g.r.Intn(18) {
	case 0:
		code = `var o map[string]any
			if err := workflow.ExecuteActivity(ctx, "A", input, opts).Get(ctx, &o); err != nil { log += "e#;" } else { log += "a#;" }`
	case 1:
		code = `if err := workflow.Sleep(ctx, time.Minute); err != nil { log += "x#;" } else { log += "t#;" }`
	case 2:
		code = `var s map[string]any
			_ = workflow.WaitSignal(ctx, "s?").Get(ctx, &s)
			log += "s#;"`
	case 3:
		code = `ch.Send(ctx, #)
			log += "snd#;"`
	case 4:
		code = `var v int
			workflow.NewSelector(ctx).AddReceive(ctx, ch, func(c workflow.Channel, more bool) { c.Receive(ctx, &v); log += "r#=" + strconv.Itoa(v) + ";" }).
				AddSignalFuture(ctx, workflow.WaitSignal(ctx, "s0"), func(f workflow.SignalFuture) { var m map[string]any; _ = f.Get(ctx, &m); log += "rs#;" }).Select(ctx)`
	case 5:
		// Selector 等待的 Activity 可能被另一条协程取消
		code = `cctx, cancel := workflow.WithCancel(ctx)
			sel := workflow.NewSelector(ctx)
			f := workflow.ExecuteActivity(cctx, "B", input, opts)
			sel.AddFuture(ctx, f, func(x workflow.ActivityFuture) { var m map[string]any; if x.Get(ctx, &m) != nil { log += "fe#;" } else { log += "f#;" } })
			sel.AddSignalFuture(ctx, workflow.WaitSignal(ctx, "s1"), func(f workflow.SignalFuture) { var m map[string]any; _ = f.Get(ctx, &m); log += "fs#;" })
			sel.AddSend(ctx, ch, #, func() { log += "fsnd#;" })
			workflow.Go(ctx, func(ctx workflow.Context) {
				var m map[string]any
				_ = workflow.WaitSignal(ctx, "s0").Get(ctx, &m)
				cancel()
			})
			sel.Select(ctx)`
	case 6:
		if g.depth > 2 {
			return "count++\n"
		}
		code = "workflow.Go(ctx, func(ctx workflow.Context) {\n" + g.nested() + "count++\n})"
	case 7:
		code = `_ = workflow.Await(ctx, func() bool { return count >= ? })
			log += "w#;"`
	case 8:
		if g.depth > 2 {
			return "count++\n"
		}
		a, b := g.nested(), g.nested()
		code = "wg := workflow.NewWaitGroup(ctx)\nwg.Go(ctx, func(ctx workflow.Context) {\n" + a + "})\nwg.Go(ctx, func(ctx workflow.Context) {\n" + b + "})\nwg.Wait(ctx)\nlog += \"wg#;\""
	case 9:
		code = `log += "v#=" + strconv.Itoa(workflow.GetVersion(ctx, "c?", -1, 1)) + ";"`
	case 10:
		code = `var out int
			n := count
			_ = workflow.MutableSideEffect(ctx, "m?", func(ctx workflow.Context) any { return n }, func(a, b any) bool { return a == b }).Get(ctx, &out)
			log += "m#=" + strconv.Itoa(out) + ";"`
	case 11:
		code = `cctx, cancel := workflow.WithCancel(ctx)
			f := workflow.ExecuteActivity(cctx, "A", input, opts)
			workflow.Go(ctx, func(ctx workflow.Context) { cancel() })
			var o map[string]any
			if err := f.Get(ctx, &o); err != nil { log += "ke#;" } else { log += "ka#;" }`
	case 12:
		code = `cctx, cancel := workflow.WithCancel(ctx)
			workflow.Go(ctx, func(ctx workflow.Context) {
				if err := workflow.Sleep(cctx, time.Minute); err != nil { log += "se#;" } else { log += "so#;" }
			})
			workflow.Go(ctx, func(ctx workflow.Context) {
				var o map[string]any
				if err := workflow.ExecuteChildWorkflow(cctx, "child", input).Get(ctx, &o); err != nil { log += "xe#;" } else { log += "xo#;" }
			})
			var m map[string]any
			_ = workflow.WaitSignal(ctx, "s1").Get(ctx, &m)
			cancel()`
	case 13:
		code = `dctx, _ := workflow.NewDisconnectedContext(ctx)
			var o map[string]any
			if err := workflow.ExecuteActivity(dctx, "A", input, opts).Get(dctx, &o); err != nil { log += "de#;" } else { log += "da#;" }
			if err := ctx.Err(); err != nil { log += "canceled#;" }`
	case 14:
		// 显式 ActivityID 撤回后在同一个 Task 复用
		code = `cctx, cancel := workflow.WithCancel(ctx)
			same := workflow.ActivityOptions{ActivityID: "dup#", StartToCloseTimeout: time.Hour}
			_ = workflow.ExecuteActivity(cctx, "A", input, same)
			cancel()
			var o map[string]any
			if err := workflow.ExecuteActivity(ctx, "A", input, same).Get(ctx, &o); err != nil { log += "de#;" } else { log += "d#;" }`
	case 15:
		code = `ctx = workflow.WithActivityOptions(ctx, opts)
			var o map[string]any
			if err := workflow.ExecuteActivity(ctx, "A", input).Get(ctx, &o); err != nil { log += "oe#;" } else { log += "o#;" }`
	case 16:
		code = `if workflow.AllHandlersFinished(ctx) { log += "h#;" } else { log += "hr#;" }`
	default:
		code = `var o map[string]any
			if err := workflow.ExecuteChildWorkflow(ctx, "child", input).Get(ctx, &o); err != nil { log += "ce#;" } else { log += "c#;" }`
	}
	return "{\n" + strings.NewReplacer("#", fmt.Sprint(g.n), "?", fmt.Sprint(g.r.Intn(2))).Replace(code) + "\n}\n"
}

// marker 是一条写 marker、不阻塞的语句。
func (g *programGen) marker() string {
	g.n++
	return strings.NewReplacer("#", fmt.Sprint(g.n), "?", fmt.Sprint(g.r.Intn(2))).Replace([]string{
		`log += "v#=" + strconv.Itoa(workflow.GetVersion(ctx, "c?", -1, 1)) + ";"
`,
		`{
			var out int
			n := count
			_ = workflow.MutableSideEffect(ctx, "m?", func(ctx workflow.Context) any { return n }, func(a, b any) bool { return a == b }).Get(ctx, &out)
			log += "m#=" + strconv.Itoa(out) + ";"
		}
`,
		`{
			var out int
			n := count
			_ = workflow.SideEffect(ctx, func(ctx workflow.Context) any { return n }).Get(ctx, &out)
			log += "se#=" + strconv.Itoa(out) + ";"
		}
`,
	}[g.r.Intn(3)])
}

func (g *programGen) nested() string {
	g.depth++
	defer func() { g.depth-- }()
	return g.block()
}

func (g *programGen) block() string {
	var b strings.Builder
	for range 1 + g.r.Intn(3) {
		b.WriteString(g.stmt())
	}
	return b.String()
}

func (g *programGen) program() string {
	g.depth = 2
	handler := g.block()
	g.depth = 0
	var before, after strings.Builder
	for range g.r.Intn(3) {
		before.WriteString(g.stmt())
	}
	// 一部分程序在 handler 没有运行过时不阻塞就返回：首个 Task 之前到达的 Update 决定 Run 是结束还是继续。
	if g.r.Intn(3) == 0 {
		before.Reset()
		g.returnsEarly = true
		handler = "count++\n" + handler
		after.WriteString("if count == 0 {\n" + g.marker() + "return map[string]any{\"log\": log}, nil\n}\n" + g.marker())
	}
	for range 3 + g.r.Intn(4) {
		after.WriteString(g.stmt())
	}
	// 一部分程序在返回之前等 handler 全部返回；取消之后也要等，所以用不随 Run 取消的 ctx。
	if g.r.Intn(2) == 0 {
		g.drains = true
		after.WriteString("dctx, _ := workflow.NewDisconnectedContext(ctx)\n_ = workflow.Await(dctx, func() bool { return workflow.AllHandlersFinished(ctx) })\n")
	}
	return `
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	log := ""
	count := 0
	ch := workflow.NewBufferedChannel(ctx, ` + fmt.Sprint(g.r.Intn(3)) + `)
	opts := workflow.ActivityOptions{StartToCloseTimeout: time.Hour}
	_ = workflow.SetQueryHandler(ctx, "log", func(ctx workflow.Context, in map[string]any) map[string]any { return map[string]any{"log": log} })
	` + before.String() + `
	_ = workflow.SetUpdateHandler(ctx, "u", func(ctx workflow.Context, x int) (int, error) {
		log += "u<" + strconv.Itoa(x) + ";"
		` + handler + `
		log += "u>" + strconv.Itoa(x) + ";"
		return count, nil
	})
	` + after.String() + `
	return map[string]any{"log": log}, nil
}`
}
