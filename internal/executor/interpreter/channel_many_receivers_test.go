package interpreter

import (
	"fmt"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/protocol/history"
)

// 同一个 channel 上有多个接收方（Selector、Receive 或两者混合）时，每个发送的值恰好被一个接收方收到：
// 多个 Selector 依次被交付的值不互相覆盖，没有接收方永远阻塞。live 执行后整段重放结果相同。
func TestChannelManyReceiversEachValueReceivedOnce(t *testing.T) {
	t.Parallel()
	const receivers = 50
	selectorLane := `		workflow.Go(ctx, func(ctx workflow.Context) {
			sel := workflow.NewSelector(ctx)
			sel.AddReceive(ctx, ch, func(c workflow.Channel, more bool) {
				var v int
				c.Receive(ctx, &v)
				got++
				sum += v
			})
			sel.Select(ctx)
		})
`
	receiveLane := `		workflow.Go(ctx, func(ctx workflow.Context) {
			var v int
			ch.Receive(ctx, &v)
			got++
			sum += v
		})
`
	for _, tc := range []struct {
		name    string
		channel string
		lanes   string
	}{
		{"selectors-buffered", "workflow.NewBufferedChannel(ctx, n)", selectorLane},
		{"selectors-unbuffered", "workflow.NewChannel(ctx)", selectorLane},
		{"receives", "workflow.NewChannel(ctx)", receiveLane},
		{"mixed", "workflow.NewBufferedChannel(ctx, n)", selectorLane + receiveLane},
	} {
		t.Run(tc.name, func(t *testing.T) {
			perIteration := strings.Count(tc.lanes, "workflow.Go(")
			total := receivers * perIteration
			src := strings.NewReplacer("LANES", tc.lanes, "CHANNEL", tc.channel, "ITER", fmt.Sprint(receivers), "TOTAL", fmt.Sprint(total)).Replace(`package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

const n = TOTAL

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	ch := CHANNEL
	got := 0
	sum := 0
	for i := 0; i < ITER; i++ {
LANES	}
	var s map[string]any
	if err := workflow.WaitSignal(ctx, "go").Get(ctx, &s); err != nil {
		return nil, err
	}
	for i := 0; i < n; i++ {
		ch.Send(ctx, i)
	}
	if err := workflow.Await(ctx, func() bool { return got == n }); err != nil {
		return nil, err
	}
	return map[string]any{"got": got, "sum": sum}, nil
}
`)
			wf := compileManyCoroutines(t, src)
			events := []history.Event{
				executionSessionEvent(1, history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0)),
				executionSessionEvent(2, history.NewWorkflowTaskCompletedEvent(0, "worker")),
				executionSessionEvent(3, history.NewWorkflowSignaledEvent("go", map[string]any{})),
			}
			output := mustCompleteOutput(t, executeAndReplay(t, wf, events))
			if fmt.Sprint(output["got"]) != fmt.Sprint(total) || fmt.Sprint(output["sum"]) != fmt.Sprint(total*(total-1)/2) {
				t.Fatalf("output = %+v, want got=%d sum=%d", output, total, total*(total-1)/2)
			}
		})
	}
}

// workflow.Channel 可以放进 slice、作为函数参数：NewChannel 返回 SDK 型名 workflow.Channel 的值，append、
// 按下标取出、range 与形参都按这个型名匹配。
func TestChannelInSlice(t *testing.T) {
	t.Parallel()
	wf := compileManyCoroutines(t, `package flows

import workflow "github.com/donutnomad/tenuto/sdk/workflow"

func send(ctx workflow.Context, ch workflow.Channel, v int) {
	ch.Send(ctx, v)
}

func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	var chs []workflow.Channel
	sum := 0
	done := 0
	for i := 0; i < 3; i++ {
		ch := workflow.NewBufferedChannel(ctx, 1)
		chs = append(chs, ch)
		workflow.Go(ctx, func(ctx workflow.Context) {
			var v int
			ch.Receive(ctx, &v)
			sum += v
			done++
		})
	}
	chs = append(chs, workflow.NewChannel(ctx))
	workflow.Go(ctx, func(ctx workflow.Context) {
		var v int
		chs[3].Receive(ctx, &v)
		sum += v
		done++
	})
	for i, ch := range chs[:3] {
		ch.Send(ctx, i+1)
	}
	send(ctx, chs[3], 10)
	if err := workflow.Await(ctx, func() bool { return done == 4 }); err != nil {
		return nil, err
	}
	return map[string]any{"sum": sum, "n": len(chs)}, nil
}
`)
	events := []history.Event{
		executionSessionEvent(1, history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0)),
	}
	output := mustCompleteOutput(t, executeAndReplay(t, wf, events))
	if fmt.Sprint(output["sum"]) != "16" || fmt.Sprint(output["n"]) != "4" {
		t.Fatalf("output = %+v, want sum=16 n=4", output)
	}
}
