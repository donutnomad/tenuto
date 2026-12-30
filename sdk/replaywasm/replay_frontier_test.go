package replaywasm

import (
	"strings"
	"testing"
)

// progUUIDAfterTimer 由下面的 Workflow 生成。
//
//	func W(ctx workflow.Context, input map[string]any) (string, error) {
//		if err := workflow.Sleep(ctx, time.Second); err != nil {
//			return "", err
//		}
//		id := workflow.RandomUUID(ctx)
//		return id, nil
//	}
const progUUIDAfterTimer = `{"schema":"wlang/program/v2","lang":"wflang/v1","program":[{"let":{"err":{"Sleep":[{"pkg":"workflow"},{"var":"ctx"},{"literal":{"type":"int64","value":"1000000000"}}]}}},{"if":{"cond":{"!=":[{"var":"err"},{"literal":{"type":"null","value":null}}]},"then":[{"return":{"tuple":[{"literal":{"type":"string","value":""}},{"var":"err"}]}}]}},{"let":{"id":{"RandomUUID":[{"pkg":"workflow"},{"var":"ctx"}]}}},{"return":{"tuple":[{"var":"id"},{"literal":{"type":"null","value":null}}]}}],"imports":{"workflow":"github.com/donutnomad/tenuto/sdk/workflow"},"entry":{"input_var":"input"},"handler_abi_schema":"workflow/update-handler-abi/v1"}`

// timer 已触发、处理它的 Workflow Task 还没有完成。
const uuidPendingEvents = `[{"id":1,"timestamp":"2026-01-01T00:00:00Z","workflowStarted":{"input":{}}},` +
	`{"id":2,"timestamp":"2026-01-01T00:00:00Z","workflowTaskCompleted":{}},` +
	`{"id":3,"timestamp":"2026-01-01T00:00:00Z","timerScheduled":{"timerId":"#t1"}},` +
	`{"id":4,"timestamp":"2026-01-01T00:00:01Z","timerFired":{"timerId":"#t1","scheduledEventId":3}}`

// Trace 停在还没有 marker 的调用上：不报错，Run 显示为运行中。
func TestBuildTraceStopsAtUncommittedCall(t *testing.T) {
	res := mustTrace(t, progUUIDAfterTimer, uuidPendingEvents+"]")
	if res.Error != "" || res.RunKind != "running" || len(res.Lanes) != 1 {
		t.Fatalf("error = %q, run kind = %q, lanes = %+v", res.Error, res.RunKind, res.Lanes)
	}
	lane := res.Lanes[0]
	if lane.EndKind != "pending-frontier" || lane.WaitingActivity == nil || lane.WaitingActivity.Kind != "workflow-task" {
		t.Fatalf("lane = %+v", lane)
	}
}

// 单步停在 WorkflowTaskCompleted 上时，它的命令事件与它是同一次提交，marker 一起生效。
func TestStepToTreatsWorkflowTaskCommandsAsOneCommit(t *testing.T) {
	events := uuidPendingEvents + `,{"id":5,"timestamp":"2026-01-01T00:00:01Z","workflowTaskCompleted":{}},` +
		`{"id":6,"timestamp":"2026-01-01T00:00:01Z","markerRecorded":{"markerName":"RandomUUID","markerId":"#ru1","value":{"value":"u"}}},` +
		`{"id":7,"timestamp":"2026-01-01T00:00:01Z","workflowCompleted":{"output":{"result":"u"}}}]`
	h, err := newReplayHandle([]byte(progUUIDAfterTimer), []byte(events))
	if err != nil {
		t.Fatal(err)
	}
	for index := 1; index <= 7; index++ {
		if message, _ := h.stepTo(index)["error"].(string); message != "" {
			t.Errorf("step %d: %s", index, message)
		}
	}
	// 事件本身缺 marker 时照常报错。
	broken := strings.Replace(events, "markerRecorded", "workflowSignaled", 1)
	h, err = newReplayHandle([]byte(progUUIDAfterTimer), []byte(broken))
	if err != nil {
		t.Fatal(err)
	}
	if message, _ := h.stepTo(7)["error"].(string); !strings.Contains(message, "no cached marker") {
		t.Errorf("missing marker: error = %q", message)
	}
}
