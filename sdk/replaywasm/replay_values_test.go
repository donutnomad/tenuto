package replaywasm

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

// progStructs 由下面的 Workflow 生成：list 与 byKey 里放着 in，n 指向自己。
//
//	func W(ctx workflow.Context, in Node) (string, error) {
//		list := []Node{in}
//		byKey := map[string]Node{"k": in}
//		n := in.Next
//		n.Next = n
//		return in.Name, nil
//	}
const progStructs = `{"schema":"wlang/program/v2","lang":"wflang/v1","program":[{"let":{"list":{"array":{"elem":"flows.Node","items":[{"var":"in"}]}}}},{"let":{"byKey":{"map":{"entries":[[{"literal":{"type":"string","value":"k"}},{"var":"in"}]],"type":["string","flows.Node"]}}}},{"let":{"n":{"var":"in.Next"}}},{"set":{"n.Next":{"var":"n"}}},{"return":{"tuple":[{"var":"in.Name"},{"literal":{"type":"null","value":null}}]}}],"types":{"*flows.Node":{"id":"*flows.Node","language_name":"*flows.Node","kind":"pointer","elem":"flows.Node","fingerprint":"5778b5e158698f2a95a1371fdcdf3571880558fadf8443c550fbf2643dc75380"},"[]flows.Node":{"id":"[]flows.Node","language_name":"array\u003cflows.Node\u003e","kind":"slice","elem":"flows.Node","fingerprint":"37aec2264302c83cdf55e0e22ff2f0317cf1c6e0506f7cc2ea112461ec585c55"},"flows.Node":{"id":"flows.Node","language_name":"flows.Node","kind":"record","fields":[{"go_name":"Name","json_name":"name","type_id":"string"},{"go_name":"Next","json_name":"next","type_id":"*flows.Node"}],"fingerprint":"17119b74c52f7d2c7971ac88a2a2b1f9dc562969d8176699a873c2143c8dc026"},"map[string]flows.Node":{"id":"map[string]flows.Node","language_name":"map\u003cstring,flows.Node\u003e","kind":"map","elem":"flows.Node","key":"string","fingerprint":"fa7f0182ac7f7ef9c5ee4f497014e7444e076b90a5c0e182c43f6ead9a987050"}},"entry":{"input_var":"in","input":"flows.Node"},"handler_abi_schema":"workflow/update-handler-abi/v1"}`

// progInt64Branch 由下面的 Workflow 生成。
//
//	func W(ctx workflow.Context, in Input) (string, error) {
//		got := "other"
//		if in.Amount == 9007199254740993 {
//			got = "exact"
//		}
//		_ = workflow.Sleep(ctx, time.Second)
//		return got, nil
//	}
const progInt64Branch = `{"schema":"wlang/program/v2","lang":"wflang/v1","program":[{"let":{"got":{"literal":{"type":"string","value":"other"}}}},{"if":{"cond":{"==":[{"var":"in.Amount"},{"literal":{"type":"int64","value":"9007199254740993"}}]},"then":[{"set":{"got":{"literal":{"type":"string","value":"exact"}}}}]}},{"expr":{"Sleep":[{"pkg":"workflow"},{"var":"ctx"},{"literal":{"type":"int64","value":"1000000000"}}]}},{"return":{"tuple":[{"var":"got"},{"literal":{"type":"null","value":null}}]}}],"imports":{"workflow":"github.com/donutnomad/tenuto/sdk/workflow"},"types":{"flows.Input":{"id":"flows.Input","language_name":"flows.Input","kind":"record","fields":[{"go_name":"Amount","json_name":"amount","type_id":"int64"}],"fingerprint":"cf78bb03aacb370a3ced3eb94a8353044eb687c90288fa98ee17042e2ddd395d"}},"entry":{"input_var":"in","input":"flows.Input"},"handler_abi_schema":"workflow/update-handler-abi/v1"}`

// lastVars 返回最后一步的变量快照的 JSON 形态。
func lastVars(t *testing.T, res traceResult) map[string]any {
	t.Helper()
	if res.Error != "" || len(res.Steps) == 0 {
		t.Fatalf("trace error = %q, steps = %d", res.Error, len(res.Steps))
	}
	data, err := json.Marshal(res.Steps[len(res.Steps)-1].Vars)
	if err != nil {
		t.Fatal(err)
	}
	var vars map[string]any
	if err := json.Unmarshal(data, &vars); err != nil {
		t.Fatal(err)
	}
	return vars
}

// Trace 的变量快照显示结构体字段（slice、map 里的也一样）；引用到自己的结构体在第二次出现处写占位。
func TestBuildTraceShowsStructFields(t *testing.T) {
	res := mustTrace(t, progStructs, `[{"id":1,"timestamp":"2026-01-01T00:00:00Z","workflowStarted":{"input":{"name":"a","next":{"name":"b"}}}}]`)
	vars := lastVars(t, res)
	name := func(v any) any {
		record, _ := v.(map[string]any)
		return record["Name"]
	}
	list, _ := vars["list"].([]any)
	byKey, _ := vars["byKey"].(map[string]any)
	if len(list) != 1 || name(list[0]) != "a" || name(byKey["k"]) != "a" || name(vars["in"]) != "a" {
		t.Fatalf("vars = %v", vars)
	}
	n, _ := vars["n"].(map[string]any)
	next, _ := n["Next"].(map[string]any)
	if n["Name"] != "b" || next["__type"] != "cycle" {
		t.Fatalf("n = %v", vars["n"])
	}
}

// History 里超过 2^53 的 int64 字段保持原值，Trace 走到与真实执行相同的分支。
func TestBuildTraceKeepsInt64Precision(t *testing.T) {
	res := mustTrace(t, progInt64Branch, `[{"id":1,"timestamp":"2026-01-01T00:00:00Z","workflowStarted":{"input":{"amount":9007199254740993}}}]`)
	if got := fmt.Sprint(lastVars(t, res)["got"]); got != "exact" {
		t.Fatalf("got = %s, want exact", got)
	}
}

// 入参有类型时，Trace 与单步状态里的 input 也按 History 的原文显示，不经 float64。
func TestStartInputKeepsIntegerText(t *testing.T) {
	const events = `[{"id":1,"timestamp":"2026-01-01T00:00:00Z","workflowStarted":{"input":{"amount":9007199254740993}}}]`
	const want = `"input":{"amount":9007199254740993}`
	trace, err := json.Marshal(mustTrace(t, progInt64Branch, events).Steps[0].Vars)
	if err != nil || !strings.Contains(string(trace), want) {
		t.Errorf("trace vars = %s, %v; want %s", trace, err, want)
	}
	h, err := newReplayHandle([]byte(progInt64Branch), []byte(events))
	if err != nil {
		t.Fatal(err)
	}
	state, err := json.Marshal(h.stepTo(1))
	if err != nil || !strings.Contains(string(state), want) {
		t.Errorf("state = %s, %v; want %s", state, err, want)
	}
	// 入参是 map[string]any 时 Workflow 代码读到的就是 float64，照实显示。
	untyped := strings.Replace(progInt64Branch, `"input":"flows.Input"`, `"input":""`, 1)
	vars, err := json.Marshal(mustTrace(t, untyped, events).Steps[0].Vars)
	if err != nil || !strings.Contains(string(vars), `"input":{"amount":9007199254740992}`) {
		t.Errorf("untyped trace vars = %s, %v", vars, err)
	}
}

// 事件载荷里超过 2^53 的整数在单步状态与变量快照里保持原文。
func TestReplayStateKeepsIntegerText(t *testing.T) {
	const events = `[{"id":1,"timestamp":"2026-01-01T00:00:00Z","workflowStarted":{"input":{"amount":9007199254740993}}},` +
		`{"id":2,"timestamp":"2026-01-01T00:00:00Z","workflowSignaled":{"name":"s","input":{"id":9007199254740993}}},` +
		`{"id":3,"timestamp":"2026-01-01T00:00:00Z","workflowCompleted":{"output":{"total":18446744073709551615}}}]`
	h, err := newReplayHandle([]byte(progInt64Branch), []byte(events))
	if err != nil {
		t.Fatal(err)
	}
	state, err := json.Marshal(h.stepTo(3))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"id":9007199254740993`, `"total":18446744073709551615`} {
		if !strings.Contains(string(state), want) {
			t.Errorf("state lacks %s: %s", want, state)
		}
	}
	// 没有专门分支的值经 JSON 往返取快照。
	snapshot, err := json.Marshal(snapshotAny(json.RawMessage(`{"id":9007199254740993}`), nil))
	if err != nil || string(snapshot) != `{"id":9007199254740993}` {
		t.Errorf("snapshot = %s, %v", snapshot, err)
	}
}
