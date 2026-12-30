package replaywasm

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/program"
)

// Console 自带的 WASM 没有声明类型：Trace 页要显示缺哪个类型、该换哪个 WASM。
func TestMissingDeclaredTypeNamesTheFix(t *testing.T) {
	typed := strings.Replace(progLetReturn, `"lang":"wflang/v1",`, `"lang":"wflang/v1","bound":["example.com/money.Amount"],"capabilities":["`+
		program.WorkflowTypeCapability("example.com/money.Amount")+`"],`, 1)
	trace, err := buildTrace([]byte(typed), []byte(`[{"id":1,"workflowStarted":{"input":{}}}]`))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(trace.Error, "example.com/money.Amount") || !strings.Contains(trace.Error, "replaywasm.Main") {
		t.Fatalf("error = %q, want the missing type and how to build a replay.wasm", trace.Error)
	}
	data, err := json.Marshal(trace)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"lanes":[],"steps":[]`) {
		t.Fatalf("trace = %s, want empty arrays: the Console reads their elements", data)
	}
}
