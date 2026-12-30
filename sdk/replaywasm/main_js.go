//go:build js && wasm

package replaywasm

import (
	"encoding/json"
	"fmt"
	"sync"
	"syscall/js"

	"github.com/donutnomad/tenuto/sdk/workflowtype"
	"github.com/donutnomad/wlang/wflang"
)

// Main 注册 Console 调用的 JS 函数后阻塞。types 是 Server 项目声明的类型，与 Server 登记的是同一份。
func Main(types ...workflowtype.Type) {
	declared, declaredErr = workflowtype.NewSet(types...)
	js.Global().Set("initReplay", js.FuncOf(jsInitReplay))
	js.Global().Set("stepTo", js.FuncOf(jsStepTo))
	js.Global().Set("getPseudocode", js.FuncOf(jsGetPseudocode))
	js.Global().Set("traceReplay", js.FuncOf(jsTraceReplay))
	js.Global().Set("wasmVersion", js.FuncOf(func(_ js.Value, _ []js.Value) any {
		return version()
	}))

	// Block forever so the WASM module stays alive.
	select {}
}

// ── JS API ──

func jsInitReplay(_ js.Value, args []js.Value) any {
	if len(args) < 2 {
		return errResult("initReplay requires 2 arguments: programJSON, eventsJSON")
	}
	programJSON := args[0].String()
	eventsJSON := args[1].String()

	h, err := newReplayHandle([]byte(programJSON), []byte(eventsJSON))
	if err != nil {
		return errResult(err.Error())
	}

	handlesMu.Lock()
	id := nextHandleID
	nextHandleID++
	handles[id] = h
	handlesMu.Unlock()

	result := map[string]any{"handle": id}
	return toJSValue(result)
}

func jsStepTo(_ js.Value, args []js.Value) any {
	if len(args) < 2 {
		return errResult("stepTo requires 2 arguments: handle, eventIndex")
	}
	id := args[0].Int()
	eventIndex := args[1].Int()

	handlesMu.Lock()
	h, ok := handles[id]
	handlesMu.Unlock()
	if !ok {
		return errResult(fmt.Sprintf("invalid handle: %d", id))
	}

	state := h.stepTo(eventIndex)
	return toJSValue(state)
}

func jsGetPseudocode(_ js.Value, args []js.Value) any {
	if len(args) < 1 {
		return errResult("getPseudocode requires 1 argument: programJSON")
	}
	src := args[0].String()
	code, err := wflang.FormatPseudoCode([]byte(src))
	if err != nil {
		return errResult(err.Error())
	}
	return js.ValueOf(string(code))
}

func jsTraceReplay(_ js.Value, args []js.Value) any {
	if len(args) < 2 {
		return errResult("traceReplay requires 2 arguments: programJSON, eventsJSON")
	}
	programJSON := args[0].String()
	eventsJSON := args[1].String()

	result, err := buildTrace([]byte(programJSON), []byte(eventsJSON))
	if err != nil {
		return errResult(err.Error())
	}
	return toJSValue(result)
}

// ── Handle Registry ──

var (
	handlesMu    sync.Mutex
	handles      = map[int]*replayHandle{}
	nextHandleID = 1
)

// ── Helpers ──

func errResult(msg string) any {
	return toJSValue(map[string]any{"error": msg})
}

// toJSValue 把应答交给 JS 时保持 JSON 文本：JS 端按原文解析，超过 2^53 的整数保持原值。
func toJSValue(v any) any {
	b, err := json.Marshal(v)
	if err != nil {
		return js.ValueOf(fmt.Sprintf(`{"error":"marshal: %s"}`, err.Error()))
	}
	return js.ValueOf(string(b))
}
