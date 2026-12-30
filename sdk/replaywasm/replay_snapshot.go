package replaywasm

// replay_snapshot.go implements snapshotValue: a marshal-safe, deep-copied
// rendering of a runtime value for the trace debugger. Unlike valueToAny it
// special-cases non-serializable values (routine handles holding chan/sync.Once,
// closures, OutArg carriers, and mock futures holding back-pointers to the API)
// BEFORE the json.Marshal fallback, and deep-copies containers so each OnStep
// snapshot is independent (required for correct time-travel).

import (
	"encoding/json"
	"reflect"
	"strings"

	"github.com/donutnomad/wlang/runtime"
	"github.com/donutnomad/wlang/types"
)

// snapshotValue converts a runtime value into a JSON-serializable, deep-copied
// snapshot. Handles/closures/futures become opaque placeholders so marshaling
// never panics and later mutations of the underlying value cannot pollute an
// already-captured snapshot.
func snapshotValue(v types.Value) any { return snapshotValueIn(v, map[*types.Record]bool{}) }

func snapshotValueIn(v types.Value, active map[*types.Record]bool) any {
	if v.IsNull() {
		return nil
	}
	// Type-name driven special cases take priority over the Go value, matching
	// how wlang tags these values (RoutineHandleType, func<...> closures).
	switch {
	case v.TypeName() == runtime.RoutineHandleType:
		return routineHandlePlaceholder(v)
	case strings.HasPrefix(v.TypeName(), "func<"):
		return map[string]any{"__type": "closure", "sig": v.TypeName()}
	}
	return snapshotAny(v.Go(), active)
}

// snapshotAny renders a raw Go value (which may itself be a types.Value nested
// inside a container) into a marshal-safe, deep-copied snapshot.
func snapshotAny(raw any, active map[*types.Record]bool) any {
	switch val := raw.(type) {
	case nil:
		return nil

	// A nested types.Value inside a container: recurse through snapshotValue so
	// handles/closures nested in maps/slices are also placeholdered.
	case types.Value:
		return snapshotValueIn(val, active)

	// Non-serializable runtime carriers → opaque placeholders.
	case types.OutArg:
		return map[string]any{"__type": "outArg", "name": val.Name, "typeName": val.TypeName}
	case *types.OutArg:
		return map[string]any{"__type": "outArg", "name": val.Name, "typeName": val.TypeName}

	// Scalars are immutable, copy by value.
	case bool, string, float32, float64,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64:
		return val

	case *types.Record:
		// 指针字段可以让结构体引用到自己：当前路径上已经出现过的结构体只写占位。
		if active[val] {
			return map[string]any{"__type": "cycle", "typeName": val.TypeName()}
		}
		active[val] = true
		defer delete(active, val)
		out := map[string]any{}
		for _, k := range val.SortedFieldNames() {
			item, _ := val.Field(k)
			out[k] = snapshotValueIn(item, active)
		}
		return out

	// Containers: deep-copy and recurse so nested handles are placeholdered and
	// later in-place mutations cannot pollute this snapshot.
	case map[string]any:
		out := make(map[string]any, len(val))
		for k, item := range val {
			out[k] = snapshotAny(item, active)
		}
		return out
	case []any:
		out := make([]any, len(val))
		for i, item := range val {
			out[i] = snapshotAny(item, active)
		}
		return out
	}

	// Fallback: marshal round-trip, which both serializes and deep-copies. If
	// the value is not marshalable, degrade to an opaque placeholder rather than
	// panicking or dropping the step.
	b, err := json.Marshal(raw)
	if err != nil {
		return map[string]any{"__type": "opaque"}
	}
	var out any
	if err := decodeExact(b, &out); err != nil {
		return map[string]any{"__type": "opaque"}
	}
	return out
}

// routineHandlePlaceholder renders a routine handle. When the handle can be
// associated with a lane, the caller may enrich it; here we only guarantee a
// marshal-safe opaque tag.
func routineHandlePlaceholder(v types.Value) any {
	return map[string]any{"__type": "routineHandle"}
}

// startInputVar 是解释器给每个 Program 绑定的入参变量（与 Go 形参名对应的 Entry.InputVar 并存）。
const startInputVar = "input"

// startInput 让调试视图按 History 的原文显示 `input`。解释器把它绑定成 Go 解码进 map[string]any 的样子，数字是
// float64，超过 2^53 的整数因此变成另一个数。入参有类型时 Workflow 代码读的是按类型解码的形参，`input` 只用于显示，
// 显示原文；入参就是 map[string]any 时代码读到的正是 float64，raw 为 nil，照实显示。
type startInput struct {
	raw   map[string]any
	bound uintptr
}

func (h *replayHandle) startInput() *startInput {
	var artifact struct {
		Entry struct {
			InputVar string `json:"input_var"`
			Input    string `json:"input"`
		} `json:"entry"`
	}
	if err := json.Unmarshal(h.programJSON, &artifact); err != nil || artifact.Entry.Input == "" || artifact.Entry.InputVar == startInputVar {
		return &startInput{}
	}
	for _, event := range h.events {
		if event.WorkflowStarted != nil {
			return &startInput{raw: event.WorkflowStarted.Input}
		}
	}
	return &startInput{}
}

// observe 在第一个语句执行前记下解释器绑定的 map；之后同名的局部变量是另一个值，按它自己的内容显示。
func (s *startInput) observe(scope *runtime.Scope) {
	if s.raw != nil && s.bound == 0 {
		s.bound = mapPointer(scope.AllVars()[startInputVar])
	}
}

func (s *startInput) is(v types.Value) bool { return s.bound != 0 && mapPointer(v) == s.bound }

func mapPointer(v types.Value) uintptr {
	if m, ok := v.Go().(map[string]any); ok {
		return reflect.ValueOf(m).Pointer()
	}
	return 0
}
