package replaywasm

import (
	"context"
	"errors"
	"fmt"

	"github.com/donutnomad/tenuto/internal/executor"
	"github.com/donutnomad/tenuto/internal/executor/interpreter"
	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/sdk/workflowtype"
	"github.com/donutnomad/wlang/runtime"
)

// declared 是 Main 收到的类型；JS 调用的签名固定，只能放在包级变量里。声明有问题时在每次重放报出 declaredErr：
// Main 里 panic 会让 Console 只看到函数没有注册。
var (
	declared    *workflowtype.Set
	declaredErr error
)

// replay 是本包调用解释器的唯一入口，单步与 Trace 因此用同一份声明类型。
func replay(
	programJSON []byte,
	events []history.Event,
	onStep func(runtime.StepInfo) error,
	onEffect ...executor.DebugEffectHook,
) (executor.DebugReplayResult, error) {
	if declaredErr != nil {
		return executor.DebugReplayResult{}, declaredErr
	}
	result, err := interpreter.Host{Types: declared}.ReplayWLangForDebug(context.Background(), programJSON, events, onStep, onEffect...)
	var unsupported *program.UnsupportedWLangCapabilityError
	if errors.As(err, &unsupported) && len(unsupported.Declared) > 0 {
		err = fmt.Errorf("this replay.wasm lacks declared types of the Workflow; build one with replaywasm.Main(Types()...) of the declaration package: %w", err)
	}
	return result, err
}
