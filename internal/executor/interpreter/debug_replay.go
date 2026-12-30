package interpreter

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/donutnomad/tenuto/internal/executor"
	"github.com/donutnomad/tenuto/protocol/history"
	wlruntime "github.com/donutnomad/wlang/runtime"

	"github.com/donutnomad/tenuto/program"
)

// ReplayWLangForDebug runs a program against event history through the same
// executor and workflow host API used by workers. The replay is read-only and
// reports every wlang statement through onStep.
func ReplayWLangForDebug(
	ctx context.Context,
	programJSON []byte,
	events []history.Event,
	onStep wlruntime.StepHook,
	effectHooks ...executor.DebugEffectHook,
) (executor.DebugReplayResult, error) {
	return Host{}.ReplayWLangForDebug(ctx, programJSON, events, onStep, effectHooks...)
}

// ReplayWLangForDebug 同包函数 ReplayWLangForDebug，程序可以用到 h 的声明类型。
func (h Host) ReplayWLangForDebug(
	ctx context.Context,
	programJSON []byte,
	events []history.Event,
	onStep wlruntime.StepHook,
	effectHooks ...executor.DebugEffectHook,
) (executor.DebugReplayResult, error) {
	var artifact program.WLangProgram
	if err := json.Unmarshal(programJSON, &artifact); err != nil {
		return executor.DebugReplayResult{}, fmt.Errorf("parse debug program: %w", err)
	}
	if err := artifact.ValidateArtifact(); err != nil {
		return executor.DebugReplayResult{}, fmt.Errorf("parse debug program: %w", err)
	}
	supported := append(program.CurrentWLangCapabilities(), program.WorkflowTypeCapabilities(h.Types.Bound())...)
	if err := artifact.ValidateCapabilities(supported); err != nil {
		return executor.DebugReplayResult{}, fmt.Errorf("parse debug program: %w", err)
	}

	activities := make(map[string]program.ActivityRef)
	collectDebugSymbols(artifact.Program, activities)
	workflow := &program.WorkflowConfig{Type: "debug-replay", Program: artifact, Activities: activities}
	replay := h.NewExecutor(ctx, workflow, events)
	replay.stepHook = onStep
	if len(effectHooks) > 0 && effectHooks[0] != nil {
		replay.debugEffectHook = enrichDebugEffectHook(events, effectHooks[0])
	}
	replay.debugWaits = make(map[uint64]executor.DebugWait)
	replay.debugActivities = []*executor.DebugActivity{}
	_, _, err := replay.replayReadOnly(true)
	debugActivities := make([]executor.DebugActivity, 0, len(replay.debugActivities))
	for _, activity := range replay.debugActivities {
		debugActivities = append(debugActivities, *activity)
	}
	continuedAsNew := slices.ContainsFunc(replay.replayCommands, func(command history.Command) bool {
		return command.Type == history.CmdContinueAsNew
	}) || slices.ContainsFunc(events, func(event history.Event) bool { return event.WorkflowContinuedAsNew != nil })
	return executor.DebugReplayResult{
		Blocked:    replay.blocked || len(replay.debugWaits) > 0,
		Waits:      replay.debugWaits,
		Closed:     replay.mainReturned || replay.terminated || continuedAsNew,
		Activities: debugActivities,
		Info:       replay.activationInfo,
	}, err
}

// enrichDebugEffectHook 给子 Workflow 的调试效果补上历史里的子 Run 与调度事件；Activity 的效果由调用自带调度事件 ID。
func enrichDebugEffectHook(events []history.Event, hook executor.DebugEffectHook) executor.DebugEffectHook {
	childStarted := make(map[string]history.ChildWorkflowStartedEvent)
	childStartedEventID := make(map[string]int64)
	for _, event := range events {
		if started := event.ChildWorkflowStarted; started != nil {
			childStarted[started.ChildID] = *started
			childStartedEventID[started.ChildID] = event.ID
		}
	}
	return func(effect executor.DebugEffect) {
		if effect.Kind == "child-workflow" {
			if started, ok := childStarted[effect.ChildID]; ok {
				effect.ChildRunID = started.ChildRunID
				if effect.ChildWorkflowType == "" {
					effect.ChildWorkflowType = started.Name
				}
				effect.ScheduledEventID = childStartedEventID[effect.ChildID]
			}
		}
		hook(effect)
	}
}

// collectDebugSymbols 收集 Program 引用的符号，作为 Activity 登记；SDK 的常量与变量已经由运行时登记。
func collectDebugSymbols(v any, out map[string]program.ActivityRef) {
	switch value := v.(type) {
	case []any:
		for _, item := range value {
			collectDebugSymbols(item, out)
		}
	case map[string]any:
		if symbol, ok := value["symbol"].(string); ok && symbol != "" {
			if _, sdk := hostSymbols[symbol]; !sdk {
				out[symbol] = program.ActivityRef{Type: symbol}
			}
		}
		for _, item := range value {
			collectDebugSymbols(item, out)
		}
	}
}
