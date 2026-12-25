package executor

import "github.com/donutnomad/tenuto/sdk/workflow"

// DebugWaitKind 是协程停在什么上面。
type DebugWaitKind string

const (
	DebugWaitActivity  DebugWaitKind = "activity"
	DebugWaitTimer     DebugWaitKind = "timer"
	DebugWaitSignal    DebugWaitKind = "signal"
	DebugWaitChild     DebugWaitKind = "child"
	DebugWaitExternal  DebugWaitKind = "external"
	DebugWaitChannel   DebugWaitKind = "channel"
	DebugWaitSelector  DebugWaitKind = "selector"
	DebugWaitAwait     DebugWaitKind = "await"
	DebugWaitWaitGroup DebugWaitKind = "wait-group"
	// DebugWaitWorkflowTask 是停在还没有 marker 的调用（SideEffect、GetVersion 等）上：
	// 这些值要到下一个 Workflow Task 完成才有记录。
	DebugWaitWorkflowTask DebugWaitKind = "workflow-task"
)

// DebugWait 是一条协程停住的阻塞调用。ID 与 Name 在等待对象没有时为空。
type DebugWait struct {
	Kind DebugWaitKind
	ID   string
	Name string
}

type DebugActivity struct {
	ActivityID string
	Type       string
	Status     string
	Input      map[string]any
	Output     map[string]any
	Error      string
}

type DebugEffect struct {
	Kind              string
	Phase             string
	RoutineID         uint64
	ActivityID        string
	Type              string
	ChildID           string
	ChildRunID        string
	ChildWorkflowType string
	ScheduledEventID  int64
}

type DebugEffectHook func(DebugEffect)

type DebugReplayResult struct {
	Blocked bool
	// Waits 是重放结束时停在阻塞调用上的协程（键是 routine ID，main 为 0）。
	Waits map[uint64]DebugWait
	// Closed 表示 Run 到这里已经结束：main 返回、调用了 Continue-As-New，或历史里有终态事件。
	Closed     bool
	Activities []DebugActivity
	Info       workflow.Info
}
