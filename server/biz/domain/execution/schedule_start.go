package execution

import (
	"errors"
	"time"
)

// ErrScheduleStartConflict 表示 Schedule 记录在读取之后记下了另一次启动（或已删除），这次启动整个回滚。
var ErrScheduleStartConflict = errors.New("schedule recorded another start")

// ScheduleStart 是一次 Schedule 启动要写到 Schedule 记录上的内容。它与新 Run 在同一个事务里提交
// （ExecutionTx.RecordScheduleStart）：记录写不成时 Run 不创建，Run 创建了记录一定已写入。
type ScheduleStart struct {
	Namespace  string
	ScheduleID string
	// WorkflowID、RunID 是这次启动的 Run，由启动方填入。
	WorkflowID string
	RunID      string
	// At 写入 LastRunAt。
	At time.Time
	// Exclusive 为 true 时（Overlap Policy 要求同一时刻最多一条执行链），只有记录里的上一次启动仍是
	// PreviousWorkflowID 与 PreviousRunID 时才写入：调用方确认过这两者指向的执行链已经结束。
	Exclusive          bool
	PreviousWorkflowID string
	PreviousRunID      string
}
