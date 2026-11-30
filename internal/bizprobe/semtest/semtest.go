// Package semtest 是语言语义门禁（internal/bizprobe 与它的 matrix 子包）共用的结果规范化：把一次 Workflow Task 的
// 命令或错误变成可以与原生 Go 结果逐字比较的字符串。
package semtest

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/donutnomad/tenuto/internal/executor"
	"github.com/donutnomad/tenuto/protocol/history"
	wlerrors "github.com/donutnomad/wlang/errors"
)

// CanonicalJSON 编码 value 并按键排序；数字按字面量保留（UseNumber），超过 2^53 的整数不在比较前丢失精度。
func CanonicalJSON(value any) string {
	encoded, err := json.Marshal(value)
	if err != nil {
		panic(fmt.Sprintf("canonical json: %v", err))
	}
	decoder := json.NewDecoder(strings.NewReader(string(encoded)))
	decoder.UseNumber()
	var generic any
	if err := decoder.Decode(&generic); err != nil {
		panic(fmt.Sprintf("canonical json: %v", err))
	}
	encoded, err = json.Marshal(generic)
	if err != nil {
		panic(fmt.Sprintf("canonical json: %v", err))
	}
	return string(encoded)
}

// failedTypeAssertionMessage 是非 comma-ok 类型断言失败的 E_TYPE 消息前缀：Go 在这里同样 panic。
const failedTypeAssertionMessage = "type.assert cannot pass "

// DefectCode 返回 err 里「生成器接受、运行期才报出」的类型错误码（非类型断言的 E_TYPE、E_READONLY_VAR），其余返回空串。
// 这类错误与 Go 的 panic 同样让 Workflow Task 以 workflow_panic 失败，但 Go 里没有对应的 panic，比较时要分开。
func DefectCode(err error) string {
	var langErr *wlerrors.LangError
	if !errors.As(err, &langErr) {
		return ""
	}
	switch {
	case langErr.Code == wlerrors.CodeReadonlyVar:
		return langErr.Code
	case langErr.Code == wlerrors.CodeType && !strings.HasPrefix(langErr.Message, failedTypeAssertionMessage):
		return langErr.Code
	}
	return ""
}

// Outcome 把一个 Workflow Task 的结果变成可比较的字符串：
//   - 完成：输出的规范 JSON；Workflow 返回 error："error: " + 文本；取消："cancelled"；Continue-As-New：类型与输入。
//   - workflow_panic：对应 Go panic 的是 "panic"，生成器接受的运行期类型错误是 "defect: <错误码>"。
//   - 其他让 Workflow Task 失败的错误："blocked(<cause>): " + 文本；让 Run 失败的错误："run-failed: " + 文本。
//   - 没有终态命令："pending: " + 命令摘要。
func Outcome(commands []history.Command, err error) string {
	if err != nil {
		switch cause := executor.WorkflowTaskBlockedCause(err); {
		case cause == history.WorkflowTaskFailedCauseWorkflowPanic:
			if code := DefectCode(err); code != "" {
				return "defect: " + code
			}
			return "panic"
		case cause != "":
			return "blocked(" + cause + "): " + err.Error()
		}
		return "run-failed: " + err.Error()
	}
	for _, c := range commands {
		switch c.Type {
		case history.CmdCompleteWorkflow:
			return CanonicalJSON(c.Output)
		case history.CmdFailWorkflow:
			return "error: " + c.Error
		case history.CmdCancelWorkflow:
			return "cancelled"
		case history.CmdContinueAsNew:
			return "continue-as-new " + c.WorkflowType + " " + CanonicalJSON(c.Input)
		}
	}
	return "pending: " + CommandSummary(commands)
}

// CommandSummary 是命令的类型与标识的摘要，用于日志与失败信息。
func CommandSummary(commands []history.Command) string {
	parts := []string{}
	for _, c := range commands {
		parts = append(parts, fmt.Sprintf("%s(%s%s%s%s)", c.Type, c.ActivityType, c.TimerID, c.ChildID, c.UpdateID))
	}
	return strings.Join(parts, ",")
}

// replayedCommandFields 是比较命令时保留的字段：决定 Workflow 行为的类型、标识、选项与载荷。Command 新增的字段默认
// 不参与比较，录制的 History 不必因此重录；新字段影响行为时加进这里并重新录制。
var replayedCommandFields = []string{
	"Type", "ActivityID", "ActivityType", "TaskQueue", "ScheduleToStartTimeout", "StartToCloseTimeout", "ScheduleToCloseTimeout",
	"HeartbeatTimeout", "RetryPolicy", "TimerID", "Delay", "MarkerName", "MarkerID", "Name", "UpdateID", "UpdateOutcome",
	"WorkflowType", "ChildID", "ParentClosePolicy", "Input", "Output", "Error", "WorkflowFailure", "Details",
}

// EncodeCommands 把命令编码成只含 replayedCommandFields 的规范 JSON；没有命令（nil 或空）编码成 []。
func EncodeCommands(commands []history.Command) string {
	projected := make([]map[string]any, 0, len(commands))
	for _, c := range commands {
		raw, err := json.Marshal(c)
		if err != nil {
			panic(fmt.Sprintf("encode command: %v", err))
		}
		decoder := json.NewDecoder(strings.NewReader(string(raw)))
		decoder.UseNumber()
		var fields map[string]any
		if err := decoder.Decode(&fields); err != nil {
			panic(fmt.Sprintf("encode command: %v", err))
		}
		kept := map[string]any{}
		for _, name := range replayedCommandFields {
			if value, ok := fields[name]; ok {
				kept[name] = value
			}
		}
		projected = append(projected, kept)
	}
	return CanonicalJSON(projected)
}

// FirstWorkflowTask 是第一个 Workflow Task 看到的 History：WorkflowStarted（输入 input）与 Workflow Task 的调度、开始。
func FirstWorkflowTask(input map[string]any) []history.Event {
	return []history.Event{
		Event(1, history.NewWorkflowStartedEvent(input, "", "", "", "", 0)),
		Event(2, history.NewWorkflowTaskScheduledEvent(0)),
		Event(3, history.NewWorkflowTaskStartedEvent(2, "worker", "build", 0)),
	}
}

// Event 给事件编号并填入由编号决定的时间戳。
func Event(id int64, event history.Event) history.Event {
	event.ID = id
	event.Timestamp = time.Unix(id, 0).UTC()
	return event
}
