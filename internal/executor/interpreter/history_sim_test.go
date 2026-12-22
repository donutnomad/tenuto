package interpreter

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/internal/executor"
	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol/history"
)

// historySim 扮演 Server：把命令落成 History 事件。每个 Workflow Task 用冷重放与 sticky session 各执行一次，
// 两边的命令必须相同。
type historySim struct {
	t      *testing.T
	wf     *program.WorkflowConfig
	events []history.Event
	now    time.Time
	sticky executor.ExecutionSession
	// rejected 为 true：最近一个 Workflow Task 复用了未关闭的 ActivityID，Server 以 schedule_activity_duplicate_id 拒绝它，
	// 命令不进 History。
	rejected bool
}

func compileSimWorkflow(t *testing.T, body string) *program.WorkflowConfig {
	t.Helper()
	return compileSimWorkflowAt(t, body, program.WLangLanguageV1)
}

func compileSimWorkflowAt(t *testing.T, body, lang string) *program.WorkflowConfig {
	t.Helper()
	src := `package flows

import (
	"strconv"
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

var _ = time.Second
var _ = strconv.Itoa
` + body
	result, err := sdkgen.GenerateFromSource([]byte(src), sdkgen.Options{WorkflowType: "sim", FuncName: "W", Filename: "w.go", Lang: lang})
	if err != nil {
		t.Fatalf("compile: %v\n%s", err, src)
	}
	return result.Workflow
}

func newHistorySim(t *testing.T, body string) *historySim {
	t.Helper()
	return newHistorySimOf(t, compileSimWorkflow(t, body))
}

func newHistorySimOf(t *testing.T, wf *program.WorkflowConfig) *historySim {
	t.Helper()
	s := &historySim{t: t, wf: wf, now: time.Unix(1_800_000_000, 0).UTC()}
	s.sticky = NewExecutionSession(context.Background(), s.wf, 1)
	if _, err := s.sticky.Restore(context.Background(), NewSliceHistoryIterator(nil)); err != nil {
		t.Fatal(err)
	}
	session := s.sticky
	t.Cleanup(func() { _ = session.Close() })
	s.add(history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0))
	return s
}

func (s *historySim) add(events ...history.Event) {
	for _, event := range events {
		event.ID = int64(len(s.events) + 1)
		s.now = s.now.Add(time.Second)
		event.Timestamp = s.now
		s.events = append(s.events, event)
	}
}

// wft 执行一个 Workflow Task 并把命令落成事件。skipSticky 模拟这个 Task 由另一个 Worker 完成：sticky session
// 下次从未应用的事件续上。
func (s *historySim) wft(skipSticky ...bool) []history.Command {
	s.t.Helper()
	s.add(history.Event{WorkflowTaskScheduled: &history.WorkflowTaskScheduledEvent{}})
	s.add(history.NewWorkflowTaskStartedEvent(int64(len(s.events)), "w", "b", 0))
	cold, err := NewWorkflowExecutor(s.wf, slices.Clone(s.events)).Execute()
	if err != nil {
		s.t.Fatalf("cold replay at event %d: %v", len(s.events), err)
	}
	if s.rejected = s.reusesOpenActivityID(cold); s.rejected {
		return nil
	}
	useSticky := s.sticky != nil && !slices.Contains(skipSticky, true)
	var activation history.ActivationResult
	if useSticky {
		delta := slices.Clone(s.events[s.sticky.AppliedThroughEventID():])
		activation, err = s.sticky.Activate(context.Background(), history.WorkflowActivation{
			ActivationID: fmt.Sprint("a", len(s.events)), ExecutionGeneration: 1, Events: delta, ThroughEventID: delta[len(delta)-1].ID,
		})
		if err != nil {
			s.t.Fatalf("sticky activation at event %d: %v", len(s.events), err)
		}
		if a, b := formatCommands(cold), formatCommands(activation.Commands); a != b {
			s.t.Fatalf("at event %d cold replay and sticky diverge:\ncold   %s\nsticky %s", len(s.events), a, b)
		}
	}
	first := len(s.events)
	s.add(history.NewWorkflowTaskCompletedEvent(0, "w"))
	terminal := false
	for _, command := range cold {
		switch command.Type {
		case history.CmdScheduleActivity:
			s.add(history.NewActivityScheduledEvent(history.ActivityScheduledEvent{ActivityID: command.ActivityID, ActivityType: command.ActivityType}))
		case history.CmdRequestCancelActivity:
			s.add(history.NewActivityCancelRequestedEvent(command.ActivityID, s.scheduled(command.ActivityID)))
		case history.CmdScheduleTimer:
			s.add(history.NewTimerScheduledEvent(command.TimerID, nil, command.Delay.Milliseconds()))
		case history.CmdCancelTimer:
			s.add(history.NewTimerCancelledEvent(command.TimerID, 0))
		case history.CmdStartChildWorkflow:
			s.add(history.NewChildWorkflowStartedEvent(command.WorkflowType, command.ChildID, "run-"+command.ChildID, "v", command.Input))
		case history.CmdRequestCancelChildWorkflow:
			s.add(history.NewChildWorkflowCancelRequestedEvent(command.ChildID, "", 0))
		case history.CmdRecordMarker:
			var value map[string]any // 过一遍 JSON，与真实存储一致
			data, err := json.Marshal(command.Input)
			if err != nil {
				s.t.Fatal(err)
			}
			if err := json.Unmarshal(data, &value); err != nil {
				s.t.Fatal(err)
			}
			s.add(history.NewMarkerRecordedEvent(command.MarkerName, command.MarkerID, value))
		case history.CmdUpsertSearchAttributes:
			s.add(history.NewSearchAttributesUpsertedEvent(command.Input))
		case history.CmdCompleteWorkflowUpdate:
			s.add(history.NewWorkflowUpdateCompletedOutcomeEvent(command.Name, command.UpdateID, *command.UpdateOutcome))
		case history.CmdCompleteWorkflow:
			s.add(history.NewWorkflowCompletedEvent(command.Output))
			terminal = true
		default:
			s.t.Fatalf("unexpected command %s", command.Type)
		}
	}
	if useSticky {
		if err := s.sticky.Commit(history.WorkflowTaskCompletionAck{
			Accepted: true, ActivationID: activation.ActivationID, ExecutionGeneration: 1, CommandDigest: activation.CommandDigest,
			CommittedEvents: slices.Clone(s.events[first:]), CommittedThroughEventID: int64(len(s.events)), Terminal: terminal,
		}); err != nil {
			s.t.Fatalf("commit: %v", err)
		}
	}
	if terminal {
		s.sticky = nil
	}
	return cold
}

func (s *historySim) scheduled(activityID string) int64 {
	for i := len(s.events) - 1; i >= 0; i-- {
		if e := s.events[i].ActivityScheduled; e != nil && e.ActivityID == activityID {
			return s.events[i].ID
		}
	}
	s.t.Fatalf("activity %s was never scheduled", activityID)
	return 0
}

// reusesOpenActivityID 与 Server 的 checkActivityIDs 同一规则：调度的 ActivityID 不能与未关闭的 Activity 相同。
func (s *historySim) reusesOpenActivityID(commands []history.Command) bool {
	open := map[string]bool{}
	for _, e := range s.events {
		switch {
		case e.ActivityScheduled != nil:
			open[e.ActivityScheduled.ActivityID] = true
		case e.ActivityCompleted != nil:
			delete(open, e.ActivityCompleted.ActivityID)
		}
	}
	for _, c := range commands {
		if c.Type != history.CmdScheduleActivity {
			continue
		}
		if open[c.ActivityID] {
			return true
		}
		open[c.ActivityID] = true
	}
	return false
}

func (s *historySim) completeActivity(activityID string) {
	s.add(history.NewActivityCompletedEvent(history.ActivityCompletedEvent{
		ActivityID: activityID, ScheduledEventID: s.scheduled(activityID), Output: map[string]any{"v": activityID},
	}))
}

func (s *historySim) signal(name string) {
	s.add(history.NewWorkflowSignaledEvent(name, map[string]any{"v": name}))
}

// formatCommands 把命令写成一行，便于比较命令序列。
func formatCommands(commands []history.Command) string {
	parts := make([]string, 0, len(commands))
	for _, c := range commands {
		data, _ := json.Marshal([]any{c.Output, c.Error, c.UpdateOutcome, c.Input})
		parts = append(parts, fmt.Sprintf("%s(%s%s%s%s%s%s%s) %s", c.Type, c.ActivityID, c.ActivityType, c.TimerID, c.ChildID, c.MarkerID, c.UpdateID, c.ExternalID, data))
	}
	return "[" + strings.Join(parts, "; ") + "]"
}

// commandIDs 返回 "Type(id)" 序列。
func commandIDs(commands []history.Command) []string {
	ids := make([]string, 0, len(commands))
	for _, c := range commands {
		ids = append(ids, fmt.Sprintf("%s(%s%s%s%s%s%s)", c.Type, c.ActivityID, c.TimerID, c.ChildID, c.MarkerID, c.UpdateID, c.ExternalID))
	}
	return ids
}

func workflowOutput(t *testing.T, commands []history.Command) map[string]any {
	t.Helper()
	cmd, ok := findCompleteCmd(commands)
	if !ok {
		t.Fatalf("workflow did not complete: %s", formatCommands(commands))
	}
	return cmd.Output
}
