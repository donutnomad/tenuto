package interpreter

import (
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/donutnomad/tenuto/protocol"
)

// Update handler 里派生的 ID 含 UpdateID：超过 Server 上限的改用哈希，没超过的保持 "update:<UpdateID>#<kind><seq>"。

// longIDCommands 执行一个 handler，它按顺序发起两个 Activity、Timer、SideEffect、子 Workflow 和不带 UpdateID 的
// UpdateWithStartWorkflow，返回各命令的 ID。
func longIDCommands(t *testing.T, updateID string) []string {
	t.Helper()
	s := newHistorySim(t, `
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	opts := workflow.ActivityOptions{StartToCloseTimeout: time.Hour}
	_ = workflow.SetUpdateHandler(ctx, "u", func(ctx workflow.Context) error {
		_ = workflow.ExecuteActivity(ctx, "A", input, opts)
		_ = workflow.ExecuteActivity(ctx, "A", input, opts)
		workflow.Go(ctx, func(ctx workflow.Context) { _ = workflow.Sleep(ctx, time.Minute) })
		var n int
		_ = workflow.SideEffect(ctx, func(ctx workflow.Context) any { return 1 }).Get(ctx, &n)
		_ = workflow.ExecuteChildWorkflow(ctx, "child", input)
		_ = workflow.UpdateWithStartWorkflow(ctx, workflow.UpdateWithStartWorkflowOptions{WorkflowID: "w", WorkflowType: "t"}, "u")
		var v map[string]any
		return workflow.WaitSignal(ctx, "done").Get(ctx, &v)
	})
	var v map[string]any
	_ = workflow.WaitSignal(ctx, "done").Get(ctx, &v)
	return map[string]any{}, nil
}`)
	s.add(acceptedArgsEvent(0, "u", updateID, protocol.Payloads{}))
	commands, err := NewWorkflowExecutor(s.wf, slices.Clone(s.events)).Execute()
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, c := range commands {
		ids = append(ids, c.ActivityID+c.TimerID+c.MarkerID+c.ChildID+c.ExternalID)
	}
	if len(ids) != 6 {
		t.Fatalf("commands = %s", formatCommands(commands))
	}
	slices.Sort(ids) // 按 ID 排序，与协程的执行顺序无关
	return ids
}

// idLimit 是 Server 对这个 ID 的上限：子 Workflow 与不带 UpdateID 的外部 Update 接在 "<RunID>/" 之后。
func idLimit(id string) int {
	if strings.Contains(id, "#c") || strings.Contains(id, "#x") {
		return protocol.MaxWorkflowIDLength - len("00000000-0000-0000-0000-000000000000/")
	}
	return protocol.MaxActivityIDLength
}

func TestIDsDerivedFromLongUpdateIDStayWithinServerLimits(t *testing.T) {
	t.Parallel()
	for name, updateID := range map[string]string{
		"ascii at the limit":      strings.Repeat("k", protocol.MaxUpdateIDLength),
		"multibyte at the limit":  strings.Repeat("键", protocol.MaxUpdateIDLength),
		"over the run scoped one": strings.Repeat("k", 160),
	} {
		t.Run(name, func(t *testing.T) {
			ids := longIDCommands(t, updateID)
			for _, id := range ids {
				if n := utf8.RuneCountInString(id); n > idLimit(id) {
					t.Errorf("%q has %d characters, the limit is %d", id, n, idLimit(id))
				}
			}
			if len(slices.Compact(slices.Clone(ids))) != len(ids) {
				t.Errorf("duplicate IDs: %v", ids)
			}
			if !slices.Equal(ids, longIDCommands(t, updateID)) {
				t.Errorf("IDs are not deterministic")
			}
			if slices.Equal(ids, longIDCommands(t, updateID[:len(updateID)-utf8.RuneLen([]rune(updateID)[0])]+"z")) {
				t.Errorf("different UpdateIDs share IDs: %v", ids)
			}
		})
	}
}

// 没超限的 ID 逐字保持原样。上限按字符数计算：活动类 ID 191，接在 RunID 之后的 ID 154。
func TestIDsWithinServerLimitsAreUnchanged(t *testing.T) {
	t.Parallel()
	// "update:" + 144 + "#c1" = 154
	for name, updateID := range map[string]string{
		"short":     "u1",
		"ascii":     strings.Repeat("k", 144),
		"multibyte": strings.Repeat("键", 144), // 字节数超过上限，字符数没有
	} {
		t.Run(name, func(t *testing.T) {
			prefix := "update:" + updateID
			want := []string{prefix + "#a1", prefix + "#a2", prefix + "#c1", prefix + "#se1", prefix + "#x1", prefix + "/0#t1"}
			ids := longIDCommands(t, updateID)
			slices.Sort(want)
			if !slices.Equal(ids, want) {
				t.Fatalf("ids = %v\nwant  %v", ids, want)
			}
		})
	}
}
