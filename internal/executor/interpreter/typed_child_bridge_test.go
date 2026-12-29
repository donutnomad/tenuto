package interpreter

import (
	"encoding/json"
	"os"
	"slices"
	"testing"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
)

// ============================================
// 生成的子 Workflow 桥（ExecuteXxxChild）在解释器里的行为
// ============================================
// 被测程序是 docs/examples/child-workflow/payout 生成的 workflow.json：两个协程并发调用
// riskscreen.ExecuteRiskScreenChild，再调用 transfer.ExecuteTransferChild，按 out.Status 与失败类型分支。
// - Happy Path: 两个筛查子 Workflow 在同一批启动；输出字段按结构体解码，out.Status == "confirmed" 分支成立
// - Happy Path: Status 为其他值时走另一分支
// - Error Case: 子 Workflow 以 TransferDeclined 失败，workflow.IsApplicationError 分支成立
// - Error Case: 子 Workflow 被取消，Get 返回取消错误，父 Run 以 CancelWorkflow 结束
// - Edge Case: 同一份 History 逐批重放（每次 decide 都从头重放）命令一致，完整 History 再执行两次命令相同
// ============================================

func loadPayoutWorkflow(t *testing.T) *program.WorkflowConfig {
	t.Helper()
	data, err := os.ReadFile("../../../docs/examples/child-workflow/payout/workflow.json")
	if err != nil {
		t.Fatal(err)
	}
	var wf program.WorkflowConfig
	if err := json.Unmarshal(data, &wf); err != nil {
		t.Fatal(err)
	}
	return &wf
}

// startedChild 返回 childID 的 ChildWorkflowStarted 事件 ID。
func (s *cancelSim) startedChild(childID string) int64 {
	for _, event := range s.events {
		if event.ChildWorkflowStarted != nil && event.ChildWorkflowStarted.ChildID == childID {
			return event.ID
		}
	}
	s.t.Fatalf("child %s was never started", childID)
	return 0
}

func (s *cancelSim) completeChild(childID string, output map[string]any) {
	s.add(history.NewChildWorkflowCompletedEvent(childID, "child-run", s.startedChild(childID), output))
}

// runPayoutUntilTransfer 走到转账子 Workflow 启动，返回它的 Child ID。
func runPayoutUntilTransfer(t *testing.T) (*cancelSim, string) {
	t.Helper()
	sim := &cancelSim{t: t, wf: loadPayoutWorkflow(t)}
	sim.add(history.NewWorkflowStartedEvent(map[string]any{"payout_id": "p1", "from": "alice", "to": "bob", "amount": 100}, "", "", "", "", 0))
	screens := sim.decide()
	if len(screens) != 2 || screens[0].Type != history.CmdStartChildWorkflow || screens[1].Type != history.CmdStartChildWorkflow ||
		screens[0].WorkflowType != "custodian.risk-screen" || screens[1].WorkflowType != "custodian.risk-screen" {
		t.Fatalf("首批应并发启动两个筛查子 Workflow: %+v", screens)
	}
	if screens[0].Input["account"] != "alice" || screens[1].Input["account"] != "bob" {
		t.Fatalf("筛查输入 = %v / %v", screens[0].Input, screens[1].Input)
	}
	sim.completeChild(screens[0].ChildID, map[string]any{"verdict": "pass"})
	sim.completeChild(screens[1].ChildID, map[string]any{"verdict": "pass"})
	transfer := sim.decide()
	if len(transfer) != 1 || transfer[0].Type != history.CmdStartChildWorkflow || transfer[0].WorkflowType != "custodian.transfer" {
		t.Fatalf("筛查通过后应启动转账子 Workflow: %+v", transfer)
	}
	if transfer[0].Input["transfer_id"] != "p1" {
		t.Fatalf("转账输入 = %v", transfer[0].Input)
	}
	return sim, transfer[0].ChildID
}

func TestTypedChildBridgeBranchesOnOutputField(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		output map[string]any
		want   map[string]any
	}{
		{"confirmed", map[string]any{"status": "confirmed", "tx_id": "tx-p1"}, map[string]any{"result": "paid", "tx_id": "tx-p1"}},
		{"pending", map[string]any{"status": "pending_review", "tx_id": ""}, map[string]any{"result": "review", "tx_id": ""}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sim, transferID := runPayoutUntilTransfer(t)
			sim.completeChild(transferID, tc.output)
			done := sim.decide()
			complete, ok := findCompleteCmd(done)
			if !ok || len(done) != 1 {
				t.Fatalf("应完成父 Run: %+v", done)
			}
			if complete.Output["result"] != tc.want["result"] || complete.Output["tx_id"] != tc.want["tx_id"] {
				t.Fatalf("output = %v, want %v", complete.Output, tc.want)
			}
			assertReplayStable(t, sim)
		})
	}
}

func TestTypedChildBridgeFailureAndCancel(t *testing.T) {
	t.Parallel()
	t.Run("typed failure", func(t *testing.T) {
		sim, transferID := runPayoutUntilTransfer(t)
		sim.add(history.NewChildWorkflowFailedEvent(transferID, "child-run", sim.startedChild(transferID),
			protocol.Failure{Message: "amount over limit", Type: "TransferDeclined"}))
		done := sim.decide()
		complete, ok := findCompleteCmd(done)
		if !ok || complete.Output["result"] != "declined" {
			t.Fatalf("TransferDeclined 应走 declined 分支: %+v", done)
		}
		assertReplayStable(t, sim)
	})
	t.Run("cancelled", func(t *testing.T) {
		sim, transferID := runPayoutUntilTransfer(t)
		sim.add(history.NewChildWorkflowCancelledEvent(transferID, "child-run", sim.startedChild(transferID)))
		expectCommands(t, sim.decide(), "CancelWorkflow()")
		assertReplayStable(t, sim)
	})
}

// assertReplayStable 用完整 History 执行两次：重放不报非确定性，两次命令相同。
func assertReplayStable(t *testing.T, sim *cancelSim) {
	t.Helper()
	first, err := NewWorkflowExecutor(sim.wf, slices.Clone(sim.events)).Execute()
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	second, err := NewWorkflowExecutor(sim.wf, slices.Clone(sim.events)).Execute()
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if describe(first) != describe(second) {
		t.Fatalf("重放命令不一致: %q vs %q", describe(first), describe(second))
	}
}
