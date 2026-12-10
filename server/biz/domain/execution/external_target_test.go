package execution

import "testing"

// SetExternalTargetRunID 只改进行中的外部 Workflow 操作那一项，并经 setter 记进 patch（MySQL 写回 open_waits_json）；
// 同一个 Run 重复绑定不改动，别的等待项不受影响。
func TestSetExternalTargetRunID(t *testing.T) {
	state := &WorkflowExecutionState{OpenWaits: map[int64]WaitingState{
		5: {Type: WaitingExternalUpdate, ChildID: "entity", ScheduledEventID: 5},
		7: {Type: WaitingTimer, TimerID: "t", ScheduledEventID: 7},
	}}
	before := state.OpenWaits
	if !state.SetExternalTargetRunID(5, "run1") || ExternalTargetRunID(state, 5) != "run1" {
		t.Fatalf("bind = %+v", state.OpenWaits[5])
	}
	if before[5].ChildRunID != "" {
		t.Fatal("bind mutated the previous OpenWaits map")
	}
	if !state.patch.OpenWaits.IsPresent() {
		t.Fatal("bind is not recorded in the patch")
	}
	if state.SetExternalTargetRunID(5, "run1") {
		t.Fatal("rebinding the same run reported a change")
	}
	if state.SetExternalTargetRunID(7, "run1") || state.SetExternalTargetRunID(9, "run1") {
		t.Fatal("bound a wait that is not an external operation")
	}
}
