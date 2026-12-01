package executiontest

import (
	"slices"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// RecoveryRunIDsContract 断言 ListRecoveryRunIDs 只返回有待处理任务的 Running Run：Scheduled Activity、open WFT、待调度
// WFT；只有到期事项（截止时间、timer、Started Activity 的超时、blocked）的 Run 与已结束的 Run 不返回。
func RecoveryRunIDsContract(t *testing.T, newManager func(t *testing.T) execution.ExecutionManager) {
	manager := newManager(t)
	now := contractNow.Add(time.Hour)
	past, future := now.Add(-time.Second), now.Add(time.Hour)
	f := dueFixture{t: t, manager: manager}

	f.newRun("run-deadline", &past, &past)
	f.newRun("run-timer", nil, nil)
	f.timer("run-timer", 3, past, execution.TimerStatusEnums.Scheduled)
	f.newRun("run-activity-started", nil, nil)
	f.startedActivity("run-activity-started", 5, now.Add(-2*time.Hour), 0)
	f.newRun("run-activity-scheduled", nil, nil)
	f.scheduledActivity("run-activity-scheduled", 5, now, &future, 0)
	f.newRun("run-open-wft", nil, nil)
	f.scheduleWorkflowTask("run-open-wft")
	// 信号已提交、WFT 还没调度（调度失败的窗口）：NeedsWorkflowTask。
	f.newRun("run-needs-wft", nil, nil)
	if _, err := manager.Append("run-needs-wft", "run-needs-wft", "run-needs-wft", history.NewWorkflowSignaledEvent("s", nil)); err != nil {
		t.Fatal(err)
	}
	f.newRun("run-blocked", nil, nil)
	f.failWorkflowTask("run-blocked", f.scheduleWorkflowTask("run-blocked"), time.Time{}, 0)
	// 已结束的 Run 即使留有 Scheduled Activity、待处理的 Signal 与 open WFT 也不返回：候选查询按 Run 状态过滤。
	f.newRun("run-closed", nil, nil)
	f.scheduledActivity("run-closed", 6, now, nil, 0)
	f.scheduleWorkflowTask("run-closed")
	if _, err := manager.Append("run-closed", "run-closed", "run-closed", history.NewWorkflowSignaledEvent("s", nil)); err != nil {
		t.Fatal(err)
	}
	f.closeRun("run-closed")

	got, err := manager.ListRecoveryRunIDs()
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"run-activity-scheduled", "run-needs-wft", "run-open-wft"}; !slices.Equal(got, want) {
		t.Fatalf("ListRecoveryRunIDs:\n got %v\nwant %v", got, want)
	}
}

// RunScanWithoutTotalContract 断言 SkipTotal 不计算 Total，按游标翻页仍覆盖每一个 Run。
func RunScanWithoutTotalContract(t *testing.T, newManager func(t *testing.T) execution.ExecutionManager) {
	manager := newManager(t)
	want := seedRunsSharingCreatedAt(t, manager)
	filter := execution.StoreListFilter{Statuses: []history.Status{history.StatusRunning}, Limit: 5, SkipTotal: true}
	var got []string
	for {
		page, err := manager.List(filter)
		if err != nil {
			t.Fatal(err)
		}
		if page.Total != 0 {
			t.Fatalf("SkipTotal must leave Total at 0, got %d", page.Total)
		}
		if len(page.Runs) == 0 {
			break
		}
		for _, run := range page.Runs {
			got = append(got, run.ID)
		}
		cursor := execution.CursorOf(page.Runs[len(page.Runs)-1])
		filter.After = &cursor
	}
	if !slices.Equal(got, want) {
		t.Fatalf("cursor scan:\n got %v\nwant %v", got, want)
	}
}
