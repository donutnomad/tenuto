package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/clock/clocktest"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// newOverdueServer 用假时钟装配 Server；副本共用这只时钟，持久化的截止时间都相对 clk.Now()。
func newOverdueServer(t *testing.T) (*Server, execution.ExecutionManager, *clocktest.Fake) {
	t.Helper()
	mgr := memory.NewExecutionManager()
	srv, clk := newFakeClockServer(mgr, newTestTaskQueue(), newTestTaskQueue())
	t.Cleanup(srv.Stop)
	return srv, mgr, clk
}

// loseReplica 模拟副本永久下线：内存定时器随 Stop 消失，共享存储保留，由新 Server 作为扫描者接管。
func loseReplica(t *testing.T, srv *Server, mgr execution.ExecutionManager, clk *clocktest.Fake) *Server {
	t.Helper()
	srv.Stop()
	survivor := assembleServerWithClock(mgr, newTestTaskQueue(), newTestTaskQueue(), clk)
	t.Cleanup(survivor.Stop)
	return survivor
}

// armDue 是一轮扫描里到期事项的部分（armDueItems），返回挂上的事项数。
func armDue(t testing.TB, srv *Server) int {
	t.Helper()
	armed, err := srv.armDueItems(srv.clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	return armed
}

// advanceScanning 推进假时钟 d，期间像 leader 上的扫描器一样每 DefaultDueScanInterval 挂一轮到期事项（先扫描、再
// 推进）：窗口（dueScanLookahead）比间隔长，事项在到期前已挂上，到期时在 Advance 的 goroutine 里按截止时间触发。
func advanceScanning(t testing.TB, srv *Server, clk *clocktest.Fake, d time.Duration) {
	t.Helper()
	for d > 0 {
		step := min(d, DefaultDueScanInterval)
		armDue(t, srv)
		clk.Advance(step)
		d -= step
	}
}

// expireRunDeadlines 把 Run 还没有的执行截止时间与 Run 截止时间写成已过，测试随后直接触发超时处理（超时处理按持久化
// 的截止时间判定）。
func expireRunDeadlines(t testing.TB, mgr execution.ExecutionManager, runID string, now time.Time) {
	t.Helper()
	if err := mgr.RunInTx(func(tx execution.ExecutionTx) error {
		run, err := tx.GetRunForUpdate(runID)
		if err != nil {
			return err
		}
		return execution.RestoreRunTimeouts(tx, run, time.Millisecond, time.Millisecond, now.Add(-time.Second))
	}); err != nil {
		t.Fatal(err)
	}
}

// requireDueItem 断言到期索引里有这个事项（种类、Run、子项与截止时间都相同）。
func requireDueItem(t testing.TB, mgr execution.ExecutionManager, want execution.DueItem) {
	t.Helper()
	items, err := mgr.ListDueItems(want.Deadline, 1000)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range items {
		if item.Kind == want.Kind && item.RunID == want.RunID && item.ScheduledEventID == want.ScheduledEventID && item.Deadline.Equal(want.Deadline) {
			return
		}
	}
	t.Fatalf("due item %+v missing from %+v", want, items)
}

func historyLen(t *testing.T, mgr execution.ExecutionManager, runID string) int {
	t.Helper()
	history, err := mgr.GetEvents(runID)
	if err != nil {
		t.Fatal(err)
	}
	return len(history)
}

func completeRun(t *testing.T, srv *Server, mgr execution.ExecutionManager, runID string) {
	t.Helper()
	if err := srv.HandleWorkflowTaskCompleted(srv.WorkflowTaskContext(context.Background(), runID, currentWFTScheduledID(t, srv, runID)), runID, currentWFTScheduledID(t, srv, runID), []historypkg.Command{{Type: historypkg.CmdCompleteWorkflow}}, ""); err != nil {
		t.Fatal(err)
	}
	run, err := mgr.Get(runID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != historypkg.StatusCompleted {
		t.Fatalf("run must complete after takeover, got %s", run.Status)
	}
}

// advanceTo 把假时钟推进到 at；持久化的截止时间不变，由时间流逝让它到期。
func advanceTo(clk *clocktest.Fake, at time.Time) {
	clk.Advance(at.Sub(clk.Now()))
}

func timerDeadline(t *testing.T, mgr execution.ExecutionManager, runID string, schedID int64) time.Time {
	t.Helper()
	st, ok, err := mgr.GetTimerState(runID, schedID)
	if err != nil || !ok {
		t.Fatalf("timer state missing: ok=%v err=%v", ok, err)
	}
	return st.Deadline
}

// 提交 timer 的副本下线后，扫描者在截止时间触发它：窗口外不挂，进入窗口后挂上，截止时间之前不触发、到截止时间触发
// 一次；重复扫描不改动 History，Run 能完成。
func TestDueScannerFiresTimerOfStoppedReplicaOnTime(t *testing.T) {
	t.Parallel()
	srv, mgr, clk := newOverdueServer(t)
	runID, schedID := scheduleDurableTimer(t, srv, mgr, "run-due-timer", time.Hour)
	ref := timerRef{Kind: timerDurable, RunID: runID, ScheduledEventID: schedID}
	if timerArmed(srv, ref) {
		t.Fatal("the committing replica must leave a timer beyond the scan window to the scanner")
	}
	survivor := loseReplica(t, srv, mgr, clk)
	deadline := timerDeadline(t, mgr, runID, schedID)

	if got := armDue(t, survivor); got != 0 || timerArmed(survivor, ref) {
		t.Fatalf("a timer beyond the window must not be armed: armed=%d", got)
	}
	advanceTo(clk, deadline.Add(-dueScanLookahead+time.Millisecond))
	if got := armDue(t, survivor); got != 1 || !timerArmed(survivor, ref) {
		t.Fatalf("a timer within the window must be armed: armed=%d", got)
	}
	advanceTo(clk, deadline.Add(-time.Millisecond))
	if got := historyLen(t, mgr, runID); countEngineEvents(mustEvents(t, mgr, runID), historypkg.EventTimerFired) != 0 {
		t.Fatalf("timer fired before its deadline (history %d)", got)
	}
	advanceTo(clk, deadline)
	if got := countEngineEvents(mustEvents(t, mgr, runID), historypkg.EventTimerFired); got != 1 {
		t.Fatalf("expected 1 TimerFired at the deadline, got %d", got)
	}
	before := historyLen(t, mgr, runID)
	if got := armDue(t, survivor); got != 0 {
		t.Fatalf("a fired timer must leave the due index: armed=%d", got)
	}
	if got := historyLen(t, mgr, runID); got != before {
		t.Fatalf("repeat scan changed history: %d -> %d", before, got)
	}
	completeRun(t, survivor, mgr, runID)
}

// 窗口内到期的 timer 同时挂在提交副本（加速）与扫描者上，同一时刻触发：第二个事务判为已触发，只写一次 TimerFired。
func TestDueScannerAndCommittingReplicaFireTimerOnce(t *testing.T) {
	t.Parallel()
	srv, mgr, clk := newOverdueServer(t)
	runID, schedID := scheduleDurableTimer(t, srv, mgr, "run-due-timer-twice", 3*time.Second)
	ref := timerRef{Kind: timerDurable, RunID: runID, ScheduledEventID: schedID}
	if !timerArmed(srv, ref) {
		t.Fatal("the committing replica must arm a timer due within the scan window")
	}
	scanner := assembleServerWithClock(mgr, newTestTaskQueue(), newTestTaskQueue(), clk)
	t.Cleanup(scanner.Stop)
	if got := armDue(t, scanner); got != 1 {
		t.Fatalf("scanner armed %d due items, want 1", got)
	}
	advanceTo(clk, timerDeadline(t, mgr, runID, schedID))
	if got := countEngineEvents(mustEvents(t, mgr, runID), historypkg.EventTimerFired); got != 1 {
		t.Fatalf("expected 1 TimerFired from two triggers, got %d", got)
	}
	completeRun(t, srv, mgr, runID)
}

// 两个副本同时触发同一个已过期的 timer（各自的 goroutine），state 行锁下的判定只让一次生效。
func TestDueTimerConcurrentTriggersConvergeAcrossReplicas(t *testing.T) {
	t.Parallel()
	srv, mgr, clk := newOverdueServer(t)
	runID, schedID := scheduleDurableTimer(t, srv, mgr, "run-due-concurrent", time.Hour)
	first := loseReplica(t, srv, mgr, clk)
	second := assembleServerWithClock(mgr, newTestTaskQueue(), newTestTaskQueue(), clk)
	t.Cleanup(second.Stop)
	advanceTo(clk, timerDeadline(t, mgr, runID, schedID).Add(time.Minute))

	var wg sync.WaitGroup
	for _, replica := range []*Server{first, second, first, second} {
		wg.Go(func() { replica.handleTimerFired(context.Background(), runID, schedID) })
	}
	wg.Wait()
	if got := countEngineEvents(mustEvents(t, mgr, runID), historypkg.EventTimerFired); got != 1 {
		t.Fatalf("expected 1 TimerFired across replicas, got %d", got)
	}
	completeRun(t, first, mgr, runID)
}

// 已过期的事项（扫描者刚接手，例如 leader 切换）在扫描时立即触发。
func TestDueScannerFiresOverdueTimerImmediately(t *testing.T) {
	t.Parallel()
	srv, mgr, clk := newOverdueServer(t)
	runID, schedID := scheduleDurableTimer(t, srv, mgr, "run-due-overdue", time.Hour)
	srv.Stop()
	advanceTo(clk, timerDeadline(t, mgr, runID, schedID).Add(10*time.Second))
	survivor := loseReplica(t, srv, mgr, clk)
	// survivor 启动时的后台扫描（startFakeDueScan）与这一轮都可能先挂上它：不推进时钟就触发，而且只触发一次。
	scanDue(t, survivor)
	fired := func() int { return countEngineEvents(mustEvents(t, mgr, runID), historypkg.EventTimerFired) }
	waitFor(t, "overdue timer fired", func() bool { return fired() > 0 })
	completeRun(t, survivor, mgr, runID)
	if got := fired(); got != 1 {
		t.Fatalf("overdue timer fired %d times, want 1", got)
	}
}

// 持有 Activity 超时的副本下线后，扫描者按到期列（最早生效的超时）在截止时间让它超时一次。
func TestDueScannerTakesOverActivityTimeout(t *testing.T) {
	t.Parallel()
	srv, mgr, clk := newOverdueServer(t)
	const runID = "run-due-activity"
	seedRunningWorkflowWithActivity(t, srv, mgr, runID)
	if err := srv.HandleWorkflowTaskCompleted(srv.WorkflowTaskContext(context.Background(), runID, currentWFTScheduledID(t, srv, runID)), runID, currentWFTScheduledID(t, srv, runID), []historypkg.Command{{
		Type: historypkg.CmdScheduleActivity, ActivityID: "step", ActivityType: "slow", StartToCloseTimeout: time.Hour,
		RetryPolicy: retryPolicy(1, time.Second),
	}}, ""); err != nil {
		t.Fatal(err)
	}
	states, _ := mgr.ListActivityStates(runID)
	if len(states) != 1 {
		t.Fatalf("want 1 activity state, got %d", len(states))
	}
	st := states[0]
	if err := srv.HandleActivityStarted(runID, st.ScheduledEventID, st.Attempt, st.Stamp, time.Hour, 0); err != nil {
		t.Fatal(err)
	}
	survivor := loseReplica(t, srv, mgr, clk)
	started, _, _ := mgr.GetActivityState(runID, st.ScheduledEventID)
	deadline := started.StartedTime.Add(time.Hour)

	advanceScanning(t, survivor, clk, deadline.Sub(clk.Now())-time.Millisecond)
	if current, _, _ := mgr.GetActivityState(runID, st.ScheduledEventID); current.IsTerminal() {
		t.Fatal("activity timed out before its deadline")
	}
	advanceScanning(t, survivor, clk, time.Millisecond)
	current, _, _ := mgr.GetActivityState(runID, st.ScheduledEventID)
	if !current.IsTerminal() {
		t.Fatalf("expected terminal activity at the deadline, got %s", current.Status)
	}
	if got := countEngineEvents(mustEvents(t, mgr, runID), historypkg.EventActivityTimedOut); got != 1 {
		t.Fatalf("expected 1 ActivityTimedOut, got %d", got)
	}
	before := historyLen(t, mgr, runID)
	if got := armDue(t, survivor); got != 0 {
		t.Fatalf("a closed activity must leave the due index: armed=%d", got)
	}
	survivor.handleActivityTimeoutDue(runID, st.ScheduledEventID)
	if got := historyLen(t, mgr, runID); got != before {
		t.Fatalf("a late trigger changed history: %d -> %d", before, got)
	}
	completeRun(t, survivor, mgr, runID)
}

// 心跳推后了 Activity 的超时：扫描者按旧截止时间挂上的触发判为未到期、不写入，下一轮按新的到期列重挂。
func TestDueScannerActivityHeartbeatPushesTimeout(t *testing.T) {
	t.Parallel()
	srv, mgr, clk := newOverdueServer(t)
	const runID = "run-due-heartbeat"
	seedRunningWorkflowWithActivity(t, srv, mgr, runID)
	if err := srv.HandleWorkflowTaskCompleted(srv.WorkflowTaskContext(context.Background(), runID, currentWFTScheduledID(t, srv, runID)), runID, currentWFTScheduledID(t, srv, runID), []historypkg.Command{{
		Type: historypkg.CmdScheduleActivity, ActivityID: "step", ActivityType: "slow", StartToCloseTimeout: time.Hour,
		HeartbeatTimeout: 10 * time.Second, RetryPolicy: retryPolicy(1, time.Second),
	}}, ""); err != nil {
		t.Fatal(err)
	}
	st := mustActivityStates(t, mgr, runID)[0]
	if err := srv.HandleActivityStarted(runID, st.ScheduledEventID, st.Attempt, st.Stamp, time.Hour, 0); err != nil {
		t.Fatal(err)
	}
	survivor := loseReplica(t, srv, mgr, clk)
	advanceTo(clk, clk.Now().Add(7*time.Second))
	if got := armDue(t, survivor); got != 1 {
		t.Fatalf("heartbeat timeout within the window: armed=%d", got)
	}
	if err := survivor.HandleActivityHeartbeat(runID, st.ScheduledEventID, st.Attempt, st.Stamp, map[string]any{"p": 1}); err != nil {
		t.Fatal(err)
	}
	clk.Advance(3 * time.Second) // 旧的截止时间到了：触发判为未到期
	if current, _, _ := mgr.GetActivityState(runID, st.ScheduledEventID); current.IsTerminal() {
		t.Fatal("a heartbeat-extended activity timed out at the stale deadline")
	}
	advanceScanning(t, survivor, clk, 7*time.Second)
	if current, _, _ := mgr.GetActivityState(runID, st.ScheduledEventID); !current.IsTerminal() {
		t.Fatalf("activity must time out at the extended deadline, got %s", current.Status)
	}
}

func mustActivityStates(t *testing.T, mgr execution.ExecutionManager, runID string) []*execution.ActivityState {
	t.Helper()
	states, err := mgr.ListActivityStates(runID)
	if err != nil || len(states) == 0 {
		t.Fatalf("activity states: %v (err %v)", states, err)
	}
	return states
}

// 带 RetryPolicy 的 Activity 超过 ScheduleToClose：扫描者只让它失败一次，正在运行的 attempt 被关闭、不产生新 attempt。
func TestDueScannerScheduleToCloseEndsRetries(t *testing.T) {
	t.Parallel()
	srv, mgr, clk := newOverdueServer(t)
	const runID = "run-due-s2c-retry"
	seedRunningWorkflowWithActivity(t, srv, mgr, runID)
	if err := srv.HandleWorkflowTaskCompleted(srv.WorkflowTaskContext(context.Background(), runID, currentWFTScheduledID(t, srv, runID)), runID, currentWFTScheduledID(t, srv, runID), []historypkg.Command{{
		Type: historypkg.CmdScheduleActivity, ActivityID: "step", ActivityType: "slow", ScheduleToCloseTimeout: time.Hour,
		RetryPolicy: retryPolicy(0, time.Minute),
	}}, ""); err != nil {
		t.Fatal(err)
	}
	st := mustActivityStates(t, mgr, runID)[0]
	if err := srv.HandleActivityStarted(runID, st.ScheduledEventID, 1, st.Stamp, 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := srv.HandleActivityFailed(context.Background(), runID, st.ScheduledEventID, 1, st.Stamp, protocol.Failure{Message: "boom"}); err != nil {
		t.Fatal(err)
	}
	retried, _, _ := mgr.GetActivityState(runID, st.ScheduledEventID)
	if retried.Attempt != 2 {
		t.Fatalf("attempt = %d, want 2", retried.Attempt)
	}
	if err := srv.HandleActivityStarted(runID, st.ScheduledEventID, 2, retried.Stamp, 0, 0); err != nil {
		t.Fatal(err)
	}
	survivor := loseReplica(t, srv, mgr, clk)

	current, _, _ := mgr.GetActivityState(runID, st.ScheduledEventID)
	advanceScanning(t, survivor, clk, current.ScheduledTime.Add(time.Hour).Sub(clk.Now()))
	closed, _, _ := mgr.GetActivityState(runID, st.ScheduledEventID)
	if !closed.IsTerminal() || closed.Attempt != 2 || closed.Stamp != current.Stamp {
		t.Fatalf("closed state = %+v, want terminal attempt 2 with unchanged stamp", closed)
	}
	history := mustEvents(t, mgr, runID)
	if got := countEngineEvents(history, historypkg.EventActivityTimedOut); got != 1 {
		t.Fatalf("expected 1 ActivityTimedOut, got %d", got)
	}
	if got := countEngineEvents(history, historypkg.EventActivityFailed); got != 1 {
		t.Fatalf("expected 1 ActivityFailed, got %d", got)
	}
	if got := countEngineEvents(history, historypkg.EventActivityAttemptFailed); got != 1 {
		t.Fatalf("expected only the worker failure as ActivityAttemptFailed, got %d", got)
	}
	completeRun(t, survivor, mgr, runID)
}

// Run 的执行截止时间与 Run 截止时间由扫描者在截止时间触发；之前不触发，之后不再读出。
func TestDueScannerFiresRunDeadlines(t *testing.T) {
	t.Parallel()
	for name, setDeadline := range map[string]func(*execution.Run, time.Time){
		"execution timeout": func(run *execution.Run, at time.Time) { run.DeadlineAt = &at },
		"run timeout":       func(run *execution.Run, at time.Time) { run.RunDeadlineAt = &at },
	} {
		t.Run(name, func(t *testing.T) {
			srv, mgr, clk := newOverdueServer(t)
			deadline := clk.Now().Add(time.Hour)
			run := &execution.Run{ID: "run-due-deadline", WorkflowID: "wf", WorkflowType: "wf", Status: historypkg.StatusRunning, CreatedAt: clk.Now()}
			setDeadline(run, deadline)
			if err := mgr.RunInTx(func(tx execution.ExecutionTx) error { return tx.CreateRun(WithRootBranch(run)) }); err != nil {
				t.Fatal(err)
			}
			survivor := loseReplica(t, srv, mgr, clk)

			advanceScanning(t, survivor, clk, time.Hour-time.Millisecond)
			if current, _ := mgr.Get(run.ID); current.Status != historypkg.StatusRunning {
				t.Fatalf("run closed before its deadline: %s", current.Status)
			}
			// 提前到达的触发（例如时钟偏差）判为未到期。
			survivor.handleRunTimeout(run.ID)
			survivor.handleWorkflowTimeout(run.ID)
			if current, _ := mgr.Get(run.ID); current.Status != historypkg.StatusRunning {
				t.Fatalf("an early trigger closed the run: %s", current.Status)
			}
			advanceScanning(t, survivor, clk, time.Millisecond)
			if current, _ := mgr.Get(run.ID); current.Status != historypkg.StatusFailed {
				t.Fatalf("expected failed run at the deadline, got %s", current.Status)
			}
			if got := armDue(t, survivor); got != 0 {
				t.Fatalf("a closed run must leave the due index: armed=%d", got)
			}
		})
	}
}

// WFT 失败让 Run 进入 blocked：重试时刻写进 workflow_task_retry_at，提交副本下线后由扫描者在到期时调度重试的 WFT；
// 退避期间到达的 Signal 不调度（review2-interactions M2 的回归），由这次重试一并处理。
func TestDueScannerReschedulesBlockedRunAtRetryAt(t *testing.T) {
	t.Parallel()
	srv, mgr, clk := newOverdueServer(t)
	srv.wftBackoffBase = time.Minute
	srv.wftBackoffCap = time.Minute
	const runID = "run-due-wft-retry"
	seedRunningWorkflowWithActivity(t, srv, mgr, runID)
	if err := srv.HandleWorkflowTaskFailed(srv.WorkflowTaskContext(context.Background(), runID, currentWFTScheduledID(t, srv, runID)), runID, currentWFTScheduledID(t, srv, runID), historypkg.WorkflowTaskFailedCauseNonDeterministic, "boom"); err != nil {
		t.Fatal(err)
	}
	state, err := mgr.GetWorkflowExecutionState(runID)
	if err != nil {
		t.Fatal(err)
	}
	if !state.Blocked.Blocked || state.WorkflowTaskRetryAt == nil || !state.WorkflowTaskRetryAt.Equal(execution.DueTime(*state.WorkflowTask.LastFailedAt).Add(time.Minute)) {
		t.Fatalf("blocked=%v retry at %v, want failure time + 1m", state.Blocked.Blocked, state.WorkflowTaskRetryAt)
	}
	retryAt := *state.WorkflowTaskRetryAt
	if timerArmed(srv, timerRef{Kind: timerWorkflowTaskRetry, RunID: runID}) {
		t.Fatal("a retry beyond the scan window must be left to the scanner")
	}
	survivor := loseReplica(t, srv, mgr, clk)
	// 扫描者的退避参数与写入时不同：重试时刻以持久化的值为准。
	survivor.wftBackoffBase = time.Hour
	survivor.wftBackoffCap = time.Hour

	if _, err := survivor.SignalWorkflow(context.Background(), "", "", runID, "approve", "", nil); err != nil {
		t.Fatal(err)
	}
	advanceScanning(t, survivor, clk, retryAt.Sub(clk.Now())-time.Millisecond)
	if state, _ := mgr.GetWorkflowExecutionState(runID); state.OpenWorkflowTaskEventID != 0 || !state.Blocked.Blocked {
		t.Fatalf("a workflow task was scheduled during the backoff: open=%d blocked=%v", state.OpenWorkflowTaskEventID, state.Blocked.Blocked)
	}
	advanceScanning(t, survivor, clk, time.Millisecond)
	state, _ = mgr.GetWorkflowExecutionState(runID)
	if state.OpenWorkflowTaskEventID == 0 || state.Blocked.Blocked || state.WorkflowTaskRetryAt != nil {
		t.Fatalf("retry at %v: open=%d blocked=%v retry_at=%v", retryAt, state.OpenWorkflowTaskEventID, state.Blocked.Blocked, state.WorkflowTaskRetryAt)
	}
	before := historyLen(t, mgr, runID)
	if got := armDue(t, survivor); got != 0 {
		t.Fatalf("a scheduled retry must leave the due index: armed=%d", got)
	}
	survivor.handleWorkflowTaskRetryFired(context.Background(), runID)
	if got := historyLen(t, mgr, runID); got != before {
		t.Fatalf("a late retry trigger changed history: %d -> %d", before, got)
	}
	completeRun(t, survivor, mgr, runID)
}

// 窗口内到期的 WFT 失败退避由失败的副本挂加速 timer，到期调度重试。
func TestCommittingReplicaArmsNearWorkflowTaskRetry(t *testing.T) {
	t.Parallel()
	srv, mgr, clk := newOverdueServer(t)
	srv.wftBackoffBase = time.Second
	srv.wftBackoffCap = time.Second
	const runID = "run-near-wft-retry"
	seedRunningWorkflowWithActivity(t, srv, mgr, runID)
	if err := srv.HandleWorkflowTaskFailed(srv.WorkflowTaskContext(context.Background(), runID, currentWFTScheduledID(t, srv, runID)), runID, currentWFTScheduledID(t, srv, runID), historypkg.WorkflowTaskFailedCauseNonDeterministic, "boom"); err != nil {
		t.Fatal(err)
	}
	if !timerArmed(srv, timerRef{Kind: timerWorkflowTaskRetry, RunID: runID}) {
		t.Fatal("a retry within the scan window must be armed on the committing replica")
	}
	clk.Advance(time.Second)
	if state, _ := mgr.GetWorkflowExecutionState(runID); state.OpenWorkflowTaskEventID == 0 {
		t.Fatal("the near retry did not schedule a workflow task")
	}
}

// ConfigError 暂停的 Run：退避到期的触发不调度 WFT，并清掉重试时刻（不再排在到期索引的队头，也不进缺到期列的现算）；
// set-policy 恢复照常调度。
func TestDueScannerSkipsConfigErrorRun(t *testing.T) {
	t.Parallel()
	srv, mgr, clk := newOverdueServer(t)
	srv.wftBackoffBase = time.Minute
	srv.wftBackoffCap = time.Minute
	const runID = "run-due-config-error"
	seedRunningWorkflowWithActivity(t, srv, mgr, runID)
	if err := srv.HandleWorkflowTaskFailed(srv.WorkflowTaskContext(context.Background(), runID, currentWFTScheduledID(t, srv, runID)), runID, currentWFTScheduledID(t, srv, runID), historypkg.WorkflowTaskFailedCauseNonDeterministic, "boom"); err != nil {
		t.Fatal(err)
	}
	survivor := loseReplica(t, srv, mgr, clk)
	if err := mgr.RunInTx(func(tx execution.ExecutionTx) error {
		current, err := tx.GetRunForUpdate(runID)
		if err != nil {
			return err
		}
		return execution.PauseRun(tx, current, "contract mismatch")
	}); err != nil {
		t.Fatal(err)
	}
	advanceScanning(t, survivor, clk, time.Minute)
	state, _ := mgr.GetWorkflowExecutionState(runID)
	if state.OpenWorkflowTaskEventID != 0 {
		t.Fatalf("config-error run got a workflow task: open=%d", state.OpenWorkflowTaskEventID)
	}
	if !state.Blocked.Blocked || state.WorkflowTaskRetryAt != nil {
		t.Fatalf("config-error run after its retry came due: blocked=%v retry_at=%v, want blocked with the retry cleared", state.Blocked.Blocked, state.WorkflowTaskRetryAt)
	}
	if got := armDue(t, survivor); got != 0 {
		t.Fatalf("a paused run still occupies the due index: armed=%d", got)
	}
	if _, err := survivor.SetRunPolicy(context.Background(), "default", runID, execution.RunPolicyPinned); err != nil {
		t.Fatal(err)
	}
	if state, _ := mgr.GetWorkflowExecutionState(runID); state.OpenWorkflowTaskEventID == 0 || state.Blocked.Blocked {
		t.Fatalf("set-policy resume did not schedule a workflow task: open=%d blocked=%v", state.OpenWorkflowTaskEventID, state.Blocked.Blocked)
	}
}

// timerReadCounter 统计每个 Run 的 GetTimerState 次数：handleTimerFired 每次执行读一次，用来数 handler 跑了几次。
type timerReadCounter struct {
	execution.ExecutionManager
	mu    sync.Mutex
	reads map[string]int
}

func (c *timerReadCounter) GetTimerState(runID string, scheduledEventID int64) (*execution.TimerState, bool, error) {
	c.mu.Lock()
	c.reads[runID]++
	c.mu.Unlock()
	return c.ExecutionManager.GetTimerState(runID, scheduledEventID)
}

func (c *timerReadCounter) count(runID string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reads[runID]
}

// 触发槽位全部占满时（积压）多轮扫描读到同一批已过期的事项：在途的事项不再挂第二次，槽位空出之后每个事项的 handler
// 只跑一次；排队时记槽位满的计数。
func TestDueScannerDoesNotRearmItemsWaitingForATriggerSlot(t *testing.T) {
	t.Parallel()
	srv, mgr, clk := newOverdueServer(t)
	runs := []string{"run-backlog-1", "run-backlog-2", "run-backlog-3"}
	schedIDs := map[string]int64{}
	for _, runID := range runs {
		_, schedIDs[runID] = scheduleDurableTimer(t, srv, mgr, runID, time.Hour)
	}
	srv.Stop()
	advanceTo(clk, timerDeadline(t, mgr, runs[0], schedIDs[runs[0]]).Add(time.Minute))

	providers, collect := newMetricProbe(t)
	counter := &timerReadCounter{ExecutionManager: mgr, reads: map[string]int{}}
	// assembleServerWithClock 装配完就扫描一轮，槽位还空着时事项会直接触发；这里不带它的扫描，先占满槽位。
	deps := assembleServerDeps(counter, newTestTaskQueue(), QueueActivityRouter{Queue: newTestTaskQueue()})
	deps.Clock = clk
	scanner := NewServer(deps, WithTelemetry(providers))
	t.Cleanup(scanner.Stop)
	for range dueFireConcurrency {
		scanner.dueFireSlots <- struct{}{}
	}
	for range 5 {
		armDue(t, scanner)
	}
	waitFor(t, "every overdue item waiting for a slot", func() bool { return scanner.dueInFlight.len() == len(runs) })
	for range 5 {
		armDue(t, scanner)
	}
	for range dueFireConcurrency {
		<-scanner.dueFireSlots
	}
	waitFor(t, "every timer fired", func() bool {
		for _, runID := range runs {
			if countEngineEvents(mustEvents(t, mgr, runID), historypkg.EventTimerFired) != 1 {
				return false
			}
		}
		return scanner.dueInFlight.len() == 0
	})
	for _, runID := range runs {
		if got := counter.count(runID); got != 1 {
			t.Errorf("handler ran %d times for %s, want 1", got, runID)
		}
	}
	if got := sumInt64(t, collect(), dueFireSaturatedMetric, "", ""); got != int64(len(runs)) {
		t.Errorf("%s = %d, want %d", dueFireSaturatedMetric, got, len(runs))
	}
}

// 已 started 的 WFT 的 start-to-close 超时由扫描者按 workflow_task_timeout_at 接手：提交副本（领取 WFT 的副本）在窗口外
// 不挂；扫描者在截止时间记超时并同事务调度下一个 WFT；迟到的触发不再写入。
func TestDueScannerTakesOverWorkflowTaskTimeout(t *testing.T) {
	t.Parallel()
	mgr := memory.NewExecutionManager()
	clk := clocktest.NewFake(testClockStart)
	holder := assembleServerWithClock(mgr, &ackRecordingQueue{}, newTestTaskQueue(), clk)
	scanner := assembleServerWithClock(mgr, &ackRecordingQueue{}, newTestTaskQueue(), clk)
	t.Cleanup(scanner.Stop)
	runID, lease := startPolledWorkflowTask(t, holder, "wft-timeout-takeover")
	ref := workflowTaskTimeoutRef(runID, lease.Task.ScheduledEventID)
	if timerArmed(holder, ref) {
		t.Fatal("the polling replica must leave a timeout beyond the scan window to the scanner")
	}
	holder.Stop()

	advanceScanning(t, scanner, clk, testWorkflowTaskTimeout-time.Millisecond)
	if got := countWorkflowTaskTimeouts(t, mgr, runID); got != 0 {
		t.Fatalf("workflow task timed out before its deadline: %d", got)
	}
	advanceScanning(t, scanner, clk, time.Millisecond)
	if got := countWorkflowTaskTimeouts(t, mgr, runID); got != 1 {
		t.Fatalf("WorkflowTaskTimedOut = %d at the deadline, want 1", got)
	}
	if state, _ := mgr.GetWorkflowExecutionState(runID); state.OpenWorkflowTaskEventID == 0 || state.OpenWorkflowTaskEventID == lease.Task.ScheduledEventID {
		t.Fatalf("the timeout must schedule the next workflow task in the same transaction: open=%d", state.OpenWorkflowTaskEventID)
	}
	advanceScanning(t, scanner, clk, DefaultDueScanInterval)
	scanner.handleWorkflowTaskTimeoutFired(context.Background(), runID, lease.Task.ScheduledEventID)
	if got := countWorkflowTaskTimeouts(t, mgr, runID); got != 1 {
		t.Fatalf("WorkflowTaskTimedOut = %d after repeated triggers, want 1", got)
	}
}

// failingRecoveryManager 让启动恢复的候选查询失败（数据库不可用等）。
type failingRecoveryManager struct{ execution.ExecutionManager }

func (failingRecoveryManager) ListRecoveryRunIDs() ([]string, error) {
	return nil, errors.New("recovery query failed")
}

// 启动恢复失败不影响定时：重启的副本没有重建任何进程内 timer，到期事项仍由扫描者按到期列在截止时间触发（T2）。
func TestStartupRecoveryFailureDoesNotDelayTimers(t *testing.T) {
	t.Parallel()
	srv, mgr, clk := newOverdueServer(t)
	runID, schedID := scheduleDurableTimer(t, srv, mgr, "run-due-recovery-failed", time.Minute)
	srv.Stop()
	restarted := assembleServerWithClock(failingRecoveryManager{mgr}, newTestTaskQueue(), newTestTaskQueue(), clk)
	t.Cleanup(restarted.Stop)
	if err := restarted.RecoverRunningWorkflows(context.Background()); err == nil {
		t.Fatal("startup recovery must report the failed query")
	}
	advanceScanning(t, restarted, clk, timerDeadline(t, mgr, runID, schedID).Sub(clk.Now()))
	if got := countEngineEvents(mustEvents(t, mgr, runID), historypkg.EventTimerFired); got != 1 {
		t.Fatalf("expected the timer to fire at its deadline despite the failed recovery, got %d TimerFired", got)
	}
}

// 一轮扫描挂上全部到期的事项，触发让 Run 离开 Running 不影响其余事项。
func TestDueScannerFiresManyOverdueRuns(t *testing.T) {
	t.Parallel()
	srv, mgr, clk := newOverdueServer(t)
	const total = 2*runScanPageSize + 50
	expired := clk.Now().Add(-time.Minute)
	for i := range total {
		run := &execution.Run{
			ID: fmt.Sprintf("run-due-page-%04d", i), WorkflowID: fmt.Sprintf("wf-due-page-%04d", i), WorkflowType: fmt.Sprintf("wf-due-page-%04d", i),
			Status: historypkg.StatusRunning, CreatedAt: clk.Now(), RunDeadlineAt: &expired,
		}
		if err := mgr.RunInTx(func(tx execution.ExecutionTx) error { return tx.CreateRun(WithRootBranch(run)) }); err != nil {
			t.Fatal(err)
		}
	}
	if got := armDue(t, srv); got != total {
		t.Fatalf("one scan must arm every overdue run: armed %d of %d", got, total)
	}
	waitFor(t, "every overdue run closed", func() bool {
		running, err := runsByStatus(mgr, historypkg.StatusRunning)
		return err == nil && len(running) == 0
	})
}

// stalledWorkflowQueue 模拟分区 owner 失联：Workflow 队列的入队没有应答，直到 ctx 结束。
type stalledWorkflowQueue struct {
	*testTaskQueue
	stalled atomic.Int32
}

func (q *stalledWorkflowQueue) Enqueue(ctx context.Context, _ protocol.Task) error {
	q.stalled.Add(1)
	<-ctx.Done()
	return ctx.Err()
}

func (q *stalledWorkflowQueue) EnqueueSticky(ctx context.Context, _ string, task protocol.Task) error {
	return q.Enqueue(ctx, task)
}

// 提交后的快路径在 TaskQ owner 失联时入队没有应答：触发 handler 持有的槽位（dueFireConcurrency）不能因此被占住，
// 否则其余到期事项全部等不到槽位，Timer 在 owner 恢复之前都不触发。入队有期限（dispatchTimeout），到期按入队失败处理。
func TestDueScannerFiresTimersWhileEnqueueStalls(t *testing.T) {
	t.Parallel()
	srv, mgr, clk := newOverdueServer(t)
	var runs []string
	schedIDs := map[string]int64{}
	for i := range dueFireConcurrency + 4 {
		runID := fmt.Sprintf("run-stalled-enqueue-%d", i)
		runs = append(runs, runID)
		// 每个 Run 有自己的 Workflow ID：触发 handler 按 (namespace, workflowID) 串行，共用一个 ID 会让它们排队等同一把锁。
		createStartedRunForTest(t, mgr, &execution.Run{ID: runID, WorkflowID: runID, WorkflowType: "wf", Status: historypkg.StatusRunning, CreatedAt: time.Now()})
		appendOpenWorkflowTaskForTest(t, mgr, runID)
		wftID := currentWFTScheduledID(t, srv, runID)
		if err := srv.HandleWorkflowTaskCompleted(srv.WorkflowTaskContext(context.Background(), runID, wftID), runID, wftID, []historypkg.Command{{
			Type: historypkg.CmdScheduleTimer, TimerID: "sleep-1", Delay: time.Hour,
		}}, ""); err != nil {
			t.Fatal(err)
		}
		states, _ := mgr.ListTimerStates(runID)
		schedIDs[runID] = states[0].ScheduledEventID
	}
	srv.Stop()
	advanceTo(clk, timerDeadline(t, mgr, runs[0], schedIDs[runs[0]]).Add(time.Minute))

	stalled := &stalledWorkflowQueue{testTaskQueue: newTestTaskQueue()}
	scanner := assembleServerWithClock(mgr, stalled, newTestTaskQueue(), clk)
	t.Cleanup(scanner.Stop)
	armDue(t, scanner)

	deadline := time.Now().Add(4 * dispatchTimeout)
	for _, runID := range runs {
		for countEngineEvents(mustEvents(t, mgr, runID), historypkg.EventTimerFired) != 1 {
			if time.Now().After(deadline) {
				t.Fatalf("timer of %s not fired: %d enqueues are stalled and hold the %d trigger slots", runID, stalled.stalled.Load(), dueFireConcurrency)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}
