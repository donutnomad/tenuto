package schedules_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/clock/clocktest"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/domain/schedule"
	"github.com/donutnomad/tenuto/server/biz/usecase/schedules"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// ============================================
// SKIP 的不变式：固定种子的随机交错
// ============================================
// 多个副本的到期触发与手动触发共享存储，每一次仓储与执行域调用是一个步骤。调度器逐步挑一个调用放行、让它失败、让它
// 所在的操作在调用之前或之后退出；步骤之间 Run 结束、continue-as-new、被保留期回收，时间前进。每一步之后：
//   - 仍在运行的执行链最多一条；
//   - run_count 等于实际启动的次数。

type simVerdict int

const (
	simRun simVerdict = iota
	simFail
	simRunThenFail
	simCrashBefore
	simCrashAfter
)

type simCrash struct{}

var errSimUnavailable = errors.New("unavailable")

// simOp 是一个进行中的操作；它每次调用依赖之前停下来等调度器放行。
type simOp struct {
	name    string
	resume  chan simVerdict
	stopped chan bool // true 表示操作已结束
}

func (o *simOp) step(call func() error) error {
	o.stopped <- false
	switch <-o.resume {
	case simFail:
		return errSimUnavailable
	case simRunThenFail:
		return errors.Join(call(), errSimUnavailable)
	case simCrashBefore:
		panic(simCrash{})
	case simCrashAfter:
		_ = call()
		panic(simCrash{})
	}
	return call()
}

type simRunState struct {
	workflowID string
	running    bool
}

// simWorld 是执行域的模型：Run、每个 Workflow ID 的 current Run。
type simWorld struct {
	store   schedule.Repository
	runs    map[string]*simRunState
	current map[string]string
	next    int
	starts  int // 启动过的执行链数
}

func (w *simWorld) newRun(workflowID string) string {
	w.next++
	runID := fmt.Sprintf("run-%d", w.next)
	w.runs[runID] = &simRunState{workflowID: workflowID, running: true}
	w.current[workflowID] = runID
	return runID
}

// ids 返回满足 keep 的 Run ID，按创建顺序。
func (w *simWorld) ids(keep func(*simRunState) bool) []string {
	var result []string
	for i := 1; i <= w.next; i++ {
		id := fmt.Sprintf("run-%d", i)
		if run, ok := w.runs[id]; ok && keep(run) {
			result = append(result, id)
		}
	}
	return result
}

func (w *simWorld) status(runID string) (history.Status, error) {
	run, ok := w.runs[runID]
	if !ok {
		return "", execution.ErrRunNotFound
	}
	if run.running {
		return history.StatusRunning, nil
	}
	return history.StatusCompleted, nil
}

// simFirer 是一个操作看到的执行域：启动与启动记录原子提交，同一个 Workflow ID 返回已有的 Run。
type simFirer struct {
	world *simWorld
	op    *simOp
}

func (f simFirer) StartWorkflowForCron(_ context.Context, _, _, workflowID string, _ map[string]any, _ map[string]string, record execution.ScheduleStart) (runID string, err error) {
	err = f.op.step(func() error {
		w := f.world
		if current, ok := w.current[workflowID]; ok {
			runID = current
			return nil
		}
		record.WorkflowID, record.RunID = workflowID, fmt.Sprintf("run-%d", w.next+1)
		if err := w.store.RecordStart(record); err != nil {
			return err
		}
		runID = w.newRun(workflowID)
		w.starts++
		return nil
	})
	if err != nil {
		return "", err
	}
	return runID, nil
}

func (f simFirer) CronRunStarted(_, workflowID string) (runID string, err error) {
	err = f.op.step(func() error { runID = f.world.current[workflowID]; return nil })
	return runID, err
}

func (f simFirer) CurrentRunStatus(runID string) (status history.Status, err error) {
	err = f.op.step(func() error {
		run, ok := f.world.runs[runID]
		if !ok {
			return execution.ErrRunNotFound
		}
		status, err = f.world.status(f.world.current[run.workflowID])
		return err
	})
	return status, err
}

func (f simFirer) WorkflowRunStatus(_, workflowID string) (status history.Status, err error) {
	err = f.op.step(func() error {
		status, err = f.world.status(f.world.current[workflowID])
		return err
	})
	return status, err
}

// simRepo 让用例的仓储调用成为步骤。
type simRepo struct {
	schedule.Repository
	op *simOp
}

func (r simRepo) GetSchedule(namespace, id string) (result *schedule.Schedule, err error) {
	err = r.op.step(func() error { result, err = r.Repository.GetSchedule(namespace, id); return err })
	return result, err
}

func (r simRepo) ListDueSchedules(now time.Time) (result []*schedule.Schedule, err error) {
	err = r.op.step(func() error { result, err = r.Repository.ListDueSchedules(now); return err })
	return result, err
}

func (r simRepo) UpdateSchedule(entity *schedule.Schedule) error {
	return r.op.step(func() error { return r.Repository.UpdateSchedule(entity) })
}

func (r simRepo) UpdateScheduleNextRunAtCAS(entity *schedule.Schedule, old *time.Time) (advanced bool, err error) {
	err = r.op.step(func() error { advanced, err = r.Repository.UpdateScheduleNextRunAtCAS(entity, old); return err })
	return advanced && err == nil, err
}

// simCoverage 统计随机运行走到过的情形。
type simCoverage struct {
	starts, skipped, crashes, failures, reclaimedWhileRunning, concurrent, dropped int
}

func runSkipSimulation(t *testing.T, seed uint64, coverage *simCoverage) {
	rnd := rand.New(rand.NewPCG(seed, 0))
	store := memory.NewScheduleRepository()
	world := &simWorld{store: store, runs: map[string]*simRunState{}, current: map[string]string{}}
	clk := clocktest.NewFake(time.Date(2026, 11, 10, 9, 0, 30, 0, time.UTC))
	logger := slog.New(slog.DiscardHandler)
	created, err := schedules.NewUseCase(store, nil, clk, logger).Create(schedules.CreateRequest{
		WorkflowType: "wf", CronExpression: "* * * * *", OverlapPolicy: "SKIP",
	})
	if err != nil {
		t.Fatal(err)
	}

	var ops []*simOp
	var log []string
	note := func(format string, args ...any) { log = append(log, fmt.Sprintf(format, args...)) }
	wait := func(op *simOp) {
		if <-op.stopped {
			ops = slices.DeleteFunc(ops, func(other *simOp) bool { return other == op })
		}
	}
	spawn := func(name string, body func(*schedules.UseCase)) {
		op := &simOp{name: fmt.Sprintf("%s#%d", name, len(log)), resume: make(chan simVerdict), stopped: make(chan bool)}
		uc := schedules.NewUseCase(simRepo{store, op}, simFirer{world, op}, clk, logger)
		ops = append(ops, op)
		note("spawn %s", op.name)
		go func() {
			defer func() {
				if r := recover(); r != nil {
					if _, ok := r.(simCrash); !ok {
						panic(r)
					}
				}
				op.stopped <- true
			}()
			body(uc)
		}()
		wait(op)
	}
	grant := func(op *simOp, verdict simVerdict) {
		note("%s verdict=%d", op.name, verdict)
		op.resume <- verdict
		wait(op)
	}
	// 结束时放行所有剩下的操作
	defer func() {
		for len(ops) > 0 {
			grant(ops[0], simRun)
		}
	}()

	check := func() {
		t.Helper()
		running := world.ids(func(run *simRunState) bool { return run.running })
		stored, err := store.GetSchedule("default", created.ID)
		if err != nil {
			t.Fatal(err)
		}
		if len(running) > 1 || stored.RunCount != world.starts {
			t.Fatalf("seed %d: running chains = %v, run_count = %d, started = %d, record = (%s, %s)\n%s", seed, running,
				stored.RunCount, world.starts, stored.LastWorkflowID, stored.LastRunID, strings.Join(log, "\n"))
		}
	}

	for range 250 {
		switch choice := rnd.IntN(100); {
		case choice < 12 && len(ops) < 3:
			spawn("fire", func(uc *schedules.UseCase) { uc.FireDue(context.Background()) })
		case choice < 22 && len(ops) < 3:
			spawn("trigger", func(uc *schedules.UseCase) {
				_, _, err := uc.Trigger(context.Background(), "default", created.ID)
				if errors.Is(err, schedule.ErrOverlapSkipped) {
					coverage.skipped++
				}
			})
		case choice < 75 && len(ops) > 0:
			op := ops[rnd.IntN(len(ops))]
			if len(ops) > 1 {
				coverage.concurrent++
			}
			verdict := simRun
			switch fault := rnd.IntN(100); {
			case fault < 5:
				verdict, coverage.failures = simFail, coverage.failures+1
			case fault < 8:
				verdict, coverage.failures = simRunThenFail, coverage.failures+1
			case fault < 11:
				verdict, coverage.crashes = simCrashBefore, coverage.crashes+1
			case fault < 14:
				verdict, coverage.crashes = simCrashAfter, coverage.crashes+1
			}
			grant(op, verdict)
		case choice < 82:
			if live := world.ids(func(run *simRunState) bool { return run.running }); len(live) > 0 {
				run := world.runs[live[0]]
				run.running = false
				if rnd.IntN(3) == 0 {
					note("complete %s", live[0])
				} else {
					note("continue-as-new %s -> %s", live[0], world.newRun(run.workflowID))
				}
			}
		case choice < 90:
			if closed := world.ids(func(run *simRunState) bool { return !run.running }); len(closed) > 0 {
				id := closed[rnd.IntN(len(closed))]
				workflowID := world.runs[id].workflowID
				delete(world.runs, id)
				if world.current[workflowID] == id {
					delete(world.current, workflowID)
				} else if status, err := world.status(world.current[workflowID]); err == nil && status == history.StatusRunning {
					coverage.reclaimedWhileRunning++
				}
				note("reclaim %s", id)
			}
		default:
			advance := time.Duration(rnd.IntN(90)) * time.Second
			if rnd.IntN(20) == 0 {
				advance = 2 * time.Hour
			}
			clk.Advance(advance)
			note("advance %s", advance)
		}
		check()
	}
	for len(ops) > 0 {
		grant(ops[0], simRun)
		check()
	}
	stored, err := store.GetSchedule("default", created.ID)
	if err != nil {
		t.Fatal(err)
	}
	coverage.starts += world.starts
	coverage.dropped += int(stored.StartFailed)
}

func TestSkipKeepsOneRunningChainUnderRandomInterleavings(t *testing.T) {
	var coverage simCoverage
	for seed := range uint64(400) {
		runSkipSimulation(t, seed, &coverage)
		if t.Failed() {
			return
		}
	}
	t.Logf("%+v", coverage)
	if coverage.starts == 0 || coverage.skipped == 0 || coverage.crashes == 0 || coverage.failures == 0 ||
		coverage.reclaimedWhileRunning == 0 || coverage.concurrent == 0 || coverage.dropped == 0 {
		t.Fatalf("the simulation did not reach every case: %+v", coverage)
	}
}

// ============================================
// 确定性用例
// ============================================

type skipFixture struct {
	store *memory.ScheduleRepository
	world *simWorld
	clk   *clocktest.Fake
	id    string
}

func newSkipFixture(t *testing.T) *skipFixture {
	t.Helper()
	store := memory.NewScheduleRepository()
	f := &skipFixture{
		store: store, world: &simWorld{store: store, runs: map[string]*simRunState{}, current: map[string]string{}},
		clk: clocktest.NewFake(time.Date(2026, 11, 10, 9, 0, 30, 0, time.UTC)),
	}
	created, err := schedules.NewUseCase(store, nil, f.clk, slog.New(slog.DiscardHandler)).Create(schedules.CreateRequest{
		WorkflowType: "wf", CronExpression: "* * * * *", OverlapPolicy: "SKIP",
	})
	if err != nil {
		t.Fatal(err)
	}
	f.id = created.ID
	return f
}

// hookFirer 在第一次启动之前执行 beforeStart：另一个写入方插在 Overlap Policy 检查与启动之间。
type hookFirer struct {
	simFirer
	beforeStart func()
}

func (f *hookFirer) StartWorkflowForCron(ctx context.Context, namespace, workflowType, workflowID string, input map[string]any, attributes map[string]string, record execution.ScheduleStart) (string, error) {
	if hook := f.beforeStart; hook != nil {
		f.beforeStart = nil
		hook()
	}
	return f.simFirer.StartWorkflowForCron(ctx, namespace, workflowType, workflowID, input, attributes, record)
}

// useCase 返回不暂停在任何步骤上的用例。
func (f *skipFixture) useCase(t *testing.T, beforeStart func()) *schedules.UseCase {
	t.Helper()
	return f.useCaseOn(t, f.store, beforeStart)
}

func (f *skipFixture) useCaseOn(t *testing.T, repo schedule.Repository, beforeStart func()) *schedules.UseCase {
	t.Helper()
	op := &simOp{resume: make(chan simVerdict), stopped: make(chan bool)}
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	go func() {
		for {
			select {
			case <-done:
				return
			case <-op.stopped:
				op.resume <- simRun
			}
		}
	}()
	firer := &hookFirer{simFirer: simFirer{f.world, op}, beforeStart: beforeStart}
	return schedules.NewUseCase(repo, firer, f.clk, slog.New(slog.DiscardHandler))
}

func (f *skipFixture) assertOneChain(t *testing.T, runCount int) {
	t.Helper()
	stored, err := f.store.GetSchedule("default", f.id)
	if err != nil {
		t.Fatal(err)
	}
	running := f.world.ids(func(run *simRunState) bool { return run.running })
	if len(running) != 1 || stored.RunCount != runCount {
		t.Fatalf("running = %v, run_count = %d, want one running chain and run_count %d", running, stored.RunCount, runCount)
	}
}

// 执行链 continue-as-new 之后第一代被保留期回收：按 Workflow ID 仍找到运行中的一代，手动与到期触发都跳过。
func TestSkipSurvivesReclaimOfTheFirstGeneration(t *testing.T) {
	ctx := context.Background()
	f := newSkipFixture(t)
	uc := f.useCase(t, nil)
	workflowID, first, err := uc.Trigger(ctx, "default", f.id)
	if err != nil {
		t.Fatal(err)
	}
	f.world.runs[first].running = false
	f.world.newRun(workflowID)
	delete(f.world.runs, first)

	f.clk.Advance(time.Minute)
	uc.FireDue(ctx)
	if _, _, err := uc.Trigger(ctx, "default", f.id); !errors.Is(err, schedule.ErrOverlapSkipped) {
		t.Fatalf("trigger while the chain is running: err = %v, want ErrOverlapSkipped", err)
	}
	f.assertOneChain(t, 1)
}

// failingUpdateRepo 让 UpdateSchedule 全部失败。
type failingUpdateRepo struct{ schedule.Repository }

func (failingUpdateRepo) UpdateSchedule(*schedule.Schedule) error { return errSimUnavailable }

// 到期触发在启动与推进 next_run_at 之后的写入全部失败（等同于进程退出）：启动记录已随启动提交，下一个到期点不重叠。
func TestSkipRecordsTheStartTogetherWithTheRun(t *testing.T) {
	ctx := context.Background()
	f := newSkipFixture(t)
	f.clk.Advance(time.Minute)
	f.useCaseOn(t, failingUpdateRepo{f.store}, nil).FireDue(ctx)

	f.clk.Advance(time.Minute)
	f.useCase(t, nil).FireDue(ctx)
	f.assertOneChain(t, 1)
}

// 手动触发与到期触发各自判定过 Overlap Policy 之后，只有先提交的一方启动。
func TestSkipAllowsOnlyOneOfTriggerAndFire(t *testing.T) {
	ctx := context.Background()
	for _, name := range []string{"trigger first", "fire first"} {
		t.Run(name, func(t *testing.T) {
			f := newSkipFixture(t)
			f.clk.Advance(time.Minute)
			fire := func(uc *schedules.UseCase) { uc.FireDue(ctx) }
			var triggerErr error
			trigger := func(uc *schedules.UseCase) { _, _, triggerErr = uc.Trigger(ctx, "default", f.id) }
			outer, inner := fire, trigger
			if name == "fire first" {
				outer, inner = trigger, fire
			}
			// inner 在 outer 判定之后、启动之前跑完
			outer(f.useCase(t, func() { inner(f.useCase(t, nil)) }))
			f.assertOneChain(t, 1)
			if name == "fire first" && !errors.Is(triggerErr, schedule.ErrOverlapSkipped) {
				t.Fatalf("trigger that lost: err = %v, want ErrOverlapSkipped", triggerErr)
			}
		})
	}
}

// 记录里的 Workflow ID 落后于 Run ID（只写 Run ID 的旧版本副本启动过）或为空（升级时 Run 已回收）：按 Run ID 判断。
func TestSkipReadsLastRunIDWhenTheWorkflowIDIsStaleOrEmpty(t *testing.T) {
	ctx := context.Background()
	for _, lastWorkflowID := range []string{"", "schedule-old"} {
		t.Run(fmt.Sprintf("workflow_id=%q", lastWorkflowID), func(t *testing.T) {
			f := newSkipFixture(t)
			runID := f.world.newRun("schedule-by-old-replica")
			if err := f.store.RecordStart(execution.ScheduleStart{Namespace: "default", ScheduleID: f.id,
				WorkflowID: lastWorkflowID, RunID: runID, At: f.clk.Now()}); err != nil {
				t.Fatal(err)
			}
			uc := f.useCase(t, nil)
			if _, _, err := uc.Trigger(ctx, "default", f.id); !errors.Is(err, schedule.ErrOverlapSkipped) {
				t.Fatalf("err = %v, want ErrOverlapSkipped", err)
			}
			f.world.runs[runID].running = false
			if _, _, err := uc.Trigger(ctx, "default", f.id); err != nil {
				t.Fatal(err)
			}
			f.assertOneChain(t, 2)
		})
	}
}
