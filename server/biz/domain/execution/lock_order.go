package execution

import (
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync/atomic"
	"testing"
)

// ============================================
// 锁顺序
// ============================================
// 一个事务里的行锁按层级获取，两个事务按同一顺序取锁就不会互相等待成环：
//
//   - L1：Run 的 execution state 行。事务对 Run 的 History 追加、Run 行读写都先取它。
//   - L2：Run 的 Activity / timer / child state 行与缓冲事件行（tenuto_buffered_events，只在持有这个 Run 的 L1 之后
//     访问）。事务若要取同一个 Run 的 L1，必须先取 L1；持有任何 Run 的
//     L2 之后不再取另一个已存在 Run 的 L1。只取 L2 的事务（Activity 心跳）只持有这一种行。
//   - L3：Run 的投递意图（outbox，tenuto_run_tasks）行。持有 L3 之后不再取任何已存在 Run 的 L1；取 L2 只允许
//     本事务已持有 L1 的 Run 与本事务创建的 Run：同一 Run 的 L1 已让写它的事务串行，扫描器与快路径的单语句 UPDATE
//     不在事务里、只持有一行 outbox、不等其它锁，构不成环。事务通常在末尾写投递意图。
//
// 一个事务对多个已存在的 Run 取 L1 时，先用 ExecutionTx.LockRuns 声明顺序：子 Workflow 关闭向父 Run 传播时
// 先子后父（ChildThenParent），同一 Workflow 的多个 Run 按 Run ID 升序（SameWorkflow）。本事务 CreateRun 的
// Run 只有本事务可见，不参与排序。
//
// 允许的例外：锁另一个 Run 的 child 行时不要求先取那个 Run 的 L1（reset 子 Workflow 时改父 Run 的 child 链接
// repointChildLink）。方向与关闭传播一致（先子后父）。子 Run 启动时标记父 Run 的 child 行（MarkChildStarted）先取父 Run 的
// L1（本事务新建的子 Run 不参与排序，先子后父），再取 child 行与 parent_close_policy 行，不是例外；N 版（开关关闭）不取 L1。
// 子 Run 的创建与父 Run 的 Started 标记要在同一个事务里，拆开需要 child_start 行兜底（N+1）。
// child_start、child_cancel、child_close、parent_close_policy 的行（child_outbox.go）是 L3，由产生事实的事务写入；
// 写行的事务只持有自己 Run 的 L1。handler（engine/server_child_outbox.go）自己不开事务：读 state 后调用原有的幂等函数
// （recoverChildWorkflow、requestChildCancellation、recoverClosedChildWorkflow、enforceParentClosePolicy），它们各自开事务、
// 各自先锁目标 Run 并按 state 判重；CompleteRunTask 是事务外按主键的单语句 DELETE。
//
// 两个后端在每个加锁点上报 LockTracker。测试二进制里违例让事务返回 ErrLockOrder；生产只记 WARN，不影响事务。
// ============================================

// ErrLockOrder 表示事务的取锁顺序违反了锁层级。
var ErrLockOrder = errors.New("lock order violation")

// lockOrderFailFast 决定违例是让事务失败（测试二进制）还是只记 WARN（生产）。
var lockOrderFailFast atomic.Bool

func init() { lockOrderFailFast.Store(testing.Testing()) }

// AllowLockOrderViolationsForTest 让之后创建的事务只对违例记 WARN、不失败，返回恢复函数。只给故意制造反向加锁
// （例如验证死锁重放）的测试使用；它改的是进程级开关，调用它的测试不能并行。
func AllowLockOrderViolationsForTest() (restore func()) {
	previous := lockOrderFailFast.Swap(false)
	return func() { lockOrderFailFast.Store(previous) }
}

// RunLockPlan 是一个事务对多个已存在 Run 取 execution state 行锁的顺序。
type RunLockPlan struct {
	order []string
}

// ChildThenParent 是子 Run 关闭向父 Run 传播时的顺序。
func ChildThenParent(childRunID, parentRunID string) RunLockPlan {
	return RunLockPlan{order: []string{childRunID, parentRunID}}
}

// SameWorkflow 是同一 Workflow 的多个 Run（reset 的 base、current 与被取代的 Run）的顺序：按 Run ID 升序，去重。
func SameWorkflow(runIDs ...string) RunLockPlan {
	order := slices.Clone(runIDs)
	slices.Sort(order)
	return RunLockPlan{order: slices.Compact(order)}
}

// RunIDs 返回按加锁顺序排列的 Run ID。
func (p RunLockPlan) RunIDs() []string { return slices.Clone(p.order) }

// LockTracker 记录一个事务已取的锁，并校验新的取锁是否符合锁层级。每个事务（含死锁重放的每一次尝试）一个。
type LockTracker struct {
	failFast bool
	plan     []string
	created  map[string]bool
	stateOf  map[string]bool
	l1       []string
	l2       map[string]bool
	leaf     bool
}

// NewLockTracker 创建一个事务的检查器：测试二进制里违例返回 ErrLockOrder，生产只记 WARN。
func NewLockTracker() *LockTracker {
	return &LockTracker{
		failFast: lockOrderFailFast.Load(),
		created:  make(map[string]bool),
		stateOf:  make(map[string]bool),
		l2:       make(map[string]bool),
	}
}

// Plan 声明本事务对多个已存在 Run 取 L1 的顺序，必须在取任何已存在 Run 的 L1 之前调用，一个事务只调用一次。
func (t *LockTracker) Plan(plan RunLockPlan) error {
	if t.plan != nil {
		return t.violate("lock plan %v declared twice in one transaction", plan.order)
	}
	if len(t.l1) > 0 {
		return t.violate("lock plan %v declared after state rows of %v were locked", plan.order, t.l1)
	}
	t.plan = slices.Clone(plan.order)
	return nil
}

// Created 记录本事务创建的 Run：它的锁不参与排序。
func (t *LockTracker) Created(runID string) {
	t.created[runID] = true
}

// StateRow 记录取 runID 的 execution state 行锁（L1）。违例只记 WARN 时同样记下这把锁，后续检查照常以它为前序。
func (t *LockTracker) StateRow(runID string) error {
	if t.stateOf[runID] || t.created[runID] {
		return nil
	}
	err := t.checkStateRow(runID)
	t.stateOf[runID] = true
	t.l1 = append(t.l1, runID)
	return err
}

func (t *LockTracker) checkStateRow(runID string) error {
	if t.leaf {
		return t.violate("state row of run %s locked after run task (outbox) rows", runID)
	}
	if t.l2[runID] {
		return t.violate("state row of run %s locked after its activity / timer / child rows", runID)
	}
	if len(t.l2) > 0 {
		return t.violate("state row of run %s locked after activity / timer / child rows of runs %v", runID, slices.Sorted(maps.Keys(t.l2)))
	}
	if len(t.l1) > 0 {
		pos := slices.Index(t.plan, runID)
		if pos < 0 {
			return t.violate("state row of run %s locked after %v without a lock plan that names both", runID, t.l1)
		}
		for _, held := range t.l1 {
			if heldPos := slices.Index(t.plan, held); heldPos < 0 || heldPos > pos {
				return t.violate("state row of run %s locked after run %s, against lock plan %v", runID, held, t.plan)
			}
		}
	}
	return nil
}

// ChildRow 记录取 runID 的 Activity / timer / child state 行锁（L2）。持有 L3 之后，只有本事务已持有 L1 的 Run
// 与本事务创建的 Run 可以再取 L2。
func (t *LockTracker) ChildRow(runID string) error {
	t.l2[runID] = true
	if t.leaf && !t.stateOf[runID] && !t.created[runID] {
		return t.violate("activity / timer / child rows of run %s locked after run task (outbox) rows", runID)
	}
	return nil
}

// BufferedEventRows 记录读写 runID 的缓冲事件行（L2，见 buffered_events.go）。缓冲行只在持有这个 Run 的 L1 之后访问：
// 同一 Run 的缓冲操作由 state 行锁串行，flush 的加锁读才读得到最新提交的行。
func (t *LockTracker) BufferedEventRows(runID string) error {
	if !t.stateOf[runID] && !t.created[runID] {
		t.l2[runID] = true
		return t.violate("buffered event rows of run %s accessed without its state row lock", runID)
	}
	return t.ChildRow(runID)
}

// Leaf 记录取投递意图（outbox）行锁（L3）。之后再取已存在 Run 的 L1 违例，取未持有 L1 的 Run 的 L2 违例。
func (t *LockTracker) Leaf() {
	t.leaf = true
}

func (t *LockTracker) violate(format string, args ...any) error {
	err := fmt.Errorf("%w: "+format, append([]any{ErrLockOrder}, args...)...)
	if t.failFast {
		return err
	}
	slog.Default().Warn("lock order violation", "err", err)
	return nil
}
