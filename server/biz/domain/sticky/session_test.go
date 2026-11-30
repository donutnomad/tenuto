package sticky_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/server/biz/domain/sticky"
)

// TestSessionPredicates 对 Running / 终态、执行代数相同 / 不同、BoundEventID 与 LastAbandonedEventID、
// OpenScheduledEventID 与 BoundEventID 的先后、started 与否、期限前后做全组合，按定义逐条断言 Bound、Routable、FallbackDue。
func TestSessionPredicates(t *testing.T) {
	scheduledAt := time.Date(2026, 11, 30, 8, 0, 0, 0, time.UTC)
	session := sticky.Session{RunID: "run", WorkerIdentity: "w", WorkerBuildID: "b", Generation: 3, ExecutionGeneration: 2, BoundEventID: 10}
	cases := 0
	for _, running := range []bool{true, false} {
		for _, generation := range []int64{2, 3} {
			for _, abandoned := range []int64{0, 9, 10, 11} {
				for _, open := range []int64{0, 8, 12} {
					for _, started := range []bool{false, true} {
						for _, elapsed := range []time.Duration{0, sticky.ScheduleToStartTimeout - time.Millisecond, sticky.ScheduleToStartTimeout, time.Minute} {
							view := sticky.WorkflowTaskView{Running: running, ExecutionGeneration: generation, LastAbandonedEventID: abandoned, OpenScheduledEventID: open}
							if open != 0 {
								if started {
									view.StartedScheduledEventID = open
								} else {
									at := scheduledAt
									view.OpenScheduledAt = &at
								}
							}
							now := scheduledAt.Add(elapsed)
							bound := running && generation == 2 && abandoned < 10
							pending := bound && open > 10 && !started
							expired := elapsed >= sticky.ScheduleToStartTimeout
							name := fmt.Sprintf("running=%v gen=%d abandoned=%d open=%d started=%v elapsed=%v", running, generation, abandoned, open, started, elapsed)
							if got := session.Bound(view); got != bound {
								t.Errorf("%s: Bound = %v, want %v", name, got, bound)
							}
							if got := session.Routable(view, now); got != (pending && !expired) {
								t.Errorf("%s: Routable = %v, want %v", name, got, pending && !expired)
							}
							if got := session.FallbackDue(view, now); got != (pending && expired) {
								t.Errorf("%s: FallbackDue = %v, want %v", name, got, pending && expired)
							}
							deadline, ok := session.Deadline(view)
							if ok != pending || ok && !deadline.Equal(scheduledAt.Add(sticky.ScheduleToStartTimeout)) {
								t.Errorf("%s: Deadline = %v, %v", name, deadline, ok)
							}
							cases++
						}
					}
				}
			}
		}
	}
	// 没有 Worker 的会话永远不 Bound。
	view := sticky.WorkflowTaskView{Running: true, OpenScheduledEventID: 1, OpenScheduledAt: &scheduledAt}
	if sticky.NewSession("run").Bound(view) {
		t.Fatal("a new session is bound")
	}
	t.Logf("%d combinations", cases)
}

// TestSessionAssignAndClear 固定代数规则：换 Worker 或 build 与清除时加一，同一个 Worker 重新绑定不加。
func TestSessionAssignAndClear(t *testing.T) {
	session := sticky.NewSession("run")
	steps := []struct {
		name       string
		apply      func(sticky.Session) sticky.Session
		generation int64
		worker     string
	}{
		{"first binding", func(s sticky.Session) sticky.Session { return s.Assign(1, 4, "w1", "b1") }, 1, "w1"},
		{"same worker rebinds", func(s sticky.Session) sticky.Session { return s.Assign(1, 8, "w1", "b1") }, 1, "w1"},
		{"another build", func(s sticky.Session) sticky.Session { return s.Assign(1, 12, "w1", "b2") }, 2, "w1"},
		{"another worker", func(s sticky.Session) sticky.Session { return s.Assign(2, 16, "w2", "b2") }, 3, "w2"},
		{"cleared", sticky.Session.Cleared, 4, ""},
		{"bound after clear", func(s sticky.Session) sticky.Session { return s.Assign(2, 20, "w1", "b1") }, 4, "w1"},
	}
	for _, step := range steps {
		session = step.apply(session)
		if session.Generation != step.generation || session.WorkerIdentity != step.worker {
			t.Fatalf("%s: session = %+v, want generation %d worker %q", step.name, session, step.generation, step.worker)
		}
	}
	if session.ExecutionGeneration != 2 || session.BoundEventID != 20 || session.RunID != "run" {
		t.Fatalf("session = %+v", session)
	}
	if cleared := session.Cleared(); cleared.ExecutionGeneration != 0 || cleared.BoundEventID != 0 || cleared.WorkerBuildID != "" {
		t.Fatalf("cleared session = %+v", cleared)
	}
}
