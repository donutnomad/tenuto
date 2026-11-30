package execution

import (
	"errors"
	"testing"
)

func TestLockTrackerRules(t *testing.T) {
	type step struct {
		op      string // plan | created | state | child | buffer | leaf
		runIDs  []string
		wantErr bool
	}
	cases := []struct {
		name  string
		steps []step
	}{
		{"同一 Run 先 state 后 child", []step{{op: "state", runIDs: []string{"a"}}, {op: "child", runIDs: []string{"a"}}, {op: "state", runIDs: []string{"a"}}}},
		{"只锁 child 行（心跳）", []step{{op: "child", runIDs: []string{"a"}}}},
		{"先 child 后同一 Run 的 state", []step{{op: "child", runIDs: []string{"a"}}, {op: "state", runIDs: []string{"a"}, wantErr: true}}},
		{"另一个 Run 的 child 行不要求先取它的 state（允许的例外）", []step{{op: "state", runIDs: []string{"child"}}, {op: "child", runIDs: []string{"parent"}}}},
		{"持有另一个 Run 的 child 行之后再取已存在 Run 的 state", []step{{op: "child", runIDs: []string{"parent"}}, {op: "state", runIDs: []string{"child"}, wantErr: true}}},
		{"持有 child 行之后取本事务创建的 Run", []step{{op: "child", runIDs: []string{"parent"}}, {op: "created", runIDs: []string{"new"}}, {op: "state", runIDs: []string{"new"}}}},
		{"本事务创建的 Run 不参与排序", []step{{op: "state", runIDs: []string{"old"}}, {op: "created", runIDs: []string{"new"}}, {op: "state", runIDs: []string{"new"}}}},
		{"两个已存在的 Run 没有声明顺序", []step{{op: "state", runIDs: []string{"a"}}, {op: "state", runIDs: []string{"b"}, wantErr: true}}},
		{"按声明的顺序", []step{{op: "plan", runIDs: []string{"c", "p"}}, {op: "state", runIDs: []string{"c"}}, {op: "state", runIDs: []string{"p"}}}},
		{"违反声明的顺序", []step{{op: "plan", runIDs: []string{"c", "p"}}, {op: "state", runIDs: []string{"p"}}, {op: "state", runIDs: []string{"c"}, wantErr: true}}},
		{"声明之外的第三个 Run", []step{{op: "plan", runIDs: []string{"c", "p"}}, {op: "state", runIDs: []string{"c"}}, {op: "state", runIDs: []string{"x"}, wantErr: true}}},
		{"取锁之后才声明", []step{{op: "state", runIDs: []string{"a"}}, {op: "plan", runIDs: []string{"a", "b"}, wantErr: true}}},
		{"先 state、child 后 outbox", []step{{op: "state", runIDs: []string{"a"}}, {op: "child", runIDs: []string{"a"}}, {op: "leaf"}}},
		{"只锁 outbox 行", []step{{op: "leaf"}}},
		{"outbox 之后再取已持有的 state", []step{{op: "state", runIDs: []string{"a"}}, {op: "leaf"}, {op: "state", runIDs: []string{"a"}}}},
		{"outbox 之后取 state", []step{{op: "leaf"}, {op: "state", runIDs: []string{"a"}, wantErr: true}}},
		{"outbox 之后取另一个 Run 的 state", []step{{op: "state", runIDs: []string{"a"}}, {op: "leaf"}, {op: "state", runIDs: []string{"b"}, wantErr: true}}},
		{"outbox 之后取已持有 state 的 Run 的 child", []step{{op: "state", runIDs: []string{"a"}}, {op: "leaf"}, {op: "child", runIDs: []string{"a"}}}},
		{"outbox 之后取未持有 state 的 Run 的 child", []step{{op: "state", runIDs: []string{"a"}}, {op: "leaf"}, {op: "child", runIDs: []string{"b"}, wantErr: true}}},
		{"只锁 outbox 之后取 child", []step{{op: "leaf"}, {op: "child", runIDs: []string{"a"}, wantErr: true}}},
		{"outbox 之后取本事务创建的 Run", []step{{op: "leaf"}, {op: "created", runIDs: []string{"new"}}, {op: "state", runIDs: []string{"new"}}, {op: "child", runIDs: []string{"new"}}}},
		{"先 state 后缓冲行", []step{{op: "state", runIDs: []string{"a"}}, {op: "buffer", runIDs: []string{"a"}}, {op: "leaf"}}},
		{"没有 state 行锁就访问缓冲行", []step{{op: "buffer", runIDs: []string{"a"}, wantErr: true}}},
		{"缓冲行之后再取另一个 Run 的 state", []step{{op: "plan", runIDs: []string{"a", "b"}}, {op: "state", runIDs: []string{"a"}}, {op: "buffer", runIDs: []string{"a"}}, {op: "state", runIDs: []string{"b"}, wantErr: true}}},
		{"本事务创建的 Run 的缓冲行", []step{{op: "created", runIDs: []string{"new"}}, {op: "buffer", runIDs: []string{"new"}}}},
		{"声明两次", []step{{op: "plan", runIDs: []string{"a"}}, {op: "plan", runIDs: []string{"b"}, wantErr: true}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tracker := NewLockTracker()
			for i, s := range tc.steps {
				var err error
				switch s.op {
				case "plan":
					err = tracker.Plan(RunLockPlan{order: s.runIDs})
				case "created":
					tracker.Created(s.runIDs[0])
				case "state":
					err = tracker.StateRow(s.runIDs[0])
				case "child":
					err = tracker.ChildRow(s.runIDs[0])
				case "buffer":
					err = tracker.BufferedEventRows(s.runIDs[0])
				case "leaf":
					tracker.Leaf()
				}
				if gotErr := err != nil; gotErr != s.wantErr {
					t.Fatalf("step %d %s %v: err = %v, want error %v", i, s.op, s.runIDs, err, s.wantErr)
				}
				if err != nil && !errors.Is(err, ErrLockOrder) {
					t.Fatalf("step %d: err = %v, want ErrLockOrder", i, err)
				}
			}
		})
	}
}

func TestSameWorkflowSortsAndDeduplicates(t *testing.T) {
	got := SameWorkflow("run-b", "run-a", "run-b").RunIDs()
	if len(got) != 2 || got[0] != "run-a" || got[1] != "run-b" {
		t.Fatalf("SameWorkflow = %v, want [run-a run-b]", got)
	}
}
