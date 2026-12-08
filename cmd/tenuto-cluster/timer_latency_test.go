package main

import (
	"strings"
	"testing"
	"time"
)

func TestSummarizeTimerLatency(t *testing.T) {
	deadline := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	sampleAt := func(id int64, due time.Time, late time.Duration) timerLatencySample {
		return timerLatencySample{RunID: "run", ScheduledEventID: id, Deadline: due, FiredAt: due.Add(late)}
	}
	sample := func(id int64, late time.Duration) timerLatencySample { return sampleAt(id, deadline, late) }
	fault := func(at time.Duration, action, target string, leader bool) faultEvent {
		return faultEvent{At: deadline.Add(at), Action: action, Target: target, Leader: leader}
	}

	if got := summarizeTimerLatency(nil, nil, 3); got.Fired != 0 || got.violations() != nil || got.warnings() != nil {
		t.Fatalf("empty report = %+v", got)
	}

	// 无故障：全部 3s 以内，没有违例与警告。
	var normal []timerLatencySample
	for i := range 100 {
		normal = append(normal, sample(int64(i), time.Duration(i)*time.Millisecond))
	}
	got := summarizeTimerLatency(normal, nil, 3)
	if got.Fired != 100 || got.P50 != 49 || got.P90 != 89 || got.P99 != 98 || got.Max != 99 || got.SlowCount != 0 {
		t.Fatalf("normal report = %+v", got)
	}
	if got.violations() != nil || got.warnings() != nil {
		t.Fatalf("normal report flagged: %v %v", got.violations(), got.warnings())
	}

	// 无故障窗口：3s 以内通过，超过 3s 违例（哪怕不到 12s）。
	if got := summarizeTimerLatency(append(normal, sample(200, 2900*time.Millisecond)), nil, 3); got.violations() != nil {
		t.Fatalf("2.9s flagged: %v", got.violations())
	}
	got = summarizeTimerLatency(append(normal, sample(201, 3100*time.Millisecond)), nil, 3)
	if v := got.violations(); len(v) != 1 || !strings.Contains(v[0], "run#201 3100ms") || !strings.Contains(v[0], "no fault window") {
		t.Fatalf("3.1s violations = %v", v)
	}

	// 非 leader 副本被 kill：3s 上限不放宽。
	faults := []faultEvent{fault(-time.Second, actionKillReplica, "replica-1", false), fault(9*time.Second, actionRestart, "replica-1", false)}
	if v := summarizeTimerLatency([]timerLatencySample{sample(1, 5*time.Second)}, faults, 3).violations(); len(v) != 1 {
		t.Fatalf("non-leader kill, 5s: violations = %v", v)
	}
	// 其他故障（db-latency、db-drop、api-blackhole）即使落在 leader 上：同样 3s。
	faults = []faultEvent{fault(-time.Second, actionDBLatency, "replica-0", true), fault(-time.Second, actionDBDrop, "replica-0", true), fault(-time.Second, actionAPIBlackhole, "replica-0", true)}
	if v := summarizeTimerLatency([]timerLatencySample{sample(1, 5*time.Second)}, faults, 3).violations(); len(v) != 1 {
		t.Fatalf("db-latency/db-drop/api fault on leader, 5s: violations = %v", v)
	}
	// db-blackhole 落在 leader（或 all 目标）上：心跳卡住，租约丢失，14s。
	faults = []faultEvent{fault(0, actionDBBlackhole, "all replicas", true), fault(5*time.Second, actionHeal, "all replicas", false)}
	if v := summarizeTimerLatency([]timerLatencySample{sample(1, 13*time.Second)}, faults, 3).violations(); v != nil {
		t.Fatalf("db-blackhole on all: %v", v)
	}
	// 数据库停滞（db-blackhole、isolate）落在非 leader 上：挂起的事务持有行锁到故障结束，截止时间在窗口内的 Timer 最晚
	// 在故障结束 + 3s 触发；晚于这个时刻违例；窗口之外（截止时间晚于故障结束 + 3s）仍按 3s。
	for _, action := range []string{actionDBBlackhole, actionIsolate} {
		faults = []faultEvent{fault(0, action, "replica-1", false), fault(20*time.Second, actionHeal, "replica-1", false)}
		if v := summarizeTimerLatency([]timerLatencySample{sampleAt(1, deadline.Add(5*time.Second), 18*time.Second)}, faults, 3).violations(); v != nil {
			t.Fatalf("%s on a follower, lock released at heal: %v", action, v)
		}
		if v := summarizeTimerLatency([]timerLatencySample{sampleAt(1, deadline.Add(5*time.Second), 18*time.Second+time.Millisecond)}, faults, 3).violations(); len(v) != 1 || !strings.Contains(v[0], "db stall") {
			t.Fatalf("%s on a follower, past heal + 3s: %v", action, v)
		}
		if v := summarizeTimerLatency([]timerLatencySample{sampleAt(1, deadline.Add(24*time.Second), 4*time.Second)}, faults, 3).violations(); len(v) != 1 {
			t.Fatalf("%s on a follower, deadline after the window: %v", action, v)
		}
	}
	// 没有 heal 或停滞超过读超时：行锁在 dbReadTimeout 后释放。
	faults = []faultEvent{fault(0, actionDBBlackhole, "replica-1", false), fault(150*time.Second, actionHeal, "replica-1", false)}
	if v := summarizeTimerLatency([]timerLatencySample{sampleAt(1, deadline.Add(5*time.Second), dbReadTimeout-2*time.Second)}, faults, 3).violations(); v != nil {
		t.Fatalf("long db-blackhole, lock released at the read timeout: %v", v)
	}
	if v := summarizeTimerLatency([]timerLatencySample{sampleAt(1, deadline.Add(5*time.Second), dbReadTimeout)}, faults, 3).violations(); len(v) != 1 {
		t.Fatalf("long db-blackhole, past the read timeout: %v", v)
	}
	// partition 不停滞数据库：非 leader 的 partition 仍是 3s。
	faults = []faultEvent{fault(0, actionPartition, "replica-1", false)}
	if v := summarizeTimerLatency([]timerLatencySample{sample(1, 5*time.Second)}, faults, 3).violations(); len(v) != 1 {
		t.Fatalf("partition on a follower, 5s: %v", v)
	}

	// leader 被 kill、isolate、partition、pause：窗口内 14s，警告而非违例；超过 14s 违例。
	for _, action := range []string{actionKillLeader, actionKillReplica, actionIsolate, actionPartition, actionPauseReplica, actionDBBlackhole, actionUpgradeStop} {
		faults = []faultEvent{fault(0, action, "replica-2", true), fault(2*time.Second, actionHeal, "replica-2", false)}
		got = summarizeTimerLatency([]timerLatencySample{sample(1, 11*time.Second), sampleAt(2, deadline.Add(2*time.Second), 9*time.Second), sample(4, 13*time.Second)}, faults, 3)
		if got.violations() != nil || len(got.warnings()) != 1 || !strings.Contains(got.warnings()[0], "fault windows") {
			t.Fatalf("%s leader: violations=%v warnings=%v", action, got.violations(), got.warnings())
		}
		if v := summarizeTimerLatency([]timerLatencySample{sample(3, 15*time.Second)}, faults, 3).violations(); len(v) != 1 || !strings.Contains(v[0], action+" replica-2") {
			t.Fatalf("%s leader, 13s: violations = %v", action, v)
		}
	}
	// 窗口之外的 Timer 仍按 3s：截止时间在故障 12s 之后。
	faults = []faultEvent{fault(0, actionKillLeader, "replica-2", true)}
	if v := summarizeTimerLatency([]timerLatencySample{sampleAt(1, deadline.Add(20*time.Second), 5*time.Second)}, faults, 3).violations(); len(v) != 1 {
		t.Fatalf("after window: violations = %v", v)
	}

	// 全部副本同时下线：窗口内的 Timer 允许到下线时长 + 12s。
	faults = []faultEvent{
		fault(0, actionKillReplica, "replica-0", false), fault(1*time.Second, actionKillReplica, "replica-1", false),
		fault(30*time.Second, actionRestart, "replica-0", false), fault(31*time.Second, actionRestart, "replica-1", false),
	}
	late := []timerLatencySample{sampleAt(1, deadline.Add(5*time.Second), 30*time.Second)}
	if v := summarizeTimerLatency(late, faults, 2).violations(); v != nil {
		t.Fatalf("all-down window flagged: %v", v)
	}
	// 3 个副本只有 2 个下线：窗口不成立，3s 上限。
	if v := summarizeTimerLatency(late, faults, 3).violations(); len(v) != 1 {
		t.Fatalf("two of three down, 30s: violations = %v", v)
	}

	// 窗口起点边界：截止时间在注入前 3s 的 Timer 在注入后 14s 内触发（延迟 17s）；再早 1ms 的按 3s 判定。
	faults = []faultEvent{fault(0, actionKillLeader, "replica-2", true)}
	if v := summarizeTimerLatency([]timerLatencySample{sampleAt(1, deadline.Add(-3*time.Second), 17*time.Second)}, faults, 3).violations(); v != nil {
		t.Fatalf("window start: %v", v)
	}
	if v := summarizeTimerLatency([]timerLatencySample{sampleAt(1, deadline.Add(-3*time.Second-time.Millisecond), 5*time.Second)}, faults, 3).violations(); len(v) != 1 {
		t.Fatalf("before window start: %v", v)
	}
	// 窗口终点：截止时间在 [At-3s, At) 的上限随截止时间缩短，不再多出 3s。
	if v := summarizeTimerLatency([]timerLatencySample{sampleAt(1, deadline.Add(-2*time.Second), 16*time.Second+time.Millisecond)}, faults, 3).violations(); len(v) != 1 {
		t.Fatalf("over the end-based limit: %v", v)
	}

	// 没有恢复事件的下线 span：到记录结束仍下线，两个副本都没恢复即全部下线。
	faults = []faultEvent{fault(0, actionKillReplica, "replica-0", false), fault(1*time.Second, actionKillReplica, "replica-1", false), fault(20*time.Second, actionHeal, "all", false)}
	if v := summarizeTimerLatency([]timerLatencySample{sampleAt(1, deadline.Add(5*time.Second), 25*time.Second)}, faults, 2).violations(); v != nil {
		t.Fatalf("unrecovered span: %v", v)
	}

	// upgrade-stop → upgrade-start：单副本集群（replicas=1）升级即全部下线，窗口内的 Timer 在恢复后 14s 内触发。
	faults = []faultEvent{fault(0, actionUpgradeStop, "replica-0", true), fault(8*time.Second, actionUpgradeStart, "replica-0", false)}
	if v := summarizeTimerLatency([]timerLatencySample{sampleAt(1, deadline.Add(time.Second), 21*time.Second)}, faults, 1).violations(); v != nil {
		t.Fatalf("upgrade all-down: %v", v)
	}
	if v := summarizeTimerLatency([]timerLatencySample{sampleAt(1, deadline.Add(time.Second), 21*time.Second+time.Millisecond)}, faults, 1).violations(); len(v) != 1 {
		t.Fatalf("upgrade all-down over limit: %v", v)
	}

	// 重叠窗口：取更宽松的那个。leader 窗口 End=0，全部下线窗口 End=30s。
	faults = []faultEvent{
		fault(0, actionKillLeader, "replica-0", true), fault(1*time.Second, actionKillReplica, "replica-1", false),
		fault(30*time.Second, actionRestart, "replica-0", false), fault(31*time.Second, actionRestart, "replica-1", false),
	}
	if v := summarizeTimerLatency([]timerLatencySample{sampleAt(1, deadline.Add(2*time.Second), 40*time.Second)}, faults, 2).violations(); v != nil {
		t.Fatalf("overlap: %v", v)
	}

	// 查不到 leader：按 leader 处理，警告里说明。
	faults = []faultEvent{{At: deadline, Action: actionKillReplica, Target: "replica-1", Leader: true, LeaderUnknown: true}}
	got = summarizeTimerLatency([]timerLatencySample{sample(1, 11*time.Second)}, faults, 3)
	if got.violations() != nil || len(got.warnings()) != 2 || !strings.Contains(strings.Join(got.warnings(), "\n"), "leader was unknown") {
		t.Fatalf("unknown leader: violations=%v warnings=%v", got.violations(), got.warnings())
	}

	// 提前触发：只要有一个就违例（不只看中位数）。
	early := append([]timerLatencySample(nil), normal...)
	early = append(early, sample(300, -time.Millisecond))
	if v := summarizeTimerLatency(early, nil, 3).violations(); len(v) != 1 || !strings.Contains(v[0], "1 timers fired before their deadline") {
		t.Fatalf("early violations = %v", v)
	}
}
