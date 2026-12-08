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
	// 其他故障（db-blackhole、api-blackhole）：同样 3s。
	faults = []faultEvent{fault(-time.Second, actionDBBlackhole, "replica-0", true), fault(-time.Second, actionAPIBlackhole, "replica-0", true)}
	if v := summarizeTimerLatency([]timerLatencySample{sample(1, 5*time.Second)}, faults, 3).violations(); len(v) != 1 {
		t.Fatalf("db/api fault on leader, 5s: violations = %v", v)
	}

	// leader 被 kill、isolate、partition、pause：窗口内 12s，警告而非违例；超过 12s 违例。
	for _, action := range []string{actionKillLeader, actionKillReplica, actionIsolate, actionPartition, actionPauseReplica} {
		faults = []faultEvent{fault(0, action, "replica-2", true)}
		got = summarizeTimerLatency([]timerLatencySample{sample(1, 11*time.Second), sampleAt(2, deadline.Add(2*time.Second), 9*time.Second)}, faults, 3)
		if got.violations() != nil || len(got.warnings()) != 1 || !strings.Contains(got.warnings()[0], "fault windows") {
			t.Fatalf("%s leader: violations=%v warnings=%v", action, got.violations(), got.warnings())
		}
		if v := summarizeTimerLatency([]timerLatencySample{sample(3, 13*time.Second)}, faults, 3).violations(); len(v) != 1 || !strings.Contains(v[0], action+" replica-2") {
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

	// 提前触发（中位数为负）：违例。
	var early []timerLatencySample
	for i := range 3 {
		early = append(early, sample(int64(i), -time.Second))
	}
	if v := summarizeTimerLatency(early, nil, 3).violations(); len(v) != 1 || !strings.Contains(v[0], "before their deadline") {
		t.Fatalf("early violations = %v", v)
	}
}
