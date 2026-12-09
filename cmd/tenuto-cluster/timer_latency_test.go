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

	if got := summarizeTimerLatency(nil, nil); got.Fired != 0 || got.violations() != nil {
		t.Fatalf("empty report = %+v", got)
	}

	// 分位数与无故障分布。
	var normal []timerLatencySample
	for i := range 100 {
		normal = append(normal, sample(int64(i), time.Duration(i)*time.Millisecond))
	}
	got := summarizeTimerLatency(normal, nil)
	if got.Fired != 100 || got.P50 != 49 || got.P90 != 89 || got.P99 != 98 || got.Max != 99 || got.violations() != nil {
		t.Fatalf("normal report = %+v", got)
	}
	if none := got.ByFault["none"]; none.Count != 100 || none.Max != 99 {
		t.Fatalf("by fault = %+v", got.ByFault)
	}

	// 几秒到十几秒的延迟不是违规，无论有没有故障。
	faults := []faultEvent{{At: deadline.Add(-time.Second), Action: actionKillLeader + " (leader)", Target: "replica-1"}}
	got = summarizeTimerLatency([]timerLatencySample{sample(1, 5*time.Second), sample(2, 14*time.Second), sample(3, 59*time.Second)}, faults)
	if got.violations() != nil {
		t.Fatalf("slow but not stuck flagged: %v", got.violations())
	}
	if kl := got.ByFault[actionKillLeader]; kl.Count != 3 || kl.Max != 59000 {
		t.Fatalf("by fault = %+v", got.ByFault)
	}

	// 故障时段归属：窗口之外归 none，heal 等恢复事件不算注入。
	faults = []faultEvent{
		{At: deadline, Action: actionDBBlackhole, Target: "replica-0"},
		{At: deadline.Add(5 * time.Second), Action: actionHeal, Target: "replica-0"},
	}
	got = summarizeTimerLatency([]timerLatencySample{sampleAt(1, deadline.Add(10*time.Second), time.Second), sampleAt(2, deadline.Add(timerFaultWindow+time.Second), 2*time.Second), sampleAt(3, deadline.Add(-time.Second), 3*time.Second)}, faults)
	if got.ByFault[actionDBBlackhole].Count != 1 || got.ByFault["none"].Count != 2 {
		t.Fatalf("attribution = %+v", got.ByFault)
	}

	// 卡死阈值：恰好等于不违规，超过 1ms 违规；阈值可覆盖。
	if v := summarizeTimerLatency([]timerLatencySample{sample(1, timerStuckAfter)}, nil).violations(); v != nil {
		t.Fatalf("at the threshold: %v", v)
	}
	if v := summarizeTimerLatency([]timerLatencySample{sample(1, timerStuckAfter+time.Millisecond)}, nil).violations(); len(v) != 1 || !strings.Contains(v[0], "run#1") || !strings.Contains(v[0], "stuck threshold") {
		t.Fatalf("over the threshold: %v", v)
	}
	old := timerStuckAfter
	timerStuckAfter = 5 * time.Second
	defer func() { timerStuckAfter = old }()
	if v := summarizeTimerLatency([]timerLatencySample{sample(1, 6*time.Second)}, nil).violations(); len(v) != 1 {
		t.Fatalf("custom threshold: %v", v)
	}

	// 提前触发：只要有一个就违规（不只看中位数）。
	early := append([]timerLatencySample(nil), normal...)
	early = append(early, sample(300, -time.Millisecond))
	if v := summarizeTimerLatency(early, nil).violations(); len(v) != 1 || !strings.Contains(v[0], "1 timers fired before their deadline") {
		t.Fatalf("early violations = %v", v)
	}
}
