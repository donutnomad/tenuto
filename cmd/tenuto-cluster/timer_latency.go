package main

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"time"
)

// 用户 Timer 的触发延迟上限（解耦改造步 5 的持久定时队列，各故障的界见 docs/operations/production-readiness.md）：
// 到期事项以数据库到期列为准，leader 的到期扫描每 dueScanInterval 读出窗口内到期的事项按截止时间触发。
//   - 无故障与其他故障（非 leader 副本被 kill、db-*、api-blackhole 等）：timerLatencyNormal；
//   - 故障时刻的 leader 被 kill、isolate、partition 或 pause：新 leader 在租约 dueScannerLeaseTTL 到期后接任，
//     截止时间落在故障前 timerLatencyNormal 到故障后 timerLatencyLeader 之间的 Timer 允许到 timerLatencyLeader；
//   - 全部副本同时下线：截止时间落在下线窗口内的 Timer 在窗口结束后 timerLatencyLeader 内触发。
const (
	timerLatencyNormal = 3 * time.Second
	dueScanInterval    = 2 * time.Second
	dueScannerLeaseTTL = 10 * time.Second
	timerLatencyLeader = dueScannerLeaseTTL + dueScanInterval
)

// timerLatencyReport 汇总用户 Timer 的触发延迟（毫秒）。Slow 列出超过 timerLatencyNormal 的前几个（带所属故障窗口），
// Late 列出超过所属窗口上限的前几个，LateCount 是它们的总数。
type timerLatencyReport struct {
	Fired     int64    `json:"fired"`
	P50       int64    `json:"p50_ms"`
	P90       int64    `json:"p90_ms"`
	P99       int64    `json:"p99_ms"`
	Max       int64    `json:"max_ms"`
	SlowCount int      `json:"slow"`
	Slow      []string `json:"slow_samples,omitempty"`
	LateCount int      `json:"late"`
	Late      []string `json:"late_samples,omitempty"`
}

// timerLatencySample 是一个已触发的用户 Timer：持久化的截止时间与 TimerFired 事件的时间。
type timerLatencySample struct {
	RunID            string
	ScheduledEventID int64
	Deadline         time.Time
	FiredAt          time.Time
}

// checkTimerLatency 读出 namespace 下已触发的用户 Timer（tenuto_timer_states 的 fired 行）与它们的 TimerFired 事件，
// 计算触发延迟的分位数。
func checkTimerLatency(ctx context.Context, db *sql.DB, namespace string, faults []faultEvent, replicas int) (timerLatencyReport, error) {
	rows, err := db.QueryContext(ctx, `SELECT t.run_id, t.scheduled_event_id, t.deadline, e.timestamp
		FROM tenuto_timer_states t
		JOIN tenuto_runs r ON r.id = t.run_id
		JOIN tenuto_events e ON e.run_id = t.run_id AND e.type = 'TimerFired'
		  AND CAST(JSON_EXTRACT(CONVERT(e.event_json USING utf8mb4), '$.timerFired.scheduledEventId') AS SIGNED) = t.scheduled_event_id
		WHERE r.namespace = ? AND t.status = 'fired' AND t.kind = 'UserTimer'`, namespace)
	if err != nil {
		return timerLatencyReport{}, fmt.Errorf("timer latency: %w", err)
	}
	defer rows.Close()
	var samples []timerLatencySample
	for rows.Next() {
		var sample timerLatencySample
		if err := rows.Scan(&sample.RunID, &sample.ScheduledEventID, &sample.Deadline, &sample.FiredAt); err != nil {
			return timerLatencyReport{}, err
		}
		samples = append(samples, sample)
	}
	if err := rows.Err(); err != nil {
		return timerLatencyReport{}, err
	}
	return summarizeTimerLatency(samples, faults, replicas), nil
}

// timerWindow 是一段允许 Timer 更晚触发的时间：截止时间落在 [From, To] 内的 Timer 允许迟到 Limit。
type timerWindow struct {
	From, To time.Time
	Limit    time.Duration
	Reason   string
}

// leaderFaultActions 是 leader 受影响时到期扫描要等租约接任的故障（kill 与 pause 让它停止续租，isolate 与 partition
// 把它与数据库或其他副本隔开）。
func leaderFaultAction(action string) bool {
	name, _, _ := strings.Cut(action, " ")
	switch name {
	case actionKillLeader, actionKillReplica, actionPauseReplica, actionPartition, actionIsolate, actionUpgradeStop:
		return true
	}
	return false
}

// replicaDownAction 让副本进程停止服务，recoverAction 是对应的恢复事件。
func replicaDownAction(action string) bool {
	name, _, _ := strings.Cut(action, " ")
	switch name {
	case actionKillLeader, actionKillReplica, actionPauseReplica, actionUpgradeStop:
		return true
	}
	return false
}

// timerWindows 由故障时间线得出放宽上限的窗口：故障时刻的 leader 受影响的窗口（Leader 由 recordFault 在注入时刻查
// 到期扫描锁得出），以及全部副本同时下线的窗口。
func timerWindows(faults []faultEvent, replicas int) []timerWindow {
	var windows []timerWindow
	type downSpan struct {
		target   string
		from, to time.Time
	}
	var spans []downSpan
	for i, fault := range faults {
		if fault.Leader && leaderFaultAction(fault.Action) {
			windows = append(windows, timerWindow{From: fault.At.Add(-timerLatencyNormal), To: fault.At.Add(timerLatencyLeader), Limit: timerLatencyLeader,
				Reason: fmt.Sprintf("leader fault %s %s at %s", fault.Action, fault.Target, fault.At.Format("15:04:05.000"))})
		}
		if !replicaDownAction(fault.Action) {
			continue
		}
		end := time.Time{} // 没有恢复事件：到记录结束仍下线。
		for _, next := range faults[i+1:] {
			if next.Target == fault.Target && slices.Contains([]string{actionRestart, actionResume, actionUpgradeStart}, next.Action) {
				end = next.At
				break
			}
		}
		if end.IsZero() {
			end = faults[len(faults)-1].At
		}
		spans = append(spans, downSpan{fault.Target, fault.At, end})
	}
	// 全部副本同时下线：在每个下线区间的起点数当时下线的不同副本。
	for _, span := range spans {
		down := map[string]bool{}
		to := span.to
		for _, other := range spans {
			if !other.from.After(span.from) && other.to.After(span.from) {
				down[other.target] = true
				if other.to.Before(to) {
					to = other.to
				}
			}
		}
		if replicas > 0 && len(down) >= replicas {
			windows = append(windows, timerWindow{From: span.from.Add(-timerLatencyNormal), To: to, Limit: to.Sub(span.from) + timerLatencyLeader,
				Reason: fmt.Sprintf("all replicas down %s-%s", span.from.Format("15:04:05.000"), to.Format("15:04:05.000"))})
		}
	}
	return windows
}

// limitFor 返回截止时间 deadline 的 Timer 的延迟上限与所属窗口的说明（没有窗口时是 timerLatencyNormal 与空串）。
func limitFor(windows []timerWindow, deadline time.Time) (time.Duration, string) {
	limit, reason := timerLatencyNormal, ""
	for _, w := range windows {
		if !deadline.Before(w.From) && !deadline.After(w.To) && w.Limit > limit {
			limit, reason = w.Limit, w.Reason
		}
	}
	return limit, reason
}

// summarizeTimerLatency 按触发延迟（FiredAt - Deadline，提前触发记为负数）计算分位数（最近秩法），并按故障窗口判定迟到。
func summarizeTimerLatency(samples []timerLatencySample, faults []faultEvent, replicas int) timerLatencyReport {
	report := timerLatencyReport{Fired: int64(len(samples))}
	if len(samples) == 0 {
		return report
	}
	windows := timerWindows(faults, replicas)
	type latency struct {
		ms     int64
		sample timerLatencySample
	}
	latencies := make([]latency, len(samples))
	for i, sample := range samples {
		latencies[i] = latency{ms: sample.FiredAt.Sub(sample.Deadline).Milliseconds(), sample: sample}
	}
	slices.SortFunc(latencies, func(a, b latency) int { return int(a.ms - b.ms) })
	at := func(q float64) int64 {
		rank := int(q*float64(len(latencies))+0.999999) - 1
		return latencies[max(0, min(rank, len(latencies)-1))].ms
	}
	report.P50, report.P90, report.P99, report.Max = at(0.50), at(0.90), at(0.99), latencies[len(latencies)-1].ms
	for i := len(latencies) - 1; i >= 0; i-- {
		late := time.Duration(latencies[i].ms) * time.Millisecond
		if late <= timerLatencyNormal {
			break
		}
		limit, reason := limitFor(windows, latencies[i].sample.Deadline)
		if reason == "" {
			reason = "no fault window"
		}
		line := fmt.Sprintf("%s#%d %dms (deadline %s, limit %s, %s)", latencies[i].sample.RunID, latencies[i].sample.ScheduledEventID, latencies[i].ms,
			latencies[i].sample.Deadline.Format("15:04:05.000"), limit, reason)
		report.SlowCount++
		if len(report.Slow) < 10 {
			report.Slow = append(report.Slow, line)
		}
		if late > limit {
			report.LateCount++
			if len(report.Late) < 10 {
				report.Late = append(report.Late, line)
			}
		}
	}
	return report
}

// violations：超过所属窗口上限的延迟违反持久定时队列的保证；提前触发同样违反（handler 按持久化的截止时间判定，
// 不会在截止时间之前写 TimerFired）。
func (r timerLatencyReport) violations() []string {
	var out []string
	if r.LateCount > 0 {
		out = append(out, fmt.Sprintf("%d timers fired later than their limit (%s outside fault windows; leader faults %s): %v",
			r.LateCount, timerLatencyNormal, timerLatencyLeader, r.Late))
	}
	if r.Fired > 0 && r.P50 < 0 {
		out = append(out, fmt.Sprintf("timers fired before their deadline (p50 %dms)", r.P50))
	}
	return out
}

// warnings：超过 timerLatencyNormal 但落在故障窗口内、没有超过窗口上限的延迟。
func (r timerLatencyReport) warnings() []string {
	if r.SlowCount > r.LateCount {
		return []string{fmt.Sprintf("%d timers later than %s inside fault windows (max %dms): %v", r.SlowCount-r.LateCount, timerLatencyNormal, r.Max, r.Slow)}
	}
	return nil
}
