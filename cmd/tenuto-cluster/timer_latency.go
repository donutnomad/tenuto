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
//   - 故障时刻的 leader 被 kill、isolate、partition、pause 或数据库黑洞（心跳卡住，租约丢失）：新 leader 在租约
//     dueScannerLeaseTTL 到期后接任，截止时间落在故障前 timerLatencyNormal 到故障后 timerLatencyLeader 之间的 Timer
//     在注入时刻 + timerLatencyLeader 之前触发；
//   - 全部副本同时下线：截止时间落在下线窗口内的 Timer 在恢复时刻 + timerLatencyLeader 之前触发；
//   - 数据库黑洞与 isolate（任意目标）：目标副本在黑洞前已开始的事务停在 MySQL 里，持有的行锁（Run 的 execution state 行）
//     到连接恢复或副本的数据库读超时（dbReadTimeout）才释放，其他副本（含接任的 leader）触发这个 Run 的 Timer 在行锁上等待。
//     截止时间落在故障前 timerLatencyNormal 到故障结束（至多 dbReadTimeout）之间的 Timer 在故障结束 + timerLatencyNormal
//     之前触发。
//   - 注入时刻查不到 leader（锁读取失败或空窗）时，副本故障按 leader 处理并写入 Warnings。
const (
	timerLatencyNormal = 3 * time.Second
	dueScanInterval    = 2 * time.Second
	dueScannerLeaseTTL = 10 * time.Second
	// timerLatencyTakeoverMargin 是接任 leader 的开销余量：租约到期之后的抢锁、首轮扫描与触发（isolate leader 实测 12.23s）。
	timerLatencyTakeoverMargin = 2 * time.Second
	timerLatencyLeader         = dueScannerLeaseTTL + dueScanInterval + timerLatencyTakeoverMargin
	// dbReadTimeout 是服务端连接读超时的缺省值（server/app/config.go defaultDatabaseReadTimeout）：数据库黑洞时副本上挂起的
	// 事务在这个期限后断开连接，行锁随之释放。
	dbReadTimeout = 60 * time.Second
)

// timerLatencyReport 汇总用户 Timer 的触发延迟（毫秒）。Slow 列出超过 timerLatencyNormal 的前几个（带所属故障窗口），
// Late 列出超过所属窗口上限的前几个，LateCount 是它们的总数，EarlyCount 是提前触发（延迟为负）的个数，
// UnknownLeader 是注入时刻查不到 leader、按 leader 处理的副本故障数。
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

	EarlyCount    int `json:"early"`
	UnknownLeader int `json:"unknown_leader_faults,omitempty"`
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

// timerWindow 是一段允许 Timer 更晚触发的时间：截止时间落在 [From, End + Slack] 内的 Timer 最晚在 End + Slack 触发
// （End 是 leader 受影响的注入时刻、全部副本恢复的时刻，或数据库黑洞的行锁释放时刻）。
type timerWindow struct {
	From, End time.Time
	Slack     time.Duration
	Reason    string
}

// dbStallAction 是让目标副本与数据库之间的流量停滞的故障：目标副本已开始的事务挂在 MySQL 里，行锁不释放。
func dbStallAction(action string) bool {
	name, _, _ := strings.Cut(action, " ")
	return name == actionDBBlackhole || name == actionIsolate
}

// leaderFaultAction 是 leader 受影响时到期扫描要等租约接任的故障：kill 与 pause 让它停止续租，isolate、partition 与
// db-blackhole 把它与数据库或其他副本隔开（心跳卡住，租约丢失）。
func leaderFaultAction(action string) bool {
	name, _, _ := strings.Cut(action, " ")
	switch name {
	case actionKillLeader, actionKillReplica, actionPauseReplica, actionPartition, actionIsolate, actionDBBlackhole, actionUpgradeStop:
		return true
	}
	return false
}

// replicaDownAction 让副本进程停止服务。
func replicaDownAction(action string) bool {
	name, _, _ := strings.Cut(action, " ")
	switch name {
	case actionKillLeader, actionKillReplica, actionPauseReplica, actionUpgradeStop:
		return true
	}
	return false
}

// timerWindows 由故障时间线得出放宽上限的窗口：leader 受影响的窗口（Leader 由 recordFault 在注入时刻得出：目标是扫描
// leader、目标含全部副本，或查不到 leader）、数据库停滞的行锁窗口（任意目标），以及全部副本同时下线的窗口。
func timerWindows(faults []faultEvent, replicas int) []timerWindow {
	var windows []timerWindow
	type downSpan struct {
		target   string
		from, to time.Time
	}
	var spans []downSpan
	for i, fault := range faults {
		if fault.Leader && leaderFaultAction(fault.Action) {
			windows = append(windows, timerWindow{From: fault.At.Add(-timerLatencyNormal), End: fault.At,
				Slack: timerLatencyLeader, Reason: fmt.Sprintf("leader fault %s %s at %s", fault.Action, fault.Target, fault.At.Format("15:04:05.000"))})
		}
		if dbStallAction(fault.Action) {
			// 行锁在停滞结束（heal）时释放；没有 heal 或停滞超过读超时时，副本在 dbReadTimeout 后断开连接。
			end := fault.At.Add(dbReadTimeout)
			for _, next := range faults[i+1:] {
				if next.Target == fault.Target && next.Action == actionHeal {
					if next.At.Before(end) {
						end = next.At
					}
					break
				}
			}
			windows = append(windows, timerWindow{From: fault.At.Add(-timerLatencyNormal), End: end, Slack: timerLatencyNormal,
				Reason: fmt.Sprintf("db stall %s %s at %s (row locks held until %s)", fault.Action, fault.Target, fault.At.Format("15:04:05.000"), end.Format("15:04:05.000"))})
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
			windows = append(windows, timerWindow{From: span.from.Add(-timerLatencyNormal), End: to, Slack: timerLatencyLeader,
				Reason: fmt.Sprintf("all replicas down %s-%s", span.from.Format("15:04:05.000"), to.Format("15:04:05.000"))})
		}
	}
	return windows
}

// limitFor 返回截止时间 deadline 的 Timer 的延迟上限与所属窗口的说明（没有窗口时是 timerLatencyNormal 与空串）：
// max(timerLatencyNormal, End + Slack - deadline)。
func limitFor(windows []timerWindow, deadline time.Time) (time.Duration, string) {
	limit, reason := timerLatencyNormal, ""
	for _, w := range windows {
		until := w.End.Add(w.Slack)
		if !deadline.Before(w.From) && !deadline.After(until) && until.Sub(deadline) > limit {
			limit, reason = until.Sub(deadline), w.Reason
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
	for _, fault := range faults {
		if fault.LeaderUnknown && leaderFaultAction(fault.Action) {
			report.UnknownLeader++
		}
	}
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
	for _, l := range latencies {
		if l.ms >= 0 {
			break
		}
		report.EarlyCount++
	}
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
	if r.EarlyCount > 0 {
		out = append(out, fmt.Sprintf("%d timers fired before their deadline", r.EarlyCount))
	}
	return out
}

// warnings：超过 timerLatencyNormal 但落在故障窗口内、没有超过窗口上限的延迟。
func (r timerLatencyReport) warnings() []string {
	var out []string
	if r.SlowCount > r.LateCount {
		out = append(out, fmt.Sprintf("%d timers later than %s inside fault windows (max %dms): %v", r.SlowCount-r.LateCount, timerLatencyNormal, r.Max, r.Slow))
	}
	if r.UnknownLeader > 0 {
		out = append(out, fmt.Sprintf("%d replica faults injected while the due-scanner leader was unknown (lock unreadable or vacant); treated as leader faults", r.UnknownLeader))
	}
	return out
}
