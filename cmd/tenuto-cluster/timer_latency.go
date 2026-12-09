package main

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"time"
)

// 用户 Timer 的产品语义只有两条：不早于截止时间触发；最终一定触发。几秒的延迟是正常的，故障下的延迟上界只作观测值。
// 判定只有三项：
//   - 提前触发（早于持久化的截止时间）；
//   - 延迟超过 timerStuckAfter：抓无界卡住（例如挂起事务的行锁一直不释放），不是延迟 SLA；
//   - 到记录结束仍未触发的到期 Timer：由 checkDatabase 对已关闭 Run 的 Timer 状态与 Run 收尾的核对覆盖，这里不重复。

// timerStuckAfter 是卡死阈值（-timer-stuck-after 覆盖）。
var timerStuckAfter = 60 * time.Second

// timerFaultWindow 把 Timer 归到故障时段：截止时间落在某次注入故障之后这段时间内的 Timer 记入该故障。
const timerFaultWindow = 30 * time.Second

// timerLatencyReport 汇总用户 Timer 的触发延迟（毫秒）。分位数与 ByFault 只是观测信息，不参与判定；
// StuckCount 是延迟超过 timerStuckAfter 的个数，EarlyCount 是提前触发（延迟为负）的个数。
type timerLatencyReport struct {
	Fired int64 `json:"fired"`
	P50   int64 `json:"p50_ms"`
	P90   int64 `json:"p90_ms"`
	P99   int64 `json:"p99_ms"`
	Max   int64 `json:"max_ms"`
	// ByFault 按故障动作给出延迟分布，键是故障动作（"none" 表示截止时间不在任何故障的 timerFaultWindow 内）。
	ByFault map[string]faultLatency `json:"by_fault,omitempty"`

	StuckCount int      `json:"stuck"`
	Stuck      []string `json:"stuck_samples,omitempty"`
	EarlyCount int      `json:"early"`
	Early      []string `json:"early_samples,omitempty"`
}

// faultLatency 是归入同一类故障的 Timer 的延迟分布（毫秒）。
type faultLatency struct {
	Count int   `json:"count"`
	P50   int64 `json:"p50_ms"`
	Max   int64 `json:"max_ms"`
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
func checkTimerLatency(ctx context.Context, db *sql.DB, namespace string, faults []faultEvent) (timerLatencyReport, error) {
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
	return summarizeTimerLatency(samples, faults), nil
}

// faultKey 返回截止时间 deadline 所属的故障动作：最近一次在 deadline 之前（timerFaultWindow 内）注入的故障。
func faultKey(faults []faultEvent, deadline time.Time) string {
	key := "none"
	for _, fault := range faults {
		if !isInjectedFault(fault.Action) || fault.At.After(deadline) {
			continue
		}
		if deadline.Sub(fault.At) <= timerFaultWindow {
			key, _, _ = strings.Cut(fault.Action, " ")
		}
	}
	return key
}

// summarizeTimerLatency 按触发延迟（FiredAt - Deadline，提前触发记为负数）计算分位数（最近秩法）与按故障的分布。
func summarizeTimerLatency(samples []timerLatencySample, faults []faultEvent) timerLatencyReport {
	report := timerLatencyReport{Fired: int64(len(samples))}
	if len(samples) == 0 {
		return report
	}
	type latency struct {
		ms     int64
		sample timerLatencySample
	}
	latencies := make([]latency, len(samples))
	byFault := map[string][]int64{}
	for i, sample := range samples {
		ms := sample.FiredAt.Sub(sample.Deadline).Milliseconds()
		latencies[i] = latency{ms: ms, sample: sample}
		key := faultKey(faults, sample.Deadline)
		byFault[key] = append(byFault[key], ms)
	}
	slices.SortFunc(latencies, func(a, b latency) int { return cmp.Compare(a.ms, b.ms) })
	nearest := func(sorted []int64, q float64) int64 {
		rank := int(q*float64(len(sorted))+0.999999) - 1
		return sorted[max(0, min(rank, len(sorted)-1))]
	}
	all := make([]int64, len(latencies))
	for i, l := range latencies {
		all[i] = l.ms
	}
	report.P50, report.P90, report.P99, report.Max = nearest(all, 0.50), nearest(all, 0.90), nearest(all, 0.99), all[len(all)-1]
	report.ByFault = map[string]faultLatency{}
	for key, list := range byFault {
		slices.Sort(list)
		report.ByFault[key] = faultLatency{Count: len(list), P50: nearest(list, 0.50), Max: list[len(list)-1]}
	}
	describe := func(l latency) string {
		return fmt.Sprintf("%s#%d %dms (deadline %s)", l.sample.RunID, l.sample.ScheduledEventID, l.ms, l.sample.Deadline.Format("15:04:05.000"))
	}
	for _, l := range latencies {
		if l.ms >= 0 {
			break
		}
		report.EarlyCount++
		if len(report.Early) < 10 {
			report.Early = append(report.Early, describe(l))
		}
	}
	for i := len(latencies) - 1; i >= 0; i-- {
		if time.Duration(latencies[i].ms)*time.Millisecond <= timerStuckAfter {
			break
		}
		report.StuckCount++
		if len(report.Stuck) < 10 {
			report.Stuck = append(report.Stuck, describe(latencies[i]))
		}
	}
	return report
}

// violations：提前触发（handler 按持久化的截止时间判定，不会在截止时间之前写 TimerFired）与卡死。
func (r timerLatencyReport) violations() []string {
	var out []string
	if r.EarlyCount > 0 {
		out = append(out, fmt.Sprintf("%d timers fired before their deadline: %v", r.EarlyCount, r.Early))
	}
	if r.StuckCount > 0 {
		out = append(out, fmt.Sprintf("%d timers fired later than the stuck threshold %s: %v", r.StuckCount, timerStuckAfter, r.Stuck))
	}
	return out
}
