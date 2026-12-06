package executionrepo

import (
	"fmt"
	"maps"
	"slices"
	"sort"
	"time"

	"github.com/donutnomad/gsql"
	"github.com/donutnomad/gsql/field"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/domain/sticky"
	infradb "github.com/donutnomad/tenuto/server/infra/db"
)

// stickyTimeoutInterval 是 sticky.ScheduleToStartTimeout 写成 DATE_ADD 的间隔。
var stickyTimeoutInterval = fmt.Sprintf("%d MICROSECOND", sticky.ScheduleToStartTimeout.Microseconds())

// dueItemRow 是 ListDueItems 的 UNION ALL 结果的一行。
type dueItemRow struct {
	Kind             string    `gorm:"column:kind"`
	RunID            string    `gorm:"column:run_id"`
	ScheduledEventID int64     `gorm:"column:scheduled_event_id"`
	Deadline         time.Time `gorm:"column:deadline"`
}

// ListDueItems 实现 execution.DueItemStore。每种事项一段走索引范围扫描的子查询（ORDER BY 到期列 LIMIT limit，顺序直接
// 来自索引，读够即停），合成一条 UNION ALL，结果在 Go 里按截止时间排序：
//
//	Run 执行截止时间   idx_workflow_runs_status_deadline (status, deadline_at)
//	Run 截止时间       idx_workflow_runs_status_run_deadline (status, run_deadline_at)
//	Scheduled timer   idx_timer_states_status (status, deadline)
//	Activity 超时      idx_activity_states_status (status, timeout_at)，Scheduled 与 Started 各一段
//	WFT 超时           idx_wf_exec_states_wft_timeout (workflow_task_timeout_at)
//	WFT 失败退避       idx_wf_exec_states_wft_retry (workflow_task_retry_at)
//	sticky 回落        idx_wf_exec_states_sticky_open_wft (open_workflow_task_scheduled_at, sticky_worker_identity)
//
// sticky 回落不另存到期列：期限是 open WFT 的调度时间加 sticky.ScheduleToStartTimeout，查询把期限参数换算成调度时间的
// 上界（open_workflow_task_scheduled_at <= dueBefore - 超时），在索引第一列上做范围扫描并按它排序，sticky_worker_identity
// <> ” 在同一个索引里过滤，只为窗口内的行回表取 open_workflow_task_event_id；截止时间由 DATE_ADD 在结果里算出。会话
// 是否仍 Bound 不在 SQL 里判定（要比较执行代数与 blocked_json 里的 LastAbandonedEventID），到期时由
// FallBackStickySession 判定，失效的会话在那里清除、离开这一段。
//
// timer 与 Activity 在 Run 结束的事务里转 run_closed，Scheduled / Started 的行只属于运行中的 Run；两个 WFT 到期列与 open
// WFT 的调度时间在 Run 结束时随 WFT 投影与 blocked 清空，都不需要关联 tenuto_runs。
func (s *Repository) ListDueItems(dueBefore time.Time, limit int) ([]execution.DueItem, error) {
	runs, timers, activities, states := RunSchema, TimerStateSchema, ActivityStateSchema, WorkflowExecutionStateSchema
	running := string(history.StatusRunning)
	zero := gsql.Lit(int64(0)).As("scheduled_event_id")
	kind := func(k execution.DueItemKind) field.IField { return gsql.Lit(string(k)).As("kind") }
	scheduledBefore := dueBefore.Add(-sticky.ScheduleToStartTimeout)
	parts := []*gsql.QueryBuilder{
		gsql.Select(kind(execution.DueRunExecutionTimeout), runs.ID.As("run_id"), zero, runs.DeadlineAt.As("deadline")).
			From(runs).Where(runs.Status.Eq(running), runs.DeadlineAt.Lte(&dueBefore)).Order(runs.DeadlineAt).Limit(limit),
		gsql.Select(kind(execution.DueRunTimeout), runs.ID.As("run_id"), zero, runs.RunDeadlineAt.As("deadline")).
			From(runs).Where(runs.Status.Eq(running), runs.RunDeadlineAt.Lte(&dueBefore)).Order(runs.RunDeadlineAt).Limit(limit),
		gsql.Select(kind(execution.DueTimer), timers.RunID.As("run_id"), timers.ScheduledEventID.As("scheduled_event_id"), timers.Deadline.As("deadline")).
			From(timers).Where(timers.Status.Eq(string(execution.TimerStatusEnums.Scheduled)), timers.Deadline.Lte(dueBefore)).
			Order(timers.Deadline).Limit(limit),
	}
	for _, status := range []execution.ActivityStatus{execution.ActivityStatusEnums.Scheduled, execution.ActivityStatusEnums.Started} {
		parts = append(parts, gsql.Select(kind(execution.DueActivityTimeout), activities.RunID.As("run_id"),
			activities.ScheduledEventID.As("scheduled_event_id"), activities.TimeoutAt.As("deadline")).
			From(activities).Where(activities.Status.Eq(string(status)), activities.TimeoutAt.Lte(&dueBefore)).
			Order(activities.TimeoutAt).Limit(limit))
	}
	parts = append(parts,
		gsql.Select(kind(execution.DueWorkflowTaskTimeout), states.RunID.As("run_id"),
			states.OpenWorkflowTaskEventID.As("scheduled_event_id"), states.WorkflowTaskTimeoutAt.As("deadline")).
			From(states).Where(states.WorkflowTaskTimeoutAt.Lte(&dueBefore)).Order(states.WorkflowTaskTimeoutAt).Limit(limit),
		gsql.Select(kind(execution.DueWorkflowTaskRetry), states.RunID.As("run_id"), zero, states.WorkflowTaskRetryAt.As("deadline")).
			From(states).Where(states.WorkflowTaskRetryAt.Lte(&dueBefore)).Order(states.WorkflowTaskRetryAt).Limit(limit),
		gsql.Select(kind(execution.DueStickyFallback), states.RunID.As("run_id"), states.OpenWorkflowTaskEventID.As("scheduled_event_id"),
			states.OpenWorkflowTaskScheduledAt.AddInterval(stickyTimeoutInterval).As("deadline")).
			From(states).Where(states.OpenWorkflowTaskScheduledAt.Lte(&scheduledBefore), states.StickyWorkerIdentity.Not("")).
			Order(states.OpenWorkflowTaskScheduledAt).Limit(limit),
	)
	table := gsql.DefineTable[any, dueItemRow]("due_items", dueItemRow{}, gsql.UnionAll(parts...))
	rows, err := infradb.Find(s.db, gsql.SelectG[dueItemRow](gsql.Star).From(&table))
	if err != nil {
		return nil, err
	}
	items := make([]execution.DueItem, 0, len(rows))
	for _, row := range rows {
		items = append(items, execution.DueItem{
			Kind: execution.DueItemKind(row.Kind), RunID: row.RunID, ScheduledEventID: row.ScheduledEventID, Deadline: row.Deadline,
		})
	}
	sort.SliceStable(items, func(i, j int) bool { return items[i].Deadline.Before(items[j].Deadline) })
	return items, nil
}

// ListUnindexedDueRunIDs 实现 execution.DueItemStore：上一版本副本写下的、到期列为 NULL 的行。两条查询：
//
//	已 started 的 open WFT 没有 workflow_task_timeout_at   idx_workflow_execution_states_open_wft 的范围，
//	                                                        open_workflow_task_scheduled_at 为 NULL 即已 started
//	blocked 的 Run 没有 workflow_task_retry_at              idx_workflow_execution_states_blocked，按主键关联 tenuto_runs
//	                                                        排除 ConfigError 暂停的 Run（它们的重试时刻被清掉，等恢复）
//
// 第一条要回表检查每个 open WFT 的行，扫描器只每 legacy 周期调用一次。下一版本删除。
func (s *Repository) ListUnindexedDueRunIDs(limit int) ([]string, error) {
	states, runs := WorkflowExecutionStateSchema, RunSchema
	running := string(history.StatusRunning)
	notPaused := gsql.InnerJoin(&runs).On(runs.ID.EqF(states.RunID)).And(runs.ConfigError.Eq(""))
	queries := []*gsql.QueryBuilderG[string]{
		gsql.PluckG[string](states.RunID).From(states).Where(states.OpenWorkflowTaskEventID.Gt(0),
			states.OpenWorkflowTaskScheduledAt.IsNull(), states.WorkflowTaskTimeoutAt.IsNull(), states.Status.Eq(running)),
		gsql.PluckG[string](states.RunID).From(states).Join(notPaused).Where(states.Blocked.Eq(true),
			states.WorkflowTaskRetryAt.IsNull(), states.Status.Eq(running)),
	}
	candidates := map[string]struct{}{}
	for _, query := range queries {
		if limit > 0 {
			query = query.Limit(limit)
		}
		rows, err := infradb.Find(s.db, query)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			candidates[*row] = struct{}{}
		}
	}
	runIDs := slices.Sorted(maps.Keys(candidates))
	if len(runIDs) == 0 {
		return nil, nil
	}
	return runIDs, nil
}

// ListRecoveryRunIDs 实现 execution.Store 的恢复候选查询。每个条件一条走索引的查询，只取仍为 Running 的 Run，结果在
// Go 里合并去重。Scheduled 的 Activity 只属于运行中的 Run（Run 结束的事务把它转 run_closed），不关联 runs；execution
// state 按 run_id 关联 runs 过滤状态：
//
//	Scheduled Activity    idx_activity_states_status (status, timeout_at) 的前缀
//	open WFT              idx_workflow_execution_states_open_wft
//	待调度 WFT            idx_workflow_execution_states_needs_wft
func (s *Repository) ListRecoveryRunIDs() ([]string, error) {
	running := string(history.StatusRunning)
	runs, activities, states := RunSchema, ActivityStateSchema, WorkflowExecutionStateSchema
	statesOfRunning := gsql.InnerJoin(&runs).On(runs.ID.EqF(states.RunID)).And(runs.Status.Eq(running))
	queries := []*gsql.QueryBuilderG[string]{
		gsql.PluckG[string](activities.RunID).From(activities).
			Where(activities.Status.Eq(string(execution.ActivityStatusEnums.Scheduled))),
		gsql.PluckG[string](states.RunID).From(states).Join(statesOfRunning).Where(states.OpenWorkflowTaskEventID.Gt(0)),
		gsql.PluckG[string](states.RunID).From(states).Join(statesOfRunning).Where(states.NeedsWorkflowTask.Eq(true)),
	}
	candidates := map[string]struct{}{}
	for _, query := range queries {
		rows, err := infradb.Find(s.db, query.Distinct())
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			candidates[*row] = struct{}{}
		}
	}
	runIDs := slices.Sorted(maps.Keys(candidates))
	if len(runIDs) == 0 {
		return nil, nil
	}
	return runIDs, nil
}
