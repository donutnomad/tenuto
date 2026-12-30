package schedules

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/server/biz/domain/clock"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/domain/schedule"
	"github.com/google/uuid"
)

// UseCase 编排 Schedule 的增删改查与触发。
type UseCase struct {
	repo   schedule.Repository
	firer  schedule.Firer
	clock  clock.Clock
	logger *slog.Logger
}

func NewUseCase(repo schedule.Repository, firer schedule.Firer, clk clock.Clock, logger *slog.Logger) *UseCase {
	return &UseCase{repo: repo, firer: firer, clock: clk, logger: logger}
}

func (u *UseCase) Create(req CreateRequest) (*schedule.Schedule, error) {
	req.Namespace = protocol.NormalizeNamespace(req.Namespace)
	entity, err := schedule.New(uuid.NewString(), schedule.NewParams(req), u.clock.Now())
	if err != nil {
		return nil, err
	}
	if err := u.repo.CreateSchedule(entity); err != nil {
		return nil, err
	}
	return entity, nil
}

func (u *UseCase) Get(namespace, scheduleID string) (*schedule.Schedule, error) {
	return u.repo.GetSchedule(protocol.NormalizeNamespace(namespace), scheduleID)
}

func (u *UseCase) Update(namespace, scheduleID string, req UpdateRequest) (*schedule.Schedule, error) {
	entity, err := u.Get(namespace, scheduleID)
	if err != nil {
		return nil, err
	}
	if err := entity.Update(schedule.Changes(req), u.clock.Now()); err != nil {
		return nil, err
	}
	if err := u.repo.UpdateSchedule(entity); err != nil {
		return nil, err
	}
	return entity, nil
}

func (u *UseCase) Delete(namespace, scheduleID string) error {
	return u.repo.DeleteSchedule(protocol.NormalizeNamespace(namespace), scheduleID)
}

func (u *UseCase) Pause(namespace, scheduleID string) error {
	entity, err := u.Get(namespace, scheduleID)
	if err != nil {
		return err
	}
	entity.Pause(u.clock.Now())
	return u.repo.UpdateSchedule(entity)
}

func (u *UseCase) Resume(namespace, scheduleID string) error {
	entity, err := u.Get(namespace, scheduleID)
	if err != nil {
		return err
	}
	entity.Resume(u.clock.Now())
	return u.repo.UpdateSchedule(entity)
}

func (u *UseCase) List(filter ListFilter) (ListResult, error) {
	filter.Namespace = protocol.NormalizeNamespace(filter.Namespace)
	all, err := u.repo.ListSchedules(filter.Namespace)
	if err != nil {
		return ListResult{}, err
	}
	items := make([]schedule.Schedule, 0, len(all))
	for _, entity := range all {
		if filter.WorkflowType != "" && entity.WorkflowType != filter.WorkflowType {
			continue
		}
		if filter.Paused != nil && entity.Paused != *filter.Paused {
			continue
		}
		items = append(items, *entity)
	}
	sort.Slice(items, func(i, j int) bool { return items[i].CreatedAt.Before(items[j].CreatedAt) })
	total := len(items)
	limit := filter.Limit
	if limit <= 0 {
		limit = 50
	}
	offset := min(max(filter.Offset, 0), total)
	return ListResult{Items: items[offset : offset+min(limit, total-offset)], Total: total}, nil
}

// Trigger 立即触发一次，同样遵守 Overlap Policy：SKIP 下上一次启动的执行链仍在运行时返回 schedule.ErrOverlapSkipped。
// 与 Temporal 的 TriggerImmediately 一致，手动触发不改变 NextRunAt：积压的到期点照常按 catchup window 补触发。
// Workflow ID 取触发时刻（秒级），同一秒内重复触发（含并发的两次）返回同一个 Run，不重复记录。返回启动的 Run 的
// Workflow ID 与 Run ID。
//
// 启动与记录在一个事务里提交。与另一次启动并发时记录的比较失败，这里重读记录、重新判定 Overlap Policy；连续
// triggerAttempts 次都被抢先时返回 schedule.ErrConcurrentUpdate。
func (u *UseCase) Trigger(ctx context.Context, namespace, scheduleID string) (workflowID, runID string, err error) {
	namespace = protocol.NormalizeNamespace(namespace)
	for range triggerAttempts {
		var entity *schedule.Schedule
		entity, err = u.Get(namespace, scheduleID)
		if err != nil {
			return "", "", err
		}
		allows, readErr := u.overlapAllowsStart(entity)
		if readErr != nil {
			return "", "", readErr
		}
		if !allows {
			return "", "", fmt.Errorf("%w: schedule %s/%s last run %s", schedule.ErrOverlapSkipped, namespace, scheduleID, entity.LastRunID)
		}
		now := u.clock.Now()
		workflowID = entity.RunWorkflowID(now)
		runID, err = u.firer.StartWorkflowForCron(execution.WithHeader(ctx, entity.Header), entity.Namespace, entity.WorkflowType, workflowID, entity.Input, entity.RunSearchAttributes(now), entity.NewStart(workflowID, now))
		if err == nil {
			return workflowID, runID, nil
		}
		if !errors.Is(err, execution.ErrScheduleStartConflict) {
			return "", "", err
		}
	}
	return "", "", fmt.Errorf("%w: %w", schedule.ErrConcurrentUpdate, err)
}

// triggerAttempts 是一次手动触发在记录被抢先时的尝试次数。
const triggerAttempts = 3

// FireDue 扫描到期的 Schedule 并逐一触发；入口和循环内均检查 ctx。
func (u *UseCase) FireDue(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	due, err := u.repo.ListDueSchedules(u.clock.Now())
	if err != nil {
		u.logger.Error("schedule driver: list due schedules failed", "err", err)
		return
	}
	for _, entity := range due {
		if ctx.Err() != nil {
			return
		}
		u.fire(ctx, entity)
	}
}

// FireBatchSize 是一次扫描里一个 Schedule 最多处理的到期点数。停机恢复后补触发的到期点分多轮扫描处理，每个到期点的
// 启动是独立的事务。
const FireBatchSize = 100

// fire 处理单个到期 Schedule，语义与 Temporal scheduler 的 processTimeRange 一致：错过的到期点逐个判定。
//  1. SkipUnstartable 跳过超出 catchup window 的到期点（计入 MissedCatchupWindow）与超出 MaxBufferSize 的较早到期点
//     （计入 BufferDropped），CAS 推进 NextRunAt 后保存计数。
//  2. 从 NextRunAt 起逐个处理不晚于 now 的到期点（每轮最多 FireBatchSize 个）：Overlap Policy 检查 → 以到期点的
//     Workflow ID 启动 Run，同一个事务记录这次启动 → CAS 把 NextRunAt 推进到这个到期点的下一个 cron 时刻。
//
// SKIP 的互斥由启动事务里的比较保证：记录仍是 Overlap Policy 检查时读到的上一次启动，Run 才创建。手动触发、到期触发与
// 多个实例之间同样成立。
//
// 先启动再推进：两步之间进程退出时 NextRunAt 仍是这次到期点，下一轮扫描以同一个 Workflow ID 重新启动。Cron 启动按
// Workflow ID 去重（见 Firer.StartWorkflowForCron），重新启动返回已启动的 Run，不会重复执行；多个实例同时触发同一个
// 到期点时同样只启动一个 Run。启动失败的处理见 startFailed：暂时性错误按退避重试，最多
// schedule.StartRetryTimeout，配置错误立即丢弃；退避期间每轮扫描仍执行第 1 步。
func (u *UseCase) fire(ctx context.Context, entity *schedule.Schedule) {
	now := u.clock.Now()
	missed, dropped := entity.MissedCatchupWindow, entity.BufferDropped
	if previous, skipped := entity.SkipUnstartable(now); skipped {
		if !u.casNextRunAt(entity, previous) {
			return
		}
		u.logger.Warn("schedule driver: skipped fire times outside the catch-up window or over the buffer limit",
			"namespace", entity.Namespace, "schedule_id", entity.ID,
			"missed_catchup_window", entity.MissedCatchupWindow-missed, "buffer_dropped", entity.BufferDropped-dropped,
			"catchup_window", entity.CatchupWindow, "next_run_at", entity.NextRunAt)
		if err := u.repo.UpdateSchedule(entity); err != nil {
			u.logger.Warn("schedule driver: update skipped fire counters failed", "namespace", entity.Namespace, "schedule_id", entity.ID, "err", err)
		}
	}
	for range FireBatchSize {
		if ctx.Err() != nil || !entity.DueForFire(now) {
			return
		}
		if !u.fireAt(ctx, entity, now) {
			return
		}
	}
}

// fireAt 处理到期点 NextRunAt，返回 false 表示这一轮不再继续（启动失败后等待重试，或 CAS、启动记录被抢先）。
func (u *UseCase) fireAt(ctx context.Context, entity *schedule.Schedule, now time.Time) bool {
	fireTime := *entity.NextRunAt
	// 启动重试状态随 Schedule 落库（StartRetryFor），leader 切换或进程重启后接着原来的退避计时。
	attempts, nextAttempt := entity.StartRetryFor(fireTime)
	if attempts > 0 && now.Before(nextAttempt) {
		return false
	}
	allows, err := u.overlapAllowsStart(entity)
	if err != nil {
		// 这个到期点能否启动还不知道，与启动失败一样保留到期点、退避重试。
		return u.startFailed(entity, attempts, now, err)
	}
	if !allows {
		u.logger.Info("schedule driver: last run is still running, skipping", "namespace", entity.Namespace, "schedule_id", entity.ID, "fire_time", fireTime.UTC().Format(time.RFC3339), "last_run_id", entity.LastRunID, "overlap_policy", entity.OverlapPolicy)
		return u.casNextRunAt(entity, entity.AdvanceNextRunAt(fireTime, now))
	}

	// 触发 workflow（标记 Initiator=Cron），Workflow ID 取这次的到期点
	start := entity.NewStart(entity.RunWorkflowID(fireTime), now)
	runID, err := u.firer.StartWorkflowForCron(execution.WithHeader(ctx, entity.Header), entity.Namespace, entity.WorkflowType, start.WorkflowID, entity.Input, entity.RunSearchAttributes(fireTime), start)
	if errors.Is(err, execution.ErrScheduleStartConflict) {
		u.logger.Info("schedule driver: the schedule recorded another start, checking again on the next scan", "namespace", entity.Namespace, "schedule_id", entity.ID, "fire_time", fireTime.UTC().Format(time.RFC3339))
		return false
	}
	if errors.Is(err, execution.ErrCurrentRunConflict) {
		u.logger.Info("schedule driver: run for this fire time is already running", "namespace", entity.Namespace, "schedule_id", entity.ID, "fire_time", fireTime.UTC().Format(time.RFC3339))
		return u.casNextRunAt(entity, entity.AdvanceNextRunAt(fireTime, now))
	}
	if err != nil {
		if ctx.Err() != nil {
			return false
		}
		return u.startFailed(entity, attempts, now, err)
	}
	start.RunID = runID
	return u.advanceStarted(entity, start, fireTime, now)
}

// advanceStarted 在到期点 fireTime 的 Run 已启动（启动记录随启动写入）后 CAS 推进 NextRunAt，返回 false 表示 CAS 被抢先。
func (u *UseCase) advanceStarted(entity *schedule.Schedule, start execution.ScheduleStart, fireTime, now time.Time) bool {
	// 同一轮扫描里下一个到期点在这次启动之上判定与比较
	entity.NoteStart(start)
	if !u.casNextRunAt(entity, entity.AdvanceNextRunAt(fireTime, now)) {
		return false
	}
	// 清除重试状态（失败无害，NextRunAt 已通过 CAS 推进，旧的重试状态不再匹配）
	if entity.StartRetryFireTime != nil {
		entity.ClearStartRetry()
		if err := u.repo.UpdateSchedule(entity); err != nil {
			u.logger.Warn("schedule driver: clear start retry state failed", "namespace", entity.Namespace, "schedule_id", entity.ID, "err", err)
		}
	}
	return true
}

// startFailed 处理到期点 NextRunAt 的一次启动失败，语义与 Temporal scheduler 的 processBuffer 一致：
//   - 暂时性错误：把重试状态写进 Schedule（RecordStartRetry，只写这三列），按 schedule.StartRetryBackoff 退避（1s 起翻倍，
//     最长 60s）后由之后的扫描重试，返回 false；退避期间不睡眠，其他 Schedule 与这个 Schedule 的跳过检查照常进行；
//     重试状态落库，leader 切换后新 leader 接着原来的次数与退避计时；写入失败只记日志，下一轮按第一次尝试处理；
//   - 配置错误（schedule.IsConfigStartError），或下一次尝试会晚于到期点之后的 schedule.StartRetryTimeout：丢弃这个
//     到期点，计入 StartFailed，CAS 推进 NextRunAt，返回 true 继续处理后面的到期点。丢弃之前先用 Firer.CronRunStarted
//     确认启动是否其实已经提交，已提交时按启动成功记录，不计入 StartFailed。
//
// catchup window 小于 1 小时时，fire 的 SkipUnstartable 先截断重试，到期点计入 MissedCatchupWindow：有效期限是
// min(catchup window, 1 小时)，同 Temporal。
//
// 重试期限从到期点起算：准时处理的到期点第一次尝试就在到期点，期限即第一次尝试之后 1 小时（Temporal startWorkflow 的
// ScheduleToCloseTimeout 上限）；补触发时已落后 1 小时以上的到期点只尝试一次。这样启动持续失败时 NextRunAt 最多落后
// now 1 小时，恢复后补出的到期点不超过这 1 小时内的（按 Overlap Policy），不会逐个到期点各重试 1 小时而越积越多。
//
// attempts 是这个到期点之前已失败的次数，第一次失败时为 0。
func (u *UseCase) startFailed(entity *schedule.Schedule, attempts int, now time.Time, err error) bool {
	fireTime := *entity.NextRunAt
	attempts++
	nextAttempt := now.Add(schedule.StartRetryBackoff(attempts))
	configErr := schedule.IsConfigStartError(err)
	if !configErr && nextAttempt.Sub(fireTime) <= schedule.StartRetryTimeout {
		entity.RecordStartRetry(fireTime, attempts, nextAttempt)
		if updateErr := u.repo.UpdateSchedule(entity); updateErr != nil {
			u.logger.Warn("schedule driver: save start retry state failed", "namespace", entity.Namespace, "schedule_id", entity.ID, "err", updateErr)
		}
		u.logger.Warn("schedule driver: start workflow failed, will retry", "namespace", entity.Namespace, "schedule_id", entity.ID,
			"fire_time", fireTime.UTC().Format(time.RFC3339), "attempt", attempts, "next_attempt", nextAttempt, "err", err)
		return false
	}
	// 启动可能已经提交，只是提交之后入队失败或应答丢失：丢弃之前按到期点的 Workflow ID（即 requestID）确认一次，
	// 已启动时按启动成功推进。确认本身失败时照常丢弃。
	runID, lookupErr := u.firer.CronRunStarted(entity.Namespace, entity.RunWorkflowID(fireTime))
	if lookupErr != nil {
		u.logger.Warn("schedule driver: check whether the failed start took effect failed", "namespace", entity.Namespace, "schedule_id", entity.ID,
			"fire_time", fireTime.UTC().Format(time.RFC3339), "err", lookupErr)
	}
	if runID != "" {
		u.logger.Warn("schedule driver: start workflow returned an error but the run was started", "namespace", entity.Namespace, "schedule_id", entity.ID,
			"fire_time", fireTime.UTC().Format(time.RFC3339), "run_id", runID, "err", err)
		start := entity.NewStart(entity.RunWorkflowID(fireTime), now)
		start.RunID = runID
		return u.advanceStarted(entity, start, fireTime, now)
	}
	u.logger.Error("schedule driver: start workflow failed, dropping this fire time", "namespace", entity.Namespace, "schedule_id", entity.ID,
		"fire_time", fireTime.UTC().Format(time.RFC3339), "attempts", attempts, "config_error", configErr, "err", err)
	if !u.casNextRunAt(entity, entity.DropFailedStart(now)) {
		return false
	}
	entity.ClearStartRetry()
	if err := u.repo.UpdateSchedule(entity); err != nil {
		u.logger.Warn("schedule driver: update start_failed failed", "namespace", entity.Namespace, "schedule_id", entity.ID, "err", err)
	}
	return true
}

// overlapAllowsStart 按 Overlap Policy 判定能否启动：需要时读取上一次启动的执行链，按 LastWorkflowID 与 LastRunID
// 各读一次，规则见 schedule.(*Schedule).AllowsStart。按 Workflow ID 读不受保留期回收较早几代的影响；按 Run ID 读覆盖
// LastWorkflowID 为空或落后于 LastRunID 的记录（升级前写下的行）。
// 状态读取失败时返回错误，这次触发留给重试。
func (u *UseCase) overlapAllowsStart(entity *schedule.Schedule) (bool, error) {
	if !entity.ChecksPreviousRun() {
		return true, nil
	}
	if entity.LastWorkflowID != "" {
		if allows, err := entity.AllowsStart(u.firer.WorkflowRunStatus(entity.Namespace, entity.LastWorkflowID)); err != nil || !allows {
			return false, wrapReadLastRun(err)
		}
	}
	if entity.LastRunID == "" {
		return true, nil
	}
	allows, err := entity.AllowsStart(u.firer.CurrentRunStatus(entity.LastRunID))
	return allows, wrapReadLastRun(err)
}

func wrapReadLastRun(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("read the status of the last run: %w", err)
}

// casNextRunAt 以 previous 为比较值落库 entity 已推进的 NextRunAt，返回 false 表示被抢占或出错。
func (u *UseCase) casNextRunAt(entity *schedule.Schedule, previous *time.Time) bool {
	advanced, err := u.repo.UpdateScheduleNextRunAtCAS(entity, previous)
	if err != nil {
		u.logger.Error("schedule driver: advance next_run_at failed", "namespace", entity.Namespace, "schedule_id", entity.ID, "err", err)
		return false
	}
	return advanced
}
