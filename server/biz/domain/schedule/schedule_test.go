package schedule_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/definition"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/domain/schedule"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var testNow = time.Date(2026, 3, 10, 10, 7, 30, 0, time.UTC)

func newSchedule(t *testing.T, params schedule.NewParams) *schedule.Schedule {
	t.Helper()
	if params.WorkflowType == "" {
		params.WorkflowType = "wf-1"
	}
	if params.CronExpression == "" {
		params.CronExpression = "*/5 * * * *"
	}
	entity, err := schedule.New("sch-1", params, testNow)
	require.NoError(t, err)
	return entity
}

func TestNew(t *testing.T) {
	t.Parallel()
	// Happy Path: 未暂停的 Schedule 创建时按 cron 算出首个 NextRunAt，且没有待保存的 patch。
	entity, err := schedule.New("sch-1", schedule.NewParams{
		Namespace: "default", WorkflowType: "wf-1", Description: "every 5 minutes",
		CronExpression: "*/5 * * * *", Timezone: "UTC", Input: map[string]any{"k": "v"}, OverlapPolicy: "SKIP",
	}, testNow)

	require.NoError(t, err)
	assert.Equal(t, "sch-1", entity.ID)
	assert.Equal(t, "default", entity.Namespace)
	assert.Equal(t, "wf-1", entity.WorkflowType)
	assert.Equal(t, "every 5 minutes", entity.Description)
	assert.Equal(t, map[string]any{"k": "v"}, entity.Input)
	assert.Equal(t, "SKIP", entity.OverlapPolicy)
	assert.Equal(t, testNow, entity.CreatedAt)
	assert.Equal(t, testNow, entity.UpdatedAt)
	require.NotNil(t, entity.NextRunAt)
	assert.True(t, entity.NextRunAt.Equal(time.Date(2026, 3, 10, 10, 10, 0, 0, time.UTC)))
	assert.Equal(t, schedule.SchedulePatch{}, *entity.ExportPatch())
}

func TestNew_Paused(t *testing.T) {
	t.Parallel()
	// Edge Case: 暂停状态创建的 Schedule 没有 NextRunAt。
	entity := newSchedule(t, schedule.NewParams{Paused: true})

	assert.True(t, entity.Paused)
	assert.Nil(t, entity.NextRunAt)
}

func TestNew_Invalid(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		params  schedule.NewParams
		wantErr string
	}{
		{name: "Error Case: missing workflow id", params: schedule.NewParams{CronExpression: "* * * * *"}, wantErr: "workflow_type is required"},
		{name: "Error Case: missing cron", params: schedule.NewParams{WorkflowType: "wf"}, wantErr: "cron_expression is required"},
		{name: "Error Case: invalid timezone", params: schedule.NewParams{WorkflowType: "wf", CronExpression: "* * * * *", Timezone: "Invalid/Zone"}, wantErr: `invalid timezone "Invalid/Zone"`},
		{name: "Error Case: invalid cron", params: schedule.NewParams{WorkflowType: "wf", CronExpression: "99 * * * *"}, wantErr: "invalid cron_expression"},
		{name: "Error Case: cron never matches", params: schedule.NewParams{WorkflowType: "wf", CronExpression: "0 0 31 2 *"}, wantErr: "never matches"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			entity, err := schedule.New("sch-1", tt.params, testNow)

			assert.Nil(t, entity)
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestSchedule_Update(t *testing.T) {
	t.Parallel()
	later := testNow.Add(time.Hour)

	t.Run("Happy Path: description only keeps NextRunAt", func(t *testing.T) {
		entity := newSchedule(t, schedule.NewParams{})
		before := *entity.NextRunAt
		description := "new"

		require.NoError(t, entity.Update(schedule.Changes{Description: &description}, later))

		assert.Equal(t, "new", entity.Description)
		assert.True(t, entity.NextRunAt.Equal(before))
		assert.Equal(t, later, entity.UpdatedAt)
		patch := entity.ExportPatch()
		assert.True(t, patch.Description.IsPresent())
		assert.True(t, patch.UpdatedAt.IsPresent())
		assert.False(t, patch.NextRunAt.IsPresent())
	})

	t.Run("Happy Path: cron change recomputes NextRunAt from now", func(t *testing.T) {
		entity := newSchedule(t, schedule.NewParams{})
		cron := "30 2 * * *"

		require.NoError(t, entity.Update(schedule.Changes{CronExpression: &cron}, later))

		assert.Equal(t, cron, entity.CronExpression)
		assert.True(t, entity.NextRunAt.Equal(time.Date(2026, 3, 11, 2, 30, 0, 0, time.UTC)))
	})

	t.Run("Happy Path: timezone change recomputes NextRunAt in the new zone", func(t *testing.T) {
		entity := newSchedule(t, schedule.NewParams{CronExpression: "0 0 * * *"})
		timezone := "Asia/Shanghai"

		require.NoError(t, entity.Update(schedule.Changes{Timezone: &timezone}, later))

		assert.Equal(t, timezone, entity.Timezone)
		assert.True(t, entity.NextRunAt.Equal(time.Date(2026, 3, 10, 16, 0, 0, 0, time.UTC)))
	})

	t.Run("Edge Case: paused schedule keeps nil NextRunAt on cron change", func(t *testing.T) {
		entity := newSchedule(t, schedule.NewParams{Paused: true})
		cron := "30 2 * * *"

		require.NoError(t, entity.Update(schedule.Changes{CronExpression: &cron}, later))

		assert.Nil(t, entity.NextRunAt)
	})

	t.Run("Happy Path: input and overlap policy", func(t *testing.T) {
		entity := newSchedule(t, schedule.NewParams{})
		input := map[string]any{"env": "prod"}
		policy := "ALLOW_ALL"

		require.NoError(t, entity.Update(schedule.Changes{Input: &input, OverlapPolicy: &policy}, later))

		assert.Equal(t, input, entity.Input)
		assert.Equal(t, policy, entity.OverlapPolicy)
		assert.True(t, entity.ExportPatch().Input.IsPresent())
	})

	t.Run("Error Case: invalid cron", func(t *testing.T) {
		entity := newSchedule(t, schedule.NewParams{})
		cron := "bad"

		assert.ErrorContains(t, entity.Update(schedule.Changes{CronExpression: &cron}, later), "invalid cron_expression")
	})

	t.Run("Error Case: cron never matches", func(t *testing.T) {
		entity := newSchedule(t, schedule.NewParams{})
		cron := "0 0 31 4,6,9,11 *"

		err := entity.Update(schedule.Changes{CronExpression: &cron}, later)
		assert.ErrorContains(t, err, "never matches")
		assert.ErrorIs(t, err, protocol.ErrInvalidRequest)
	})

	t.Run("Error Case: invalid timezone", func(t *testing.T) {
		entity := newSchedule(t, schedule.NewParams{})
		timezone := "Invalid/Zone"

		assert.ErrorContains(t, entity.Update(schedule.Changes{Timezone: &timezone}, later), "invalid timezone")
	})
}

func TestSchedule_PauseResume(t *testing.T) {
	t.Parallel()
	// Happy Path: 暂停清空 NextRunAt，恢复后从恢复时刻重算。
	entity := newSchedule(t, schedule.NewParams{})
	pausedAt := testNow.Add(time.Minute)
	resumedAt := testNow.Add(time.Hour)

	entity.Pause(pausedAt)

	assert.True(t, entity.Paused)
	assert.Nil(t, entity.NextRunAt)
	assert.Equal(t, pausedAt, entity.UpdatedAt)

	entity.Resume(resumedAt)

	assert.False(t, entity.Paused)
	require.NotNil(t, entity.NextRunAt)
	assert.True(t, entity.NextRunAt.Equal(time.Date(2026, 3, 10, 11, 10, 0, 0, time.UTC)))
	assert.Equal(t, resumedAt, entity.UpdatedAt)
}

func TestSchedule_AdvanceNextRunAt(t *testing.T) {
	t.Parallel()
	t.Run("Happy Path: advances from now and returns the previous value", func(t *testing.T) {
		entity := newSchedule(t, schedule.NewParams{})
		before := *entity.NextRunAt
		now := testNow.Add(2 * time.Hour)

		previous := entity.AdvanceNextRunAt(now, now)

		require.NotNil(t, previous)
		assert.True(t, previous.Equal(before))
		assert.True(t, entity.NextRunAt.Equal(time.Date(2026, 3, 10, 12, 10, 0, 0, time.UTC)))
		assert.Equal(t, now, entity.UpdatedAt)
	})

	t.Run("Edge Case: paused schedule keeps nil NextRunAt and still refreshes UpdatedAt", func(t *testing.T) {
		entity := newSchedule(t, schedule.NewParams{Paused: true})
		now := testNow.Add(2 * time.Hour)

		previous := entity.AdvanceNextRunAt(now, now)

		assert.Nil(t, previous)
		assert.Nil(t, entity.NextRunAt)
		assert.Equal(t, now, entity.UpdatedAt)
		assert.False(t, entity.ExportPatch().NextRunAt.IsPresent())
	})
}

func TestParseCatchupWindow(t *testing.T) {
	t.Parallel()
	got, err := schedule.ParseCatchupWindow(0)
	require.NoError(t, err)
	assert.Equal(t, schedule.DefaultCatchupWindow, got)
	got, err = schedule.ParseCatchupWindow(schedule.MinCatchupWindow)
	require.NoError(t, err)
	assert.Equal(t, schedule.MinCatchupWindow, got)
	for _, window := range []time.Duration{-time.Hour, time.Second, schedule.MinCatchupWindow - time.Nanosecond} {
		_, err := schedule.ParseCatchupWindow(window)
		assert.ErrorIs(t, err, protocol.ErrInvalidRequest, "window %s", window)
	}
	_, err = schedule.New("sch-1", schedule.NewParams{WorkflowType: "wf", CronExpression: "* * * * *", CatchupWindow: time.Second}, testNow)
	assert.ErrorIs(t, err, protocol.ErrInvalidRequest)
	entity := newSchedule(t, schedule.NewParams{})
	assert.Equal(t, schedule.DefaultCatchupWindow, entity.CatchupWindow)
	tooSmall := 5 * time.Second
	assert.ErrorIs(t, entity.Update(schedule.Changes{CatchupWindow: &tooSmall}, testNow), protocol.ErrInvalidRequest)
}

// SkipUnstartable 逐个到期点判定：超出窗口的计入 MissedCatchupWindow，窗口内超过 MaxBufferSize 的较早到期点计入 BufferDropped。
func TestSchedule_SkipUnstartable(t *testing.T) {
	t.Parallel()
	t.Run("missed fire times outside the window are counted one by one", func(t *testing.T) {
		entity := newSchedule(t, schedule.NewParams{CronExpression: "0 * * * *", CatchupWindow: time.Hour})
		first := *entity.NextRunAt // 11:00
		// 13:30：11:00、12:00 超出 1h 窗口，13:00 在窗口内。
		previous, skipped := entity.SkipUnstartable(first.Add(150 * time.Minute))
		require.True(t, skipped)
		assert.True(t, previous.Equal(first))
		assert.True(t, entity.NextRunAt.Equal(first.Add(2*time.Hour)))
		assert.Equal(t, int64(2), entity.MissedCatchupWindow)
		assert.Zero(t, entity.BufferDropped)
	})
	t.Run("a fire time exactly at the window edge is still fired", func(t *testing.T) {
		entity := newSchedule(t, schedule.NewParams{CronExpression: "0 * * * *", CatchupWindow: time.Hour})
		first := *entity.NextRunAt
		_, skipped := entity.SkipUnstartable(first.Add(time.Hour))
		assert.False(t, skipped)
		assert.True(t, entity.NextRunAt.Equal(first))
	})
	t.Run("a full buffer keeps the oldest fire times and drops the newer ones", func(t *testing.T) {
		entity := newSchedule(t, schedule.NewParams{CronExpression: "* * * * *"})
		first := *entity.NextRunAt
		// first 起 1500 个到期点都已到期且在 365 天窗口内：保留最早的 1000 个，丢弃之后到 now 的 500 个。
		now := first.Add(1499 * time.Minute)
		_, skipped := entity.SkipUnstartable(now)
		require.True(t, skipped)
		assert.Zero(t, entity.MissedCatchupWindow)
		assert.Equal(t, int64(500), entity.BufferDropped)
		assert.True(t, entity.NextRunAt.Equal(first))
		assert.True(t, entity.BufferDropFrom.Equal(first.Add(1000*time.Minute)))
		assert.True(t, entity.DueForFire(now))
		// 保留的到期点处理完，NextRunAt 走到丢弃区间：不再处理，下一次 SkipUnstartable 跳到 now 之后，不重复计数。
		entity.AdvanceNextRunAt(first.Add(999*time.Minute), now)
		assert.False(t, entity.DueForFire(now))
		later := now.Add(30 * time.Second)
		_, skipped = entity.SkipUnstartable(later)
		require.True(t, skipped)
		assert.True(t, entity.NextRunAt.Equal(now.Add(time.Minute)))
		assert.Nil(t, entity.BufferDropFrom)
		assert.Equal(t, int64(500), entity.BufferDropped)
		_, skipped = entity.SkipUnstartable(later)
		assert.False(t, skipped)
	})
	t.Run("a buffer that never fills drops nothing", func(t *testing.T) {
		entity := newSchedule(t, schedule.NewParams{CronExpression: "* * * * *"})
		first := *entity.NextRunAt
		_, skipped := entity.SkipUnstartable(first.Add(999 * time.Minute))
		assert.False(t, skipped)
		assert.Zero(t, entity.BufferDropped)
	})
	t.Run("a year-long outage of a per-minute schedule is skipped in one pass", func(t *testing.T) {
		entity := newSchedule(t, schedule.NewParams{CronExpression: "* * * * *", CatchupWindow: time.Hour})
		first := *entity.NextRunAt
		started := time.Now()
		_, skipped := entity.SkipUnstartable(first.Add(366 * 24 * time.Hour))
		require.True(t, skipped)
		assert.Less(t, time.Since(started), time.Second)
		// first 到窗口起点（不含）之间每分钟一个：366 天减去 1 小时窗口。
		assert.Equal(t, int64(366*24*60-60), entity.MissedCatchupWindow)
		assert.True(t, entity.NextRunAt.Equal(first.Add(366*24*time.Hour-time.Hour)))
	})
	t.Run("paused schedule is untouched", func(t *testing.T) {
		entity := newSchedule(t, schedule.NewParams{Paused: true})
		_, skipped := entity.SkipUnstartable(testNow.Add(48 * time.Hour))
		assert.False(t, skipped)
	})
}

func TestParseOverlapPolicy(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		value   string
		want    schedule.OverlapPolicy
		wantErr bool
	}{
		{name: "Happy Path: SKIP", value: "SKIP", want: schedule.OverlapPolicyEnums.Skip},
		{name: "Happy Path: ALLOW_ALL", value: "ALLOW_ALL", want: schedule.OverlapPolicyEnums.AllowAll},
		{name: "Edge Case: empty defaults to SKIP", value: "", want: schedule.OverlapPolicyEnums.Skip},
		{name: "Error Case: values are case-sensitive", value: "skip", wantErr: true},
		{name: "Error Case: unsupported Temporal policy", value: "TERMINATE_OTHER", wantErr: true},
		{name: "Error Case: unknown value", value: "cancel_other", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := schedule.ParseOverlapPolicy(tt.value)
			if tt.wantErr {
				assert.ErrorIs(t, err, protocol.ErrInvalidRequest)
				assert.ErrorContains(t, err, "invalid overlap_policy")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestNewAndUpdate_ValidateOverlapPolicy(t *testing.T) {
	t.Parallel()
	// Happy Path: 未给出 Overlap Policy 时保存 SKIP。
	assert.Equal(t, "SKIP", newSchedule(t, schedule.NewParams{}).OverlapPolicy)

	// Error Case: 未知值在创建时被拒绝。
	_, err := schedule.New("sch-1", schedule.NewParams{WorkflowType: "wf", CronExpression: "* * * * *", OverlapPolicy: "BUFFER_ONE"}, testNow)
	assert.ErrorIs(t, err, protocol.ErrInvalidRequest)

	// Error Case: 未知值在更新时被拒绝，原值不变。
	entity := newSchedule(t, schedule.NewParams{OverlapPolicy: "ALLOW_ALL"})
	unknown := "allow"
	assert.ErrorIs(t, entity.Update(schedule.Changes{OverlapPolicy: &unknown}, testNow), protocol.ErrInvalidRequest)
	assert.Equal(t, "ALLOW_ALL", entity.OverlapPolicy)

	// Happy Path: 更新为空值等于 SKIP。
	empty := ""
	require.NoError(t, entity.Update(schedule.Changes{OverlapPolicy: &empty}, testNow))
	assert.Equal(t, "SKIP", entity.OverlapPolicy)
}

func TestSchedule_AllowsStart(t *testing.T) {
	t.Parallel()
	storageErr := errors.New("connection refused")
	tests := []struct {
		name        string
		policy      string
		lastRunID   string
		previous    history.Status
		previousErr error
		want        bool
		wantErr     error
	}{
		{name: "Happy Path: SKIP starts after the chain finished", policy: "SKIP", lastRunID: "run-1", previous: history.StatusCompleted, want: true},
		{name: "Happy Path: SKIP skips while the chain is running", policy: "SKIP", lastRunID: "run-1", previous: history.StatusRunning},
		{name: "Edge Case: SKIP starts when the chain ended by continue-as-new into a failed run", policy: "SKIP", lastRunID: "run-1", previous: history.StatusFailed, want: true},
		{name: "Edge Case: SKIP starts when the last run no longer exists", policy: "SKIP", lastRunID: "run-1", previousErr: execution.ErrRunNotFound, want: true},
		{name: "Error Case: SKIP reports that the chain cannot be read", policy: "SKIP", lastRunID: "run-1", previousErr: storageErr, wantErr: storageErr},
		{name: "Edge Case: SKIP starts the first fire", policy: "SKIP", want: true},
		{name: "Happy Path: ALLOW_ALL starts while the chain is running", policy: "ALLOW_ALL", lastRunID: "run-1", previous: history.StatusRunning, want: true},
		{name: "Edge Case: ALLOW_ALL ignores read errors", policy: "ALLOW_ALL", lastRunID: "run-1", previousErr: storageErr, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			entity := newSchedule(t, schedule.NewParams{OverlapPolicy: tt.policy})
			entity.LastRunID = tt.lastRunID

			assert.Equal(t, tt.lastRunID != "" && tt.policy == "SKIP", entity.ChecksPreviousRun())
			got, err := entity.AllowsStart(tt.previous, tt.previousErr)
			assert.Equal(t, tt.want, got)
			assert.ErrorIs(t, err, tt.wantErr)
		})
	}
}

func TestSchedule_RunWorkflowID(t *testing.T) {
	t.Parallel()
	entity := newSchedule(t, schedule.NewParams{})
	shanghai := time.FixedZone("CST", 8*3600)

	// Happy Path: Workflow ID 带上 UTC、秒级的触发时间。
	assert.Equal(t, "schedule-sch-1-2026-03-10T10:10:00Z", entity.RunWorkflowID(time.Date(2026, 3, 10, 10, 10, 0, 0, time.UTC)))
	// Edge Case: 同一时刻的不同时区与亚秒部分得到同一个 Workflow ID。
	assert.Equal(t, entity.RunWorkflowID(time.Date(2026, 3, 10, 10, 10, 0, 0, time.UTC)),
		entity.RunWorkflowID(time.Date(2026, 3, 10, 18, 10, 0, 999, shanghai)))
	// Edge Case: 不同的触发时间各有自己的 Workflow ID。
	assert.NotEqual(t, entity.RunWorkflowID(testNow), entity.RunWorkflowID(testNow.Add(time.Minute)))
}

// NoteStart 让实体跟上已写入存储的启动记录，不产生待保存变更：之后的 UpdateSchedule 不会用实体里的值覆盖存储。
func TestSchedule_NoteStart(t *testing.T) {
	t.Parallel()
	entity := &schedule.Schedule{ID: "sch-1", Namespace: "ns", OverlapPolicy: "SKIP", RunCount: 2, LastWorkflowID: "wf-0", LastRunID: "run-0"}
	at := time.Date(2026, 11, 10, 9, 0, 0, 0, time.UTC)

	start := entity.NewStart("wf-1", at)
	assert.Equal(t, execution.ScheduleStart{
		Namespace: "ns", ScheduleID: "sch-1", WorkflowID: "wf-1", At: at,
		Exclusive: true, PreviousWorkflowID: "wf-0", PreviousRunID: "run-0",
	}, start)
	start.RunID = "run-1"
	entity.NoteStart(start)

	assert.Equal(t, "wf-1", entity.LastWorkflowID)
	assert.Equal(t, "run-1", entity.LastRunID)
	assert.Equal(t, 3, entity.RunCount)
	assert.Equal(t, at, *entity.LastRunAt)
	patch := entity.ExportPatch()
	assert.False(t, patch.LastRunID.IsPresent() || patch.RunCount.IsPresent() || patch.LastRunAt.IsPresent())
}

// 启动重试的退避从 1s 起翻倍，最长 60s（Temporal scheduler 本地 Activity 的 RetryPolicy）。
func TestStartRetryBackoff(t *testing.T) {
	t.Parallel()
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 32 * time.Second, time.Minute, time.Minute}
	for i, backoff := range want {
		assert.Equal(t, backoff, schedule.StartRetryBackoff(i+1), "attempt %d", i+1)
	}
	assert.Equal(t, time.Minute, schedule.StartRetryBackoff(1000))
}

// 配置错误不重试；存储、网络与 ResourceExhausted 等其他错误按退避重试。
func TestIsConfigStartError(t *testing.T) {
	t.Parallel()
	assert.True(t, schedule.IsConfigStartError(protocol.InvalidRequestf("bad input")))
	assert.True(t, schedule.IsConfigStartError(fmt.Errorf("workflow wf: %w", definition.ErrWorkflowConfigNotFound)))
	assert.False(t, schedule.IsConfigStartError(errors.New("connection refused")))
	assert.False(t, schedule.IsConfigStartError(fmt.Errorf("start: %w", protocol.ErrResourceExhausted)))
}
