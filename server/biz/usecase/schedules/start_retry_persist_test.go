package schedules_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/server/biz/usecase/schedules"
)

// 启动重试状态随 Schedule 落库（T8）：leader 切换后新 leader 接着原来的失败次数与退避计时，不从第一次尝试重新计时；
// 到期点启动之后重试状态清空。
func TestStartRetryStateSurvivesLeaderSwitch(t *testing.T) {
	f := newCatchupFixture(t, "0 * * * *", "ALLOW_ALL", 0)
	f.setStartErr(errors.New("store temporarily unavailable"))
	f.advanceTo(at(9, 0, 0))
	f.uc.FireDue(context.Background()) // 09:00:00 第一次失败，退避 1s
	f.clk.Advance(time.Second)
	f.uc.FireDue(context.Background()) // 09:00:01 第二次失败，退避 2s
	if got := f.get(t); got.StartRetryAttempts != 2 || got.StartRetryFireTime == nil || !got.StartRetryFireTime.Equal(at(9, 0, 0)) ||
		got.StartRetryAt == nil || !got.StartRetryAt.Equal(at(9, 0, 3)) {
		t.Fatalf("persisted retry state = %v/%d/%v, want 09:00/2/09:00:03", got.StartRetryFireTime, got.StartRetryAttempts, got.StartRetryAt)
	}

	// 新 leader：新的 UseCase，同一个存储。
	leader := schedules.NewUseCase(f.store, f.firer, f.clk, slog.New(slog.DiscardHandler))
	f.clk.Advance(time.Second) // 09:00:02，仍在 2s 退避之内
	leader.FireDue(context.Background())
	if n := f.startAttempts(); n != 2 {
		t.Fatalf("the new leader attempted inside the persisted backoff: attempts = %d, want 2", n)
	}
	f.clk.Advance(time.Second) // 09:00:03，第三次失败，退避 4s（接着原来的次数）
	leader.FireDue(context.Background())
	if got := f.get(t); f.startAttempts() != 3 || got.StartRetryAttempts != 3 || got.StartRetryAt == nil || !got.StartRetryAt.Equal(at(9, 0, 7)) {
		t.Fatalf("attempts = %d, persisted %d next %v; want 3, 3, 09:00:07", f.startAttempts(), got.StartRetryAttempts, got.StartRetryAt)
	}

	f.setStartErr(nil)
	f.clk.Advance(4 * time.Second)
	leader.FireDue(context.Background())
	if got := f.get(t); len(f.startedWorkflowIDs()) != 1 || got.StartRetryFireTime != nil || got.StartRetryAttempts != 0 || got.StartRetryAt != nil {
		t.Fatalf("after the start: started %v, retry state %v/%d/%v; want one start and a cleared state",
			f.startedWorkflowIDs(), got.StartRetryFireTime, got.StartRetryAttempts, got.StartRetryAt)
	}
}
