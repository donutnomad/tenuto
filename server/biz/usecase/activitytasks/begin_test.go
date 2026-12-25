package activitytasks_test

import (
	"context"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/usecase/activitytasks"
)

// racedStartBackend 在 Begin 读到「未开始」之后，由 RequestID 为 winner 的 Begin 先记录 started。
type racedStartBackend struct {
	closedRunBackend
	winner    string
	startedAt time.Time
	started   bool
}

func (b *racedStartBackend) GetActivityState(string, int64) (*execution.ActivityState, bool, error) {
	task := runtimeTask()
	state := &execution.ActivityState{Attempt: task.Attempt, Stamp: task.Stamp, Status: execution.ActivityStatusEnums.Scheduled}
	if b.started {
		state.Status, state.StartedEventID = execution.ActivityStatusEnums.Started, execution.TransientEventID
		state.StartedTime, state.StartRequestID = &b.startedAt, b.winner
	}
	return state, true, nil
}

func (b *racedStartBackend) StartActivityAttempt(protocol.Task, *execution.Run, time.Duration, time.Duration) (time.Time, bool, error) {
	b.started = true
	return time.Time{}, false, nil
}

// 同一次 Begin 的两份请求并发到达时都得到开始结果：Worker 收到哪一份应答都执行。另一份投递不执行。
func TestConcurrentBeginsOfOneRequestBothExecute(t *testing.T) {
	startedAt := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	for winner, want := range map[string]protocol.ActivityTaskBeginResult{
		"same request":  {Execute: true, StartedTime: startedAt},
		"other request": {Reason: "attempt_already_started"},
	} {
		t.Run(winner, func(t *testing.T) {
			backend := &racedStartBackend{closedRunBackend: closedRunBackend{status: history.StatusRunning}, winner: winner, startedAt: startedAt}
			task := runtimeTask()
			task.RequestID = "same request"
			got, err := activitytasks.NewUseCase(backend).BeginActivityTask(context.Background(), task)
			if err != nil {
				t.Fatal(err)
			}
			got.PayloadSizeLimit = 0
			if got != want {
				t.Fatalf("begin = %+v, want %+v", got, want)
			}
		})
	}
}
