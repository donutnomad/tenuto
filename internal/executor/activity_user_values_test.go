package executor

import (
	"context"
	"encoding/json"
	"math/big"
	"reflect"
	"testing"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/sdk/activity"
)

// 上一次心跳的详情里，用户代码读到的超长数字是 float64；本次上报的按值存放的 big.Int 是数字。
func TestHeartbeatDetailsNumbers(t *testing.T) {
	t.Parallel()
	const wide = "123456789012345678901234567890"
	runtime := &heartbeatRecordingRuntime{}
	task := protocol.Task{LastHeartbeatDetails: map[string]any{"wide": json.Number(wide)}}
	outcome, _ := runHeartbeatActivity(t, runtime, task, func(ctx context.Context) (map[string]any, error) {
		if got := activity.GetLastHeartbeatDetails(ctx); !reflect.DeepEqual(got, map[string]any{"wide": 1.2345678901234568e29}) {
			t.Errorf("last details = %#v", got)
		}
		value, _ := new(big.Int).SetString(wide, 10)
		activity.RecordHeartbeat(ctx, map[string]any{"wide": *value})
		return map[string]any{}, nil
	})
	heartbeats, _ := runtime.snapshot()
	if outcome != "success" || len(heartbeats) != 1 || heartbeats[0]["wide"] != json.Number(wide) {
		t.Fatalf("outcome = %s, heartbeats = %#v", outcome, heartbeats)
	}
}
