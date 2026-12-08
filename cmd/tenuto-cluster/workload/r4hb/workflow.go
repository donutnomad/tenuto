// Package r4hb 是第四轮端到端审查（D2）的负载：带心跳的长 Activity。
package r4hb

import (
	"context"
	"time"

	"github.com/donutnomad/tenuto/cmd/tenuto-cluster/workload"
	"github.com/donutnomad/tenuto/sdk/activity"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type BeatInput struct {
	Key    string `json:"key"`
	WorkMs int64  `json:"work_ms"`
}

type BeatOutput struct {
	Value int64 `json:"value"`
}

// @Workflow(type="r4-hb",name="R4 Heartbeat",version=v1)
func Heartbeat(ctx workflow.Context, in BeatInput) (BeatOutput, error) {
	out, err := CallBeat(ctx, in, workflow.ActivityOptions{
		StartToCloseTimeout: 120 * time.Second,
		HeartbeatTimeout:    3 * time.Second,
		RetryPolicy:         workflow.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaxInterval: 5 * time.Second},
	})
	if err != nil {
		return BeatOutput{}, err
	}
	return out, nil
}

// @Activity(type="r4.beat",queue="cluster")
func Beat(ctx context.Context, in BeatInput) (BeatOutput, error) {
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				activity.RecordHeartbeat(ctx, map[string]any{"at": time.Now().UnixMilli()})
			}
		}
	}()
	value, err := workload.RunStep(ctx, in.Key, "beat", in.WorkMs)
	close(done)
	if err != nil {
		return BeatOutput{}, err
	}
	return BeatOutput{Value: value}, nil
}
