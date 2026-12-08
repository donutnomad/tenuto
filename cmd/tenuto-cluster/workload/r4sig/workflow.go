// Package r4sig 是第四轮端到端审查（D2）的负载：逐个接收 Signal 并累加，收满后执行一个 Activity。
package r4sig

import (
	"context"
	"time"

	"github.com/donutnomad/tenuto/cmd/tenuto-cluster/workload"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type SigInput struct {
	Key    string `json:"key"`
	Expect int    `json:"expect"`
}

type SigPayload struct {
	Seq int64 `json:"seq"`
}

type SigOutput struct {
	Count int   `json:"count"`
	Sum   int64 `json:"sum"`
	Value int64 `json:"value"`
}

type DoneInput struct {
	Key string `json:"key"`
}

type DoneOutput struct {
	Value int64 `json:"value"`
}

// @Workflow(type="r4-sig",name="R4 Signals",version=v1)
func Signals(ctx workflow.Context, in SigInput) (SigOutput, error) {
	count := 0
	sum := int64(0)
	for i := 0; i < in.Expect; i++ {
		var p SigPayload
		if err := workflow.WaitSignal(ctx, "add").Get(ctx, &p); err != nil {
			return SigOutput{}, err
		}
		count++
		sum += p.Seq
	}
	out, err := CallSigdone(ctx, DoneInput{Key: in.Key}, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy:         workflow.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaxInterval: 5 * time.Second},
	})
	if err != nil {
		return SigOutput{}, err
	}
	return SigOutput{Count: count, Sum: sum, Value: out.Value}, nil
}

// @Activity(type="r4.sigdone",queue="cluster")
func Done(ctx context.Context, in DoneInput) (DoneOutput, error) {
	value, err := workload.RunStep(ctx, in.Key, "done", 0)
	if err != nil {
		return DoneOutput{}, err
	}
	return DoneOutput{Value: value}, nil
}
