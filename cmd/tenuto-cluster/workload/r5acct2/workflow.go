// Package r5acct2 是 r5acct 的 v2（升级演练）：Update 记账之后经 GetVersion 多执行一个审计 Activity。原注释：第五轮端到端审查（E2）的负载：一个账户 Workflow，余额由 Update（经 Activity 记账）与
// Signal 共同累加，每收满 PerGen 个操作执行一个子 Workflow 和一个 Timer 后 ContinueAsNew，
// 操作总数达到 Total 时结束。取消时用 disconnected context 执行一次清理 Activity 后以取消结束。
package r5acct2

import (
	"context"
	"fmt"
	"time"

	"github.com/donutnomad/tenuto/cmd/tenuto-cluster/workload"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type Input struct {
	Key        string `json:"key"`
	Gen        int    `json:"gen"`
	PerGen     int    `json:"per_gen"`
	Total      int    `json:"total"`
	Balance    int64  `json:"balance"`
	Updates    int    `json:"updates"`
	Signals    int    `json:"signals"`
	TimerMs    int64  `json:"timer_ms"`
	ChildSteps int    `json:"child_steps"`
	BookMs     int64  `json:"book_ms"`
	// Applied 是本链已处理的 Update ID 及其结果。
	Applied map[string]DepositResult `json:"applied"`
}

type Output struct {
	Balance int64 `json:"balance"`
	Gen     int   `json:"gen"`
	Updates int   `json:"updates"`
	Signals int   `json:"signals"`
}

type AddPayload struct {
	Amount int64 `json:"amount"`
}

type DepositResult struct {
	Balance int64 `json:"balance"`
	Gen     int   `json:"gen"`
}

type ChildInput struct {
	Key        string `json:"key"`
	Steps      int    `json:"steps"`
	TimerMs    int64  `json:"timer_ms"`
	ActivityMs int64  `json:"activity_ms"`
}

type ChildOutput struct {
	Total int64 `json:"total"`
	Steps int   `json:"steps"`
}

type BookInput struct {
	Key     string `json:"key"`
	Step    string `json:"step"`
	Amount  int64  `json:"amount"`
	SleepMs int64  `json:"sleep_ms"`
}

type BookOutput struct {
	Value int64 `json:"value"`
}

// @Workflow(type="r5-acct",name="R5 Account",version=v2)
func Account(ctx workflow.Context, in Input) (Output, error) {
	balance := in.Balance
	updates := in.Updates
	signals := in.Signals
	inGen := 0
	pending := 0
	applied := in.Applied
	if applied == nil {
		applied = map[string]DepositResult{}
	}
	setErr := workflow.SetUpdateHandler(ctx, "deposit", func(ctx workflow.Context, amount int64, id string) (DepositResult, error) {
		if prev, ok := applied[id]; ok {
			return prev, nil
		}
		pending++
		booked, err := CallBook(ctx, BookInput{Key: in.Key, Step: "dep-" + id, Amount: amount, SleepMs: in.BookMs}, workflow.ActivityOptions{
			StartToCloseTimeout: 10 * time.Second,
			RetryPolicy:         workflow.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaxInterval: 5 * time.Second},
		})
		if err == nil && workflow.GetVersion(ctx, "audit-"+id, workflow.DefaultVersion, 1) == 1 {
			audited, auditErr := CallAudit(ctx, BookInput{Key: in.Key, Step: "audit-" + id, Amount: amount, SleepMs: in.BookMs}, workflow.ActivityOptions{
				StartToCloseTimeout: 10 * time.Second,
				RetryPolicy:         workflow.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaxInterval: 5 * time.Second},
			})
			err = auditErr
			amount += 0 * audited.Value
		}
		pending--
		if err != nil {
			return DepositResult{}, err
		}
		balance += amount + 0*booked.Value
		updates++
		inGen++
		result := DepositResult{Balance: balance, Gen: in.Gen}
		applied[id] = result
		return result, nil
	})
	if setErr != nil {
		return Output{}, setErr
	}
	workflow.Go(ctx, func(ctx workflow.Context) {
		for i := 0; i < in.Total; i++ {
			var p AddPayload
			if err := workflow.WaitSignal(ctx, "add").Get(ctx, &p); err != nil {
				return
			}
			balance += p.Amount
			signals++
			inGen++
		}
	})
	err := workflow.Await(ctx, func() bool { return pending == 0 && (updates+signals >= in.Total || inGen >= in.PerGen) })
	if err == nil && updates+signals < in.Total {
		var child ChildOutput
		err = workflow.ExecuteChildWorkflow(ctx, "cluster-steps", ChildInput{Key: fmt.Sprintf("%s/g%d", in.Key, in.Gen), Steps: in.ChildSteps, TimerMs: 0, ActivityMs: in.BookMs}).Get(ctx, &child)
		if err == nil {
			err = workflow.Sleep(ctx, time.Duration(in.TimerMs)*time.Millisecond)
		}
		if err == nil {
			err = workflow.Await(ctx, func() bool { return pending == 0 })
		}
		if err == nil {
			// 切换前排空已到达、协程还没消费的 Signal。
			drained := false
			for i := 0; i < in.Total && !drained; i++ {
				sel := workflow.NewSelector(ctx)
				sel.AddSignalFuture(ctx, workflow.WaitSignal(ctx, "add"), func(f workflow.SignalFuture) {
					var p AddPayload
					if getErr := f.Get(ctx, &p); getErr == nil {
						balance += p.Amount
						signals++
						inGen++
					}
				})
				sel.AddDefault(ctx, func() { drained = true })
				sel.Select(ctx)
			}
			// 取消请求与 Timer 触发落在同一个 Workflow Task 时，上面的 Sleep 与 Await 都返回 nil。此时切换会丢掉取消
			// 请求（与 Temporal 相同，取消请求不带进接续 Run），接续 Run 不再收到任何操作，一直 running。
			err = ctx.Err()
			if err == nil {
				return Output{}, workflow.ContinueAsNew(ctx, "r5-acct", Input{
					Key: in.Key, Gen: in.Gen + 1, PerGen: in.PerGen, Total: in.Total, Balance: balance, Updates: updates, Signals: signals,
					TimerMs: in.TimerMs, ChildSteps: in.ChildSteps, BookMs: in.BookMs, Applied: applied,
				})
			}
		}
	}
	if err != nil {
		if workflow.IsCanceledError(err) {
			cleanupCtx, _ := workflow.NewDisconnectedContext(ctx)
			if cleaned, cleanupErr := CallBook(cleanupCtx, BookInput{Key: in.Key, Step: fmt.Sprintf("cleanup-g%d", in.Gen), Amount: balance, SleepMs: in.BookMs}, workflow.ActivityOptions{
				StartToCloseTimeout: 10 * time.Second,
				RetryPolicy:         workflow.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaxInterval: 5 * time.Second},
			}); cleanupErr != nil || cleaned.Value < 0 {
				return Output{}, cleanupErr
			}
		}
		return Output{}, err
	}
	return Output{Balance: balance, Gen: in.Gen, Updates: updates, Signals: signals}, nil
}

// @Activity(type="r5.book",queue="cluster")
func Book(ctx context.Context, in BookInput) (BookOutput, error) {
	value, err := workload.RunStep(ctx, in.Key, in.Step, in.SleepMs)
	if err != nil {
		return BookOutput{}, err
	}
	return BookOutput{Value: value}, nil
}

// @Activity(type="r5.audit",queue="cluster")
func Audit(ctx context.Context, in BookInput) (BookOutput, error) {
	value, err := workload.RunStep(ctx, in.Key, in.Step, in.SleepMs)
	if err != nil {
		return BookOutput{}, err
	}
	return BookOutput{Value: value}, nil
}
