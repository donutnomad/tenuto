# Workflow 测试（sdk/tenutotest）

真实的内存 Server、Client、Worker 跑在 `testing/synctest` 气泡里，等待立即跳过。完整说明见 `docs/develop/test-kit.md`，可运行样板见 `docs/examples/saga-workflow/sagaflow_test.go`。

```go
registry := activity.NewRegistry()
if err := orders.RegisterActivities(registry); err != nil {
    t.Fatal(err)
}
tenutotest.Run(t, tenutotest.Options{
    Workflows:  []registration.Definition{orders.WorkflowDefinition()},
    Activities: registry,
}, func(env *tenutotest.Env) {
    charge := env.OnActivity(orders.Charge).Return(orders.ChargeOutput{OK: true}, nil)
    env.OnActivityType[orders.NotifyArgs, struct{}]("orders.notify").Return(struct{}{}, nil)
    var out orders.Output
    if err := env.RunWorkflow(orders.OrderWorkflow.Type(), orders.Input{ID: "o-1"}, &out); err != nil {
        t.Fatal(err)
    }
    if len(charge.Inputs()) != 1 {
        t.Fatal("charged more than once")
    }
})
```

- `Env`：`Client()`、`Context()`、`RunWorkflow(type, in, out)`、`OnActivity(fn)`、`OnActivityType[I, O](type)`。
- 替身：`Return`、`ReturnOnce`、`Do`、`After(d)`、`Inputs()`。没给结果的替身执行真实实现；`ReturnOnce` 用完又没有 `Return` / `Do` 时测试失败。
- `OnActivity` 只认直接登记的单结构体参数函数与方法值；多参数、只返回 `error`、单个非结构体参数、没登记的 Activity 用 `OnActivityType`。
- Signal、Query、Update、取消经 `env.Client()`；`time.Sleep` 推进时间。
- `Options`：`Workflows`、`Activities`、`ActivityTaskQueues`（`Activities` 登记的队列之外生产 Worker 还领取的队列；调用处改派队列时必填）、`WorkflowTypes`、`ContextPropagators`、`JSONUnmarshalers`、`MaxTime`（缺省 30 天）、`MaxActivityAttempts`（一个 Activity 连续失败的上限，缺省 1000）。
- 立即失败：Workflow Task 失败或命令被 Server 拒绝（Activity 缺超时、子 Workflow 定义不在 `Options.Workflows` 等）、`ConfigError` 暂停、缺实现也缺替身的 Activity、真实实现被派到 Options 不领取的队列、`ReturnOnce` 用完、Activity 连续失败到上限、登记的 Activity 与定义的契约不兼容（没有重新生成）、走到 `MaxTime`（列出停住的 Run）。时间停住约 30 秒实际时间时进程 panic。
- 测 Activity 失败的分支：返回 `apperror.NewNonRetryable`，或给调用设 `RetryPolicy.MaxAttempts`；缺省重试策略没有次数上限。
- 限制：回调里不用 `t.Parallel` / `t.Run` / `t.Context()`；`sql.DB` 等在回调里创建并关闭；气泡里有 goroutine 读网络时时间停住（keep-alive 连接、回调里的 `httptest.NewServer`）：访问网络的 Activity 换成替身，确需请求时服务端建在回调外、客户端设 `DisableKeepAlives: true`；时间从 2000-01-01 UTC 起；不跑 Schedule 与批量操作。
