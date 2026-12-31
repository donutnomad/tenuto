---
title: Workflow 测试工具包
description: 用 sdk/tenutotest 在几行代码里跑完一个 Workflow，计时器与超时立即到期，Activity 换成强类型替身
status: Preview
---

# Workflow 测试工具包

<FeatureStatus status="Preview" />

`sdk/tenutotest` 在一个测试进程里运行真实的内存 Server、到期扫描、Client 与 Worker。所有 goroutine 都在等待时，时间直接跳到下一个到期点（Go 的 `testing/synctest`），跳过 30 天用不到 1 秒。计时器、超时、重试、Signal、子 Workflow 的行为就是 Server 的行为。

## 最小例子

下面测试 `docs/examples/saga-workflow`：扣款前两次临时失败，第三次成功。

```go
func TestSagaOrderRetriesCharge(t *testing.T) {
    registry := activity.NewRegistry()
    if err := sagaflow.RegisterActivities(registry); err != nil {
        t.Fatal(err)
    }
    options := tenutotest.Options{
        Workflows:  []registration.Definition{sagaflow.WorkflowDefinition()},
        Activities: registry,
    }
    tenutotest.Run(t, options, func(env *tenutotest.Env) {
        charge := env.OnActivity(sagaflow.ChargePayment).
            ReturnOnce(sagaflow.ChargePaymentOutput{}, apperror.New("payment provider unavailable", "PaymentUnavailable")).
            ReturnOnce(sagaflow.ChargePaymentOutput{}, apperror.New("payment provider unavailable", "PaymentUnavailable")).
            Return(sagaflow.ChargePaymentOutput{Status: "charged", PaymentID: "p-1"}, nil)

        var out sagaflow.OrderOutput
        in := sagaflow.OrderInput{OrderID: "o-1", Amount: 1999}
        if err := env.RunWorkflow(sagaflow.SagaOrderWorkflow.Type(), in, &out); err != nil {
            t.Fatal(err)
        }
        if out.PaymentID != "p-1" || len(charge.Inputs()) != 3 {
            t.Fatalf("out = %+v, charge attempts = %d", out, len(charge.Inputs()))
        }
    })
}
```

`registry` 与生产 Worker 登记的相同。没有被替身换掉的 Activity 执行真实实现。

## Options

| 字段 | 含义 |
| --- | --- |
| `Workflows` | 被测的定义（生成代码的 `WorkflowDefinition()` / `WorkflowDefinitions()`） |
| `Activities` | 与 `worker.Options.Activities` 相同，可为 nil |
| `ActivityTaskQueues` | `Activities` 登记的队列之外，生产 Worker 还领取的队列；Workflow 用 `ActivityOptions.TaskQueue` 改派时也列在这里 |
| `WorkflowTypes` | 登记的声明类型 |
| `ContextPropagators`、`JSONUnmarshalers` | 同 `client.Options` |
| `MaxTime` | 测试里时间的上限，缺省 30 天 |
| `MaxActivityAttempts` | 一个 Activity 最多连续失败几次，缺省 1000 |

真实实现只在生产 Worker 领取的队列上执行：`Activities` 登记的队列（没有指定队列的类型对应 `default`）加上 `ActivityTaskQueues`。替身给出结果时不受这条限制，Workflow 定义里声明的队列它都领得到；Workflow 代码运行时改派的队列仍要列进 `ActivityTaskQueues`。

## 驱动 Workflow

- `env.RunWorkflow(workflowType, in, &out)` 启动并等到结束，跟随 continue-as-new 与重试。
- `env.Client()` 是正式的 `client.Client`，用来发 Signal、Query、Update、取消。
- `env.Context()` 用于这些调用；测试因为下面列出的原因失败时它被取消。
- `time.Sleep` 推进测试里的时间。

```go
tenutotest.Run(t, options, func(env *tenutotest.Env) {
    run, err := env.Client().ExecuteWorkflow(env.Context(), client.StartWorkflowOptions{ID: "approval-1"}, "approval", nil)
    if err != nil {
        t.Fatal(err)
    }
    time.Sleep(48 * time.Hour) // 审批人两天后才处理
    if err := env.Client().SignalWorkflow(env.Context(), "approval-1", "", "approve", map[string]any{"ok": true}); err != nil {
        t.Fatal(err)
    }
    if err := run.Get(env.Context(), nil); err != nil {
        t.Fatal(err)
    }
})
```

## Activity 替身

`env.OnActivity(fn)` 按函数找到登记的 Activity Type，输入与输出类型由编译器检查。方法写成方法值，接收者只用来取名字：`env.OnActivity((*orders.UseCase)(nil).Charge)`。

以下 Activity 用 `env.OnActivityType[I, O]("类型")`：

- 多参数、只返回 `error`、单个非结构体参数的 Activity。生成代码为它们登记适配闭包，`I` 是生成的 `<函数名>Args`，没有返回值时 `O` 是 `struct{}`。
- 没有登记进 `Activities`、只被 Workflow 引用的 Activity。

```go
env.OnActivityType[orders.NotifyArgs, struct{}]("orders.notify").Return(struct{}{}, nil)
```

`I`、`O` 的结构与 Activity 的契约不兼容时测试立即失败。

| 方法 | 作用 |
| --- | --- |
| `Return(out, err)` | 每次执行的结果；`apperror` 的类型与不重试标记照常生效 |
| `ReturnOnce(out, err)` | 用一次；可连续调用，重试也算一次执行。用完后执行 `Return` / `Do`，两者都没有时测试失败 |
| `Do(fn)` | 用函数决定结果，并行的 Activity 会并发调用它 |
| `After(d)` | 执行要花 `d`；超过 `StartToCloseTimeout` 时判超时 |
| `Inputs()` | 每次执行收到的输入，含重试 |

没有 `Return`、`ReturnOnce`、`Do` 的替身执行真实实现，用来记录输入或加延时。替身与真实 Activity 走同一套编解码。

## 测试怎样失败

下列情况测试立即失败并写出原因，`env.Context()` 随即取消，`RunWorkflow` 返回同一个原因：

- Workflow Task 失败（panic、不确定性错误等），子 Workflow 同样；
- Server 拒绝 Workflow Task 的命令：Activity 没有任何超时、Activity ID 重复、载荷超限、启动了 `Options.Workflows` 之外的 Workflow Type 等；
- 真实实现被派到 Options 不领取的队列；
- `ReturnOnce` 的结果用完，又没有 `Return` 或 `Do`；
- 一个 Activity 连续失败 `MaxActivityAttempts` 次。信息带最后一个错误；
- `Options.Activities` 里登记的 Activity 与 Workflow 定义的契约不兼容（改了签名没有重新生成）；
- Run 因 `ConfigError` 暂停；
- Workflow 调用了既没有登记、也没有替身的 Activity；
- 时间走到 `MaxTime`。信息列出每个未结束的 Run 停在哪里。等待 Signal 的 Run 显示为 `may be waiting on a signal/timer`，不带 Signal 名；
- 时间停住：约 30 秒实际时间没有进展时测试进程 panic，写出原因与执行过的真实 Activity。同一进程里的其他测试随之结束。

回调不等结果就返回时，已经触发的 Workflow Task 先做完，它的失败同样报告。

缺省重试策略没有次数上限。测「Activity 失败后 Workflow 怎么处理」时，用 `apperror.NewNonRetryable` 返回错误，或给调用设 `RetryPolicy.MaxAttempts`。靠重试轮询、本来就要失败很多次的 Activity 调大 `MaxActivityAttempts`。

## 网络访问

`synctest` 把等网络的 goroutine 当作正在运行，时间在它返回之前不前进。空闲的 keep-alive 连接与监听中的服务端一直在读网络，时间因此在回调里就停住：

| 写法 | 结果 |
| --- | --- |
| 服务端在回调外，客户端用 `http.DefaultClient` | 时间停住 |
| `httptest.NewServer` 在回调里（客户端关掉 keep-alive 也一样） | 时间停住 |
| 服务端在回调外，客户端 `DisableKeepAlives: true`，或请求后 `CloseIdleConnections()` | 通过 |

访问外部系统的 Activity 换成替身。需要让它真的发请求时：

```go
server := httptest.NewServer(handler) // 回调外
defer server.Close()
httpClient := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
tenutotest.Run(t, options, func(env *tenutotest.Env) {
    // Activity 用 httpClient 访问 server.URL
})
```

一次请求超过 30 秒实际时间同样判为时间停住。

## 限制

- 回调里不能调用 `t.Parallel`、`t.Run`。在外层测试里调用它们没有限制。
- 带后台 goroutine 的资源（`sql.DB`、连接池）在回调里创建并在回调里关闭。
- 时间从 2000-01-01 00:00 UTC 开始。
- 气泡里有 goroutine 在读网络时时间停住，见下面的「网络访问」。
- 回调里等待用 `env.Context()`。外层 `t.Context()` 的 channel 创建在气泡外，等它时时间不前进。
- 回调里用外层的 `t.Fatal` 时，Go 额外打印一行 `subtest may have called FailNow on a parent test`，失败原因在它前面。
- 每个队列同时执行的 Activity 上限是 64。
- 不运行 Schedule 触发与批量操作，不模拟网络故障与 Server 重启。
