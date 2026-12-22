---
title: Signal
description: 发送与接收 Signal、循环消费、Selector 组合、Signal-With-Start 和重复消息处理
status: Stable
---

# Signal

<FeatureStatus status="Stable" />

Signal 把外部事实追加到 Event History。调用在 Signal 持久化之后返回，Workflow 在后续 Workflow Task 中消费它。Workflow Task 进行期间（已被 Worker 领取、尚未关闭）到达的 Signal 先进 Run 的缓冲区，这个 Workflow Task 关闭时写入 History：HTTP 应答的 `event_id` 此时为 0，Query 在写入之前看不到这条 Signal（见 [Event History](/concepts/event-history#执行期间到达的事实)）。Signal 没有返回值；需要同步结果时使用 [Update](/develop/updates)。

## 接收 Signal

`workflow.WaitSignal(ctx, name)` 返回 `workflow.SignalFuture`，`Get` 阻塞到对应的 Signal 到达：

```go
var decision map[string]any
if err := workflow.WaitSignal(ctx, "approval-result").Get(ctx, &decision); err != nil {
    return err
}
```

- `Get` 的目标是 `*map[string]any`，内容是调用端发送的 JSON object。
- Signal 可以先于等待点到达：它保存在 History 里，Workflow 走到 `WaitSignal` 时立即取得。
- 同名 Signal 是一个队列，语义与 Temporal 的 Signal Channel 相同：`SignalFuture` 第一次被消费（`Get` 返回，或 Selector 选中它并执行回调）时取走该名称下一条未消费的 Signal，之后对它 `Get` 一直返回这一条。调用 `WaitSignal` 本身不占 Signal；没被消费的 Future（例如 Selector 循环里没被选中、随后丢弃的那个）也不占。
- 多个同名 Future 按消费的先后分配 Signal：先 `Get` 的取到较早的一条，与调用 `WaitSignal` 的先后无关。消费顺序由 History 决定，重放时相同。
- Selector 只在 `SignalFuture` 此刻能取走一条 Signal 时选中它，选中与取走是同一步。两个同名 Future（同一个 Selector 的两个 case，或兄弟协程各自的 Selector）只到了一条 Signal 时，只有一个被选中；另一个的 `Select` 继续等待，直到下一条同名 Signal 到达。

把 Signal 内容交给 Activity 处理：

```go
var decision map[string]any
if err := workflow.WaitSignal(ctx, "approval-result").Get(ctx, &decision); err != nil {
    return err
}
var applied map[string]any
if err := workflow.ExecuteActivity(ctx, activities.ApplyDecision, decision, workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second}).Get(ctx, &applied); err != nil {
    return err
}
```

## 循环接收

每次 `Get` 消费下一条同名 Signal：

```go
for i := 0; i < in.ExpectedApprovals; i++ {
    var approval map[string]any
    if err := workflow.WaitSignal(ctx, "approval").Get(ctx, &approval); err != nil {
        return Output{}, err
    }
    // 处理第 i 条 approval
}
```

长期接收 Signal 的 Workflow 通过 [Continue-As-New](/develop/continue-as-new) 控制 History 长度。

## 等待多个名称的 Signal

多个名称依次等待：

```go
var one map[string]any
if err := workflow.WaitSignal(ctx, "one").Get(ctx, &one); err != nil {
    return err
}
var two map[string]any
if err := workflow.WaitSignal(ctx, "two").Get(ctx, &two); err != nil {
    return err
}
```

等待最先到达的一个，用 Selector：

```go
approve := workflow.WaitSignal(ctx, "approve")
reject := workflow.WaitSignal(ctx, "reject")

outcome := ""
sel := workflow.NewSelector(ctx)
sel.AddSignalFuture(ctx, approve, func(f workflow.SignalFuture) {
    var out map[string]any
    _ = f.Get(ctx, &out)
    outcome = "approved"
})
sel.AddSignalFuture(ctx, reject, func(f workflow.SignalFuture) {
    var out map[string]any
    _ = f.Get(ctx, &out)
    outcome = "rejected"
})
sel.Select(ctx)
```

在循环里每轮新建 Selector、重新调用 `WaitSignal` 是安全的：上一轮没被选中的 Future 没有消费 Signal，之后到达的 Signal 由新一轮的 Future 收到。

```go
for !approved {
    sel := workflow.NewSelector(ctx)
    sel.AddSignalFuture(ctx, workflow.WaitSignal(ctx, "approve"), func(f workflow.SignalFuture) {
        var out map[string]any
        _ = f.Get(ctx, &out)
        approved = true
    })
    sel.AddSignalFuture(ctx, workflow.WaitSignal(ctx, "tick"), func(f workflow.SignalFuture) {
        var out map[string]any
        _ = f.Get(ctx, &out)
        ticks++
    })
    sel.Select(ctx)
}
```

Signal 与 Activity、Child Workflow、Channel 的组合见 [并发、Channel 与 Selector](/develop/concurrency)。Signal 与超时的组合见 [Timer 与 Workflow Sleep](/develop/timers)。

## 在协程里接收

`WaitSignal` 可以放进 `workflow.Go` 协程，主协程用 `workflow.Await` 等待它修改的状态：

```go
stopped := false
workflow.Go(ctx, func(ctx workflow.Context) {
    var stop map[string]any
    _ = workflow.WaitSignal(ctx, "stop").Get(ctx, &stop)
    stopped = true
})
```

## 发送 Signal

```go
err := c.SignalWorkflow(ctx, workflowID, runID, "approval-result", map[string]any{
    "message_id": messageID,
    "approved":   true,
})
```

`c` 是 [`sdk/client`](/sdk/client) 的 `Client`，Namespace 取自它。签名：`SignalWorkflow(ctx, workflowID, runID, signalName string, arg any) error`，`arg` 编码成 JSON 对象，可以为 `nil`。`runID` 为空时，Server 用 Namespace 和 Workflow ID 解析 current Run；携带 Run ID 时固定到具体 Run。向已结束的 Run 发送新的 Signal 返回 `ErrInvalidArgument`。

HTTP 入口是 `POST /runtime/workflow/signal`：

```bash
curl --fail-with-body -sS "$TENUTO_URL/runtime/workflow/signal" \
  -H 'Content-Type: application/json' \
  -d '{"namespace":"orders","run_id":"<run-id>","name":"approval-result","input":{"approved":true}}'
```

从另一个 Workflow 发送用 `workflow.SignalExternalWorkflow`，见[外部 Workflow](/develop/external-workflows#signalexternalworkflow)。

## Signal-With-Start

`SignalWithStartWorkflow` 在同一个 Workflow ID 临界区内解析 current Run：存在进行中的 Run 时向它写入 Signal；没有 Run 或上一个 Run 已结束时，按 Workflow Type 启动新 Run，并在同一个事务里写入 Signal。

```go
run, err := c.SignalWithStartWorkflow(
    ctx,
    workflowID,                                // Workflow ID
    "approval-requested",                      // Signal Name
    map[string]any{"message_id": requestID},   // Signal 参数
    client.StartWorkflowOptions{},
    "approval-flow",                           // Workflow Type
    map[string]any{"order_id": orderID},       // 启动输入
)
```

详见 [Signal-With-Start](/sdk/signal-with-start)。

## 交付模型

Go SDK 的每次 `SignalWorkflow` / `SignalWithStartWorkflow` 带一个 SDK 生成的 request ID：连接中断、网关 502/504 等瞬时错误由 SDK 重发，同一个 Run 上同一个 request ID 只记一条 `WorkflowSignaled`（HTTP 调用方在请求体里给 `request_id` 得到同样的去重）。`SignalWorkflow` 重发到达时 Run 已经结束（例如这条 Signal 让 Workflow 完成、应答在途中丢失）返回 `ErrInvalidArgument`。`SignalWithStartWorkflow` 的重发在第一次启动的 Run 已经结束时同样返回那个 Run 与第一次的事件 ID，不启动第二个 Run，见 [Signal-With-Start](/sdk/signal-with-start#重发与去重)。

Workflow 失败后按重试策略等待退避的重试 Run 收到 Signal 时，Signal 写入它的 History，不让重试提前开始，退避到期后的第一个 Workflow Task 一并处理（同 Temporal）。Signal-With-Start 落到退避中的重试 Run 上时立即调度 Workflow Task，重试 Run 提前开始（同 Temporal 默认的 `EnableSignalWithStartWorkflowTaskBackoff=false`）。

`SignalWorkflow` 的 request ID 只覆盖这一次调用。调用超出 `ctx` 期限后应用代码再调用一次、或进程重启后重放消息，是新的 request ID，会形成第二条 Signal；这类重发用下一节的 `SignalWorkflowWithOptions` 带稳定的 `RequestID`。

## MQ 消费者的幂等 Signal

把 MQ 消息转成 Signal 的消费者会收到重投的消息。用 `SignalWorkflowWithOptions` 把消息 ID 作为 `RequestID` 传入，重投的消息在同一个 Run 上不再记 Signal：

```go
err := c.SignalWorkflowWithOptions(ctx, client.SignalWorkflowOptions{
    WorkflowID: msg.OrderID,
    SignalName: "payment-received",
    Arg:        PaymentReceived{Amount: msg.Amount},
    RequestID:  "mq:payments:" + msg.ID, // 稳定的业务键
})
switch {
case err == nil:
    msg.Ack() // 第一次记下，或同一个 Run 已记过这个 RequestID
case errors.Is(err, client.ErrInvalidArgument):
    msg.Ack() // 目标 Run 已结束或请求不合法，按业务决定是否转人工
default:
    msg.Nack() // 瞬时错误，重投时带同一个 RequestID
}
```

Server 的去重语义：

- **范围是一个 Run**：键是 Run 与 `RequestID`。写入时解析到的 Run（给出 `RunID` 时是它，否则是 Workflow ID 的 current Run）上已有同一个 `RequestID` 的 `WorkflowSignaled`（包括 Workflow Task 进行期间缓冲、尚未写入 History 的那条）时不再记录，调用返回成功，HTTP 应答带第一次的 `event_id`。去重没有过期时间，与 Run 的 History 同存。
- **不跨 Run**：Continue-As-New、失败重试、Reset 产生的新 Run 有自己的去重范围。Run 接续之后只带 Workflow ID 重投同一个 `RequestID`，会在新 Run 上再记一条。会 Continue-As-New 且要求恰好一次的 Workflow 把已处理的消息 ID 带进 Continue-As-New 的输入，在 Workflow 里按它跳过。
- **Run 结束后照常判重**：这个 Run 已经记下的 `RequestID` 重发时返回成功，包括第一次到达时 Workflow Task 正在进行、Run 随即结束的情形；没有记下过的 `RequestID` 返回 `ErrInvalidArgument`。`RunID` 为空时判重的对象是重发时的 current Run：Workflow ID 在两次发送之间启动了新 Run 时，重发按新的 Signal 处理。
- `RequestID` 区分大小写，至多 128 字节（`protocol.MaxRequestIDLength`），Server 只检查长度。SDK 另外拒绝不是合法 UTF-8 的值：JSON 传输会把非法字节换成 U+FFFD，不同的键可能变成同一个。空值表示由 SDK 为这次调用生成。
- `SignalWithStartWorkflowWithOptions` 的 `RequestID` 同时是启动的幂等键，判重范围更大：Workflow ID 的 current Run（运行中或已结束）或它的链首已记过这个 `RequestID` 的 Signal 时返回那个 Run，不启动、不再记 Signal，见 [Signal-With-Start](/sdk/signal-with-start#重发与去重)。

HTTP 调用方在 `POST /runtime/workflow/signal` 的请求体里给 `request_id`，语义相同。

## 行为矩阵

| 场景 | Server 行为 | 调用方策略 |
| --- | --- | --- |
| Run 正在运行 | 写入 `WorkflowSignaled` 并调度 Workflow Task | 保存 Event ID |
| Run ID 为空 | 解析 current Run | 使用 Workflow ID 跟随 Run Chain |
| 目标 Run 已终态 | 返回终态错误 | 查询 current Run 或停止投递 |
| 连接中断、网关 502/503/504 | SDK 以同一 request ID 重发，只记一条 | 无需处理 |
| 调用超出 `ctx` 期限且提交结果未知 | 事件可能已经持久化 | 用 `SignalWorkflowWithOptions` 带同一个 `RequestID` 重发 |
| 同一个 `RequestID` 重发到同一个 Run（运行中或已结束） | 不再记录，返回成功 | 无需处理 |
| Workflow 尚未到等待点 | Signal 保存在 History | Workflow 执行到等待点时消费 |
| 同名 Signal 多次到达 | 按 Event 顺序保存 | 按调用次序逐条消费 |
| Workflow 不再等待该名称 | Signal 保留在 History，无人消费 | 发送前确认 Workflow 的等待契约 |

Signal 适合审批结果、外部状态变化和异步通知。
