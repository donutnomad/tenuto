---
title: Child Workflow
description: 启动子 Workflow、等待结果、并发组合与失败处理
status: Stable
---

# Child Workflow

<FeatureStatus status="Stable" />

Child Workflow 把独立生命周期、独立 History 或可复用的业务过程拆成新的 Workflow Execution。父 Run 启动子 Run 并等待它的终态。

## 启动并等待

推荐写法是调用生成器为子 Workflow 写出的强类型桥 `ExecuteXxxChild`，输出是子 Workflow 的输出结构体，字段可以直接比较与分支：

```go
import "example.com/custodian/transfer"

out, err := transfer.ExecuteTransferChild(ctx, transfer.TransferInput{TransferID: in.ID, Amount: in.Amount})
if err != nil {
    return PayoutOutput{}, err
}
if out.Status == "confirmed" {
    return PayoutOutput{Result: "paid", TxID: out.TxID}, nil
}
```

签名：`func ExecuteTransferChild(ctx workflow.Context, in TransferInput, opts ...workflow.ChildWorkflowOptions) (TransferOutput, error)`。

- 每个签名为 `func(workflow.Context, In) (Out, error)` 的 `@Workflow` 在自己的包里得到一个桥，写在 `zz_<pkg>_contract_gen.go`；桥名取自 Workflow Type 的最后一段，规则见[注解与代码生成](/develop/code-generation#子-workflow-桥)。
- 父 Workflow 可以在同一个包（递归）、同一模块的其他包或另一个 Go 模块里；跨包时 import 子 Workflow 的包。
- 生成器把调用改写成 `workflow.ExecuteChildWorkflow(ctx, "<子 Workflow 的 type>", in, opts...).Get(ctx, &out)`，`out` 的类型是子 Workflow 的输出类型。Program、命令与 History 与手写的这行代码相同，失败、取消与父关闭策略的语义见下文。
- 子 Workflow 的输出按 `Out` 的 `json` tag 解码。

也可以直接调用 `ExecuteChildWorkflow`：

```go
var child map[string]any
err := workflow.ExecuteChildWorkflow(ctx, "child-wf", input).Get(ctx, &child)
if err != nil {
    return err
}
```

签名：`func ExecuteChildWorkflow(ctx Context, workflowType string, input any, opts ...ChildWorkflowOptions) ChildWorkflowFuture`。

- `workflowType` 是子 Workflow 的 Workflow Type，即子 Workflow 的 `@Workflow(type=...)`，需要已在同一 Namespace 登记。
- `input` 是结构体或 `map[string]any`，作为子 Workflow 的输入。
- `opts` 可选：`ParentClosePolicy`（见下文「父关闭策略」）与 `WaitForCancellation`（见下文「取消子 Workflow」）。
- 调用时立即产生启动命令，返回的 Future 用 `Get` 等待；`Get` 的目标是结构体指针或 `*map[string]any`，内容是子 Run 的 Output。目标是 `map[string]any` 时元素类型是 `any`，与字面量比较前要先断言类型；按字段分支用结构体目标或桥。

## 失败处理

| 子 Run 终态 | 父 Run 的 `Get` |
| --- | --- |
| `completed` | 返回 `nil`，`out` 写入子 Run 的 Output（桥返回解码后的 `Out`） |
| `failed` | 返回结构化错误，保留子 Workflow 返回的 Type、details 和 cause |
| `cancelled` | 返回取消错误，`workflow.IsCanceledError(err)` 为 true |

子 Workflow（结果类型是 `*Output`）返回 `nil, nil` 时，父 Workflow 经 `ExecuteXxxChild` 与 `ExecuteChildWorkflow(...).Get(ctx, &out)` 都得到指向零值对象的非 nil 指针；要表达“没有结果”，在 `Output` 里设一个字段。`client` 的 `Get` 读进 `*T` 得到 nil。

桥与 `ExecuteChildWorkflow(...).Get` 返回同一个错误。子 Workflow 返回的应用错误可以在父 Workflow 里按类型分支：

```go
out, err := transfer.ExecuteTransferChild(ctx, in)
if err != nil {
    if workflow.IsApplicationError(err, "TransferDeclined") {
        return PayoutOutput{Result: "declined"}, nil
    }
    return PayoutOutput{}, err
}
```

```go
var out map[string]any
err := workflow.ExecuteChildWorkflow(ctx, "child-wf", input).Get(ctx, &out)
if err != nil {
    if workflow.IsApplicationError(err, "ChildDeclined") {
        return workflow.NewApplicationErrorWithCause("child declined, parent aborted", "ParentAborted", err)
    }
    return err
}
```

## 取消子 Workflow

发起子 Workflow 的 Context 被取消（父 Run 收到取消请求时的根 Context，或 `workflow.WithCancel` 的作用域）时，父 Workflow 产生 `RequestCancelChildWorkflow`：父 History 记 `ChildWorkflowCancelRequested`，子 Workflow 的当前 Run 收到取消请求（`WorkflowCancellationRequested`），由子 Workflow 的代码决定它的终态。父 Run 提交请求之后、向子 Run 发出之前进程退出时，子 Run 的恢复补发请求。

`ChildWorkflowOptions.WaitForCancellation` 决定父 Workflow 何时拿到结果，与 Temporal 相同：

| `WaitForCancellation` | 父 Run 的 `Get` |
| --- | --- |
| `false`（默认） | 取消请求发出即返回取消错误，子 Workflow 继续处理取消 |
| `true` | 等子 Workflow 结束：以 cancelled 结束时返回取消错误，完成或失败时返回它的结果 |

```go
out, err := refund.ExecuteRefundChild(ctx, input, workflow.ChildWorkflowOptions{
    WaitForCancellation: true,
})
```

不等子 Workflow 的父 Run 关闭之后，仍在运行的子 Workflow 按父关闭策略处理：`RequestCancel` 不对已经收到取消请求的子 Run 重复请求，`Terminate` 终止它。

## 父关闭策略

父 Run 关闭时，仍在运行的子 Workflow 按启动时选择的父关闭策略处理（与 Temporal 的 Parent Close Policy 相同）：

| 策略 | 常量 | 父 Run 关闭时 |
| --- | --- | --- |
| Terminate（默认） | `workflow.ParentClosePolicyTerminate` | 终止子 Workflow，终止原因为 `by parent close policy` |
| RequestCancel | `workflow.ParentClosePolicyRequestCancel` | 向子 Workflow 请求取消，子 Run 自己决定如何结束 |
| Abandon | `workflow.ParentClosePolicyAbandon` | 子 Workflow 继续运行 |

```go
audit := workflow.ExecuteChildWorkflow(ctx, "audit-workflow", input, workflow.ChildWorkflowOptions{
    ParentClosePolicy: workflow.ParentClosePolicyAbandon,
})
```

- 父 Run 以任何方式关闭都适用：完成、失败（含超时与失败后重试）、Workflow 代码返回取消错误的 cancelled、终止、continue-as-new、被 reset 取代。子 Workflow 属于启动它的那个 Run，不随 continue-as-new 或重试转给下一代 Run。
- 策略作用在子 Workflow 的当前 Run 上：子 Workflow 自己 continue-as-new、重试或被 reset 之后，处理的是接替的 Run。
- 已经结束的子 Workflow 不受影响。被终止的子 Workflow 按它自己启动的子 Workflow 的策略继续向下处理。
- Abandon 的子 Workflow 在父 Run 关闭之后结束时，父 Run 的 History 不再追加事件。
- 策略记录在父 Run 的 `ChildWorkflowStarted` 事件（`parentClosePolicy`）与子关联状态里。父 Run 关闭之后、处理子 Workflow 之前 Server 崩溃时，启动恢复或全量补偿（`WORKFLOW_RECONCILE_FULL_SCAN_INTERVAL`，默认 10m）从仍在运行的子 Run 出发补做。Server 同时认识子 Workflow 动作的投递意图行（`child_start`、`child_cancel`、`child_close`、`parent_close_policy`），写入这些行的版本把这类崩溃窗口缩短到秒级（见[升级](/operations/upgrades#子-workflow-与关闭后动作的投递意图)）。
- 父 Run 关闭时还没建好的子 Run 不再建立。

## 并发启动多个 Child

桥等子 Workflow 结束才返回。并发调用多个子 Workflow 时，把桥调用放进协程；协程在同一个 Workflow Task 里运行到阻塞，几个子 Run 一起启动：

```go
var fromOut, toOut riskscreen.ScreenOutput
var fromErr, toErr error
wg := workflow.NewWaitGroup(ctx)
wg.Go(ctx, func(ctx workflow.Context) {
    fromOut, fromErr = riskscreen.ExecuteRiskScreenChild(ctx, riskscreen.ScreenInput{Account: in.From})
})
wg.Go(ctx, func(ctx workflow.Context) {
    toOut, toErr = riskscreen.ExecuteRiskScreenChild(ctx, riskscreen.ScreenInput{Account: in.To})
})
wg.Wait(ctx)
if fromErr != nil {
    return PayoutOutput{}, fromErr
}
if toErr != nil {
    return PayoutOutput{}, toErr
}
if fromOut.Verdict != "pass" || toOut.Verdict != "pass" {
    return PayoutOutput{Result: "blocked"}, nil
}
```

等待最先结束的一个：协程把结果发到 Channel，主协程 `Receive` 第一个；或者用 `ExecuteChildWorkflow` 的 Future 与 Selector。

直接调用 `ExecuteChildWorkflow` 时，连续调用在同一个 Workflow Task 里启动多个子 Run，之后依次 `Get`：

```go
payment := workflow.ExecuteChildWorkflow(ctx, "payment-workflow", paymentInput)
inventory := workflow.ExecuteChildWorkflow(ctx, "inventory-workflow", inventoryInput)

var paymentResult PaymentOutput
if err := payment.Get(ctx, &paymentResult); err != nil {
    return err
}
var inventoryResult map[string]any
if err := inventory.Get(ctx, &inventoryResult); err != nil {
    return err
}
```

等待最先结束的一个，用 Selector 的 `AddChildFuture`：

```go
sel := workflow.NewSelector(ctx)
sel.AddChildFuture(ctx, payment, func(f workflow.ChildWorkflowFuture) {
    _ = f.Get(ctx, &paymentResult)
})
sel.AddChildFuture(ctx, inventory, func(f workflow.ChildWorkflowFuture) {
    _ = f.Get(ctx, &inventoryResult)
})
sel.Select(ctx)
```

一次 `Select` 只处理一个 case，处理两个子 Run 需要调用两次。

## 确定性

Child 的 ID 由协程路径和该协程内的 Child 序号生成（主协程的第一个 Child 是 `#c1`）。新增、删除或重排 `ExecuteChildWorkflow` 或桥调用属于需要 [版本保护](/develop/versioning) 的修改。把 `ExecuteChildWorkflow(...).Get` 换成等价的桥调用不改变 Program（同一个位置、同一个协程），已有的 Run 照常重放。

## 限制

- 子 Workflow 的输入输出通过 JSON object 传递。
- 只有签名为 `func(workflow.Context, In) (Out, error)` 的 `@Workflow` 生成桥；没有输入、只返回 `error` 或只返回数据的 Workflow 用 `ExecuteChildWorkflow` 调用。
- 子 Workflow 选项只有父关闭策略；子 Run 的 Workflow ID 与超时由引擎决定。
- 同一 Namespace 和 Workflow ID 同时只保留一个活跃 Run 的规则见 [编写 Workflow](/develop/workflows) 的「启动 Run」；子 Run 的 Workflow ID 由父 Run ID 和 Child ID 组成，与顶层 Run 和其他子 Run 互不冲突。
- 按 Workflow ID 查询、Signal 或取消子 Run 时使用 `<父 Run ID>/<Child ID>`，或者直接使用子 Run ID。

## Trace Step Into

在 Trace 调试台中，执行到 `ExecuteChildWorkflow` 调用行时可以 Step Into：

1. 当前栈顶切换到 Child Workflow。
2. 父 Workflow 栈保留在下一层。
3. 代码区域聚焦 Child 源码和当前行。
4. 变量区域显示 Child 当前栈帧变量。
5. Step Out 返回父 Workflow 调用点之后。

## 边界建议

适合拆为 Child Workflow 的场景：

- 独立业务生命周期，例如支付、审批、履约。
- 需要单独查看、取消或重试的子过程。
- 多个父流程共享的持久化编排。
- 希望隔离 Event History 增长的流程片段。

完整示例见仓库 `docs/examples/child-workflow`：`payout` 用桥并发调用两次 `riskscreen`，再调用 `transfer`，按输出字段与失败类型分支。
