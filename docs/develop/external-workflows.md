---
title: 外部 Workflow：Signal 与 Update-With-Start
description: 在 Workflow 里向另一个 Workflow 发 Signal、执行 Update-With-Start 并持久等待结果
status: Stable
---

# 外部 Workflow：Signal 与 Update-With-Start

<FeatureStatus status="Stable" />

Workflow 可以直接与同一 Namespace 里的其他 Workflow 交互：

- `workflow.SignalExternalWorkflow` 向另一个 Workflow 发 Signal，Future 在 Signal 写进目标的 History 之后完成。
- `workflow.UpdateWithStartWorkflow` 与客户端的 [Update-With-Start](/sdk/update-with-start) 语义相同：目标没有运行时先启动，再执行 Update。Future 在 Update 完成后带结果完成。

两个操作都是持久命令：发起与结果各写一条调用方的 History 事件。重放时从 History 读回结果，不重复发送。结果在 Server 重启、Worker 更换之后照样送达。

需要 Tenuto v1.2.0 及以上的 Server，发布顺序见[混跑与发布顺序](#混跑与发布顺序)。

## SignalExternalWorkflow

```go
err := workflow.SignalExternalWorkflow(ctx, entityID, "", "finish", entity.FinishSignal{Result: "granted"}).Get(ctx, nil)
if workflow.IsApplicationError(err, "ExternalWorkflowNotFound") {
    // 目标不存在
}
```

签名：`SignalExternalWorkflow(ctx workflow.Context, workflowID, runID, signalName string, arg any) ExternalWorkflowFuture`。

- `runID` 为空时发给目标 Workflow ID 的 current Run；给出时固定发给这个 Run。
- `arg` 按 JSON tag 编码成 JSON 对象，可以为 `nil`。目标用 `workflow.WaitSignal(ctx, signalName)` 接收。
- `Get(ctx, nil)` 在 Signal 写进目标 History 后返回 `nil`。同一次调用最多投递一次：Server 用调用方 Run 与调用位置生成 Signal 的 request ID，重复投递只记一条 `WorkflowSignaled`。
- 失败时 `Get` 返回不可重试的应用错误，`Type` 取下表的值：

| Type | 情况 |
| --- | --- |
| `ExternalWorkflowNotFound` | Workflow ID 没有 Run，或给出的 Run ID 不存在 |
| `ExternalWorkflowClosed` | 目标 Run 已结束 |
| `ExternalWorkflowRequestRejected` | 目标拒绝请求，例如载荷超过上限 |

## UpdateWithStartWorkflow

```go
var got entity.WaitResult
err := workflow.UpdateWithStartWorkflow(ctx, workflow.UpdateWithStartWorkflowOptions{
    WorkflowID:   in.EntityID,
    WorkflowType: entity.Type,
    Input:        entity.Input{ID: in.EntityID},
}, "wait-result").Get(ctx, &got)
```

签名：`UpdateWithStartWorkflow(ctx workflow.Context, opts UpdateWithStartWorkflowOptions, updateName string, args ...any) ExternalWorkflowFuture`。

| 选项 | 说明 |
| --- | --- |
| `WorkflowID` | 必填，目标 Workflow ID |
| `WorkflowType` | 必填。目标正在运行时必须与它的类型相同；不同时 Update 以 `ExternalWorkflowRequestRejected` 失败 |
| `Input` | 启动新 Run 时的输入；复用运行中的 Run 时不使用 |
| `WorkflowIDConflictPolicy` | 只支持 `workflow.WorkflowIDConflictPolicyUseExisting`（缺省）：已有运行中的 Run 时复用它，没有时启动新 Run |
| `UpdateID` | Update 的幂等键。缺省由 Server 按调用方 Run 与调用位置生成，每个调用方各执行一次 Update。去重范围是目标的一个 Run（同客户端 Update）：多个调用方给同一个 `UpdateID`、落到同一个 Run 时目标只执行一次，大家拿同一个结果；落到不同的 Run（中间 Continue-As-New、上一个 Run 结束后启动新 Run）时在新 Run 上再执行一次。同一次调用无论重试多少次只被一个 Run 接受，见[实现](#实现) |

`args` 按 Update Handler 的参数依次编码，规则与客户端 `UpdateWorkflow` 的 `Args` 相同。没有 `TaskQueue` 选项：Tenuto 按 Workflow Type 投递 Workflow Task。

`Get(ctx, &out)` 等 Update 完成，结果按 `out` 的 JSON tag 解码；`out` 是结构体指针或 `*map[string]any`，也可以为 `nil`。Handler 的结果可以是任意 JSON 值：`Get(ctx, nil)` 忽略结果；结果是标量或切片时不能解码进结构体或 map，`Get(ctx, &out)` 返回 `DataConversionError`，这类结果用 `Get(ctx, nil)` 等完成，或让 Handler 返回结构体。Handler 可以长时间阻塞（`Await`、Activity、Timer），调用方的 Run 一直等待，期间不占 Worker。

`Get` 返回的错误：

| 情况 | 错误 |
| --- | --- |
| Handler 返回错误 | Handler 的错误，`Type` 与 details 原样保留 |
| Handler 完成前目标 Run 已结束 | `AcceptedUpdateCompletedWorkflow` |
| 目标没有同名 Handler | `UnknownUpdate` |
| Validator 拒绝、目标类型不符、`WorkflowType` 没有登记、参数或输入不合法 | `ExternalWorkflowRequestRejected` |

## 等待多个、并发

两个 Future 都可以在 `workflow.Go` 的协程里调用，也可以放进 Selector：

```go
sel := workflow.NewSelector(ctx)
sel.AddExternalFuture(ctx, workflow.UpdateWithStartWorkflow(ctx, optsA, "wait-result"), func(f workflow.ExternalWorkflowFuture) {
    _ = f.Get(ctx, &first)
})
sel.AddExternalFuture(ctx, workflow.UpdateWithStartWorkflow(ctx, optsB, "wait-result"), func(f workflow.ExternalWorkflowFuture) {
    _ = f.Get(ctx, &first)
})
sel.Select(ctx)
```

## 取消与关闭

- 调用方的 `ctx` 被取消时 `Get` 返回取消错误，调用方停止等待。目标不受影响：已投递的 Signal 留在目标 History 里，已接受的 Update 继续执行。调用方 Run 仍在运行时，操作完成后 Server 照常把结果事件写进调用方的 History，Workflow 不再读取它。`ctx` 在调用之前已取消时不发出命令。
- 调用方 Run 在操作完成前结束（返回、失败、Continue-As-New、终止）时，尚未投递的 Signal 不再投递，Update 的结果不再写回，目标同样不受影响。需要确认送达时先 `Get` 再返回。
- Reset 的重置点上有尚未完成的外部操作时 Reset 被拒绝（`cannot reset: pending external workflow signals or updates exist at reset point`），选择操作完成之后的重置点。

## 共享资源实体模式

一个长期运行的实体 Workflow 串行管理一份资源，多个 Workflow 经 Update 等它的结果，另一个 Workflow 经 Signal 推进它。完整可运行示例在 `docs/examples/shared-entity`：

- `entity`（`slots.entity`）：Update `wait-result` 的 Handler `Await` 到收到 Signal `finish`，返回结果；所有等待中的 Handler 返回后实体结束。
- `waiter`（`slots.waiter`）：`UpdateWithStartWorkflow(..., "wait-result")`。第一个 waiter 启动实体，之后的 waiter 复用运行中的实体。
- `releaser`（`slots.releaser`）：`SignalExternalWorkflow(ctx, entityID, "", "finish", ...)`。

实体结束后到达的 Update-With-Start 会启动一个新的实体 Run。需要「结束后不再接受」时让实体保持运行，或在 Handler 里按状态返回业务错误。

## 与 Temporal 的差异

- Temporal 的 Workflow 只能 `SignalExternalWorkflow` 与 `RequestCancelExternalWorkflow`，不能从 Workflow 里发送 Update；跨 Workflow 的请求与响应用 Nexus 或 Activity 调客户端。Tenuto 的 `UpdateWithStartWorkflow` 是扩展：结果作为调用方的持久事件写回，不经过 Activity。
- Temporal 的 `SignalExternalWorkflow` 有 `childWorkflowOnly` 选项，Tenuto 没有。
- Tenuto 没有 `RequestCancelExternalWorkflow`；需要取消时向目标发 Signal，由目标自己处理。

## 版本与载荷检查

`UpdateWithStartWorkflow` 的结果按 Update 名记为载荷位置 `result of external update "<name>"`，`auto_upgrade` 换版前与 Activity 结果一样检查 History 里已有的结果能否被新类型读回，见[换版前的载荷检查](/develop/versioning)。Update 名不是常量时，这个解码处记为无法确定。

不生成强类型桥：Update 的参数与结果类型由目标 Workflow 的 Handler 决定，生成器在调用方的包里看不到目标的 Handler 注册，`Get(ctx, &out)` 直接解码进结构体。

## 混跑与发布顺序

1. **全部** Server 副本升级到 v1.2.0 及以上之后，才发布使用这两个 API 的 Workflow 代码。没有 schema 迁移。
2. Server 在派发 Workflow Task 时声明 `external-workflow-v1` 能力。Worker 发现派发方没有声明时不提交这两种命令：Workflow Task 以 `workflow_panic` 失败，原因写明需要升级全部 Server 副本，Run 显示 Blocked，Server 升级后按退避自动继续。这个检查只看派发这个 Workflow Task 的副本：新副本派发、旧副本处理完成请求时，旧副本不认识这两种命令，提交时把它们丢弃，不写 Initiated 事件，调用方的 `Get` 一直等不到结果。所以第 1 步的顺序是必需的，能力检查不能代替它。
3. 滚动期间旧副本的到期扫描器不认识新的投递意图种类（`external_signal`、`external_update`），把它们推后，由新副本执行。
4. 不使用这两个 API 的 Program 内容与 hash 不变。

## 实现

- 命令 `SignalExternalWorkflow`、`UpdateWithStartWorkflow` 落成调用方 History 的 `SignalExternalWorkflowInitiated`、`ExternalWorkflowUpdateInitiated`；同一事务写一行投递意图（`tenuto_run_tasks`，种类 `external_signal` / `external_update`）。
- 提交后 Server 在后台执行意图：Signal 走与客户端 `SignalWorkflow` 相同的路径；Update 走客户端 Update-With-Start 的路径，等到 Accepted 后在本进程等待完成。没有完成的意图由到期扫描器重试，Update 每分钟检查一次，Server 重启后由它恢复等待。
- 调用方的 execution state 记下目标 Run（这次操作的等待项上，与子 Workflow 记子 Run 相同）。快路径、到期扫描器与其他副本可能同时执行同一次操作，记下目标 Run 是按执行者读到的旧值比较后再写，后到的执行者改认先记下的 Run。
- Signal 在投递前记下解析到的 Run，只投给记下的 Run。重试时先解析目标，再查记下的 Run 是否已按 RequestID 记下这次 Signal，已记下就按已投递写回，不会因为它之后结束报 `ExternalWorkflowClosed`，也不会再投给接续 Run。记下的 Run 在投递之前结束、且没有记下这次 Signal 时：`runID` 为空的 Signal 重新解析 current Run、改记这个 Run 并投给它，没有运行中的 Run 时结果为 `ExternalWorkflowClosed`；指定了 `runID` 的 Signal 结果为 `ExternalWorkflowClosed`。写回失败之前在调用方 execution state 的锁内核对记下的 Run 仍是执行者读到的那个，已被其他执行者改记时先在新记下的 Run 上查是否已投递。同一次 `SignalExternalWorkflow` 在目标各 Run 上合计只写一条 `WorkflowSignaled`，结果里的 Run ID 是实际收到它的 Run。
- Update：目标 Run 接受 Update 的事务同时在 `tenuto_external_update_runs` 插入一行（主键是这次操作的 RequestID，值是接受它的 Run）。执行者在 Update-With-Start 之前按主键点读这一行，有记录就在记录的 Run 上取结果；接受时撞上主键（另一个执行者已让别的 Run 接受）则整个事务回滚，改在记录的 Run 上取结果。所以除下面列出的例外，同一次调用至多被一个 Run 接受、Handler 至多执行一次，与执行者是否崩溃、停顿或并发无关，不依赖时钟。被接受之后只在那个 Run 上等结果；那个 Run 结束而 Update 没有完成时结果是 `AcceptedUpdateCompletedWorkflow`，Handler 不会在同一 Workflow ID 的新 Run 上再执行一次。
- `tenuto_external_update_runs` 的行随接受它的 Run 在保留期（`WORKFLOW_RETENTION`）删除时一起删除。
- 例外，以下两种情况重试会在新的 current Run 上再执行一次 Handler：
  - v1.2.2 之前的 Server 接受、调用方也没有记下目标 Run 的操作（v1.2.0 留下的操作，v1.2.1 上接受后进程退出或记下 Run 的事务出错）：表里没有它们的记录；
  - 接受它的 Run 结束并过了保留期、整棵 History 已被回收，而调用方一直没有记下目标 Run（记下 Run 的事务持续失败至少一个保留期）：记录随那个 Run 一起删除。
- 结果写成 `ExternalWorkflowSignaled`、`SignalExternalWorkflowFailed` 或 `ExternalWorkflowUpdateCompleted`，按 Initiated 事件 ID 去重，并调度调用方的 Workflow Task。
