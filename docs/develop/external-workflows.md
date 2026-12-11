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
if workflow.IsApplicationError(err, workflow.ErrorTypeExternalWorkflowNotFound) {
    // 目标不存在
}
```

签名：`SignalExternalWorkflow(ctx workflow.Context, workflowID, runID, signalName string, arg any) ExternalWorkflowFuture`。

- `runID` 为空时发给目标 Workflow ID 的 current Run；给出时固定发给这个 Run。
- `arg` 按 JSON tag 编码成 JSON 对象，可以为 `nil`。目标用 `workflow.WaitSignal(ctx, signalName)` 接收。
- `Get(ctx, nil)` 在 Signal 写进目标 History 后返回 `nil`。同一次调用最多投递一次：Server 用调用方 Run 与调用位置生成 Signal 的 request ID，重复投递只记一条 `WorkflowSignaled`。
- 失败时 `Get` 返回不可重试的应用错误，用 `workflow.IsApplicationError(err, <常量>)` 判断，`Type` 取下表的值：

| 常量（`Type`） | 情况 |
| --- | --- |
| `workflow.ErrorTypeExternalWorkflowNotFound`（`ExternalWorkflowNotFound`） | Workflow ID 没有 Run，或给出的 Run ID 不存在 |
| `workflow.ErrorTypeExternalWorkflowClosed`（`ExternalWorkflowClosed`） | 目标 Run 已结束 |
| `workflow.ErrorTypeExternalWorkflowRequestRejected`（`ExternalWorkflowRequestRejected`） | 目标拒绝请求，例如载荷超过上限 |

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
| `WorkflowIDConflictPolicy` | 目前只有一个取值 `workflow.WorkflowIDConflictPolicyUseExisting`（缺省）：已有运行中的 Run 时复用它，没有时启动新 Run。这个选项为以后的策略预留，其他取值让 Workflow Task 以 `bad_external_workflow_attributes` 失败 |
| `UpdateID` | Update 的幂等键。缺省由 Server 按调用方 Run 与调用位置生成，每个调用方各执行一次 Update。去重范围是目标的一个 Run（同客户端 Update）：多个调用方给同一个 `UpdateID`、落到同一个 Run 时目标只执行一次，大家拿同一个结果；落到不同的 Run（中间 Continue-As-New、上一个 Run 结束后启动新 Run）时在新 Run 上再执行一次。同一次调用无论 Server 重试多少次只被一个 Run 接受，见[送达保证与例外](#送达保证与例外) |

`args` 按 Update Handler 的参数依次编码，规则与客户端 `UpdateWorkflow` 的 `Args` 相同。没有 `TaskQueue` 选项：Tenuto 按 Workflow Type 投递 Workflow Task。

`Get(ctx, &out)` 等 Update 完成，结果按 `out` 的 JSON tag 解码；`out` 是结构体指针或 `*map[string]any`，也可以为 `nil`。Handler 的结果可以是任意 JSON 值：`Get(ctx, nil)` 忽略结果；结果是标量或切片时不能解码进结构体或 map，`Get(ctx, &out)` 返回 `DataConversionError`，这类结果用 `Get(ctx, nil)` 等完成，或让 Handler 返回结构体。Handler 可以长时间阻塞（`Await`、Activity、Timer），调用方的 Run 一直等待，期间不占 Worker。

`Get` 返回的错误：

| 情况 | 错误（`Type`） |
| --- | --- |
| Handler 返回错误 | Handler 的错误，`Type` 与 details 原样保留 |
| Handler 完成前目标 Run 已结束（返回、失败、Continue-As-New、终止） | `workflow.ErrorTypeAcceptedUpdateCompletedWorkflow`（`AcceptedUpdateCompletedWorkflow`） |
| 目标没有同名 Handler | `workflow.ErrorTypeUnknownUpdate`（`UnknownUpdate`） |
| Validator 拒绝、目标类型不符、`WorkflowType` 没有登记、参数或输入不合法 | `workflow.ErrorTypeExternalWorkflowRequestRejected`（`ExternalWorkflowRequestRejected`） |

结果来自接受这个 Update 的 Run，`ExternalWorkflowUpdateCompleted` 的 `runId` 是这个 Run。目标被 Reset 时结果可能来自 Reset 出的新 Run，规则见[送达保证与例外](#送达保证与例外)。

## 重放

重放按调用位置（Server 生成的调用序号）与 Signal 名或 Update 名匹配 History 里的 Initiated 事件，不比较目标 Workflow ID、Run ID 与参数，与子 Workflow 只比较调用位置与类型相同。修改目标或参数的代码对已经发出的操作不生效，已发出的操作保持原来的目标。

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
- 调用方 Run 在操作完成前结束（返回、失败、Continue-As-New、终止）时，Server 不再执行这次操作：尚未投递的 Signal 不再投递，尚未被接受的 Update 不再发出（包括调用方在发出命令的同一个 Workflow Task 里结束，此时 Update 不会到达目标），已接受的 Update 在目标上照常执行、结果不再写回。需要确认送达或执行时先 `Get` 再返回。
- 调用方 Reset 的重置点上有尚未完成的外部操作时 Reset 被拒绝（`cannot reset: pending external workflow signals or updates exist at reset point`），选择操作完成之后的重置点。

## 共享资源实体模式

一个长期运行的实体 Workflow 串行管理一份资源，多个 Workflow 经 Update 等它的结果，另一个 Workflow 经 Signal 推进它。完整可运行示例在 `docs/examples/shared-entity`：

- `entity`（`slots.entity`）：Update `wait-result` 的 Handler `Await` 到收到 Signal `finish`，返回结果；所有等待中的 Handler 返回后实体结束。
- `waiter`（`slots.waiter`）：`UpdateWithStartWorkflow(..., "wait-result")`。第一个 waiter 启动实体，之后的 waiter 复用运行中的实体。
- `releaser`（`slots.releaser`）：`SignalExternalWorkflow(ctx, entityID, "", "finish", ...)`。

实体结束后到达的 Update-With-Start 会启动一个新的实体 Run。需要「结束后不再接受」时让实体保持运行，或在 Handler 里按状态返回业务错误。

实体与调用方的约定：

- **实体先处理完 Handler 再结束**。返回或 Continue-As-New 之前 `Await` 到没有进行中的 Handler（示例里的 `pending == 0`）。已接受、Handler 没有完成的 Update 随 Run 结束以 `AcceptedUpdateCompletedWorkflow` 失败。
- **优先让实体在空闲时结束**（idle-then-end）：没有进行中的 Handler、也没有要等的事时再返回。实体决定结束的这个 Workflow Task 进行期间到达的 Update 让这次结束作废（`unhandled_events`），重做的 Workflow Task 看得到它，Handler 照常执行，不会丢失。
- **同时等待的调用方数没有固定上限**：每个等待中的 Handler 是一条挂起的协程，调用深度（128）按协程分别计，几百个 Handler 同时 `Await` 不会让实体的 Workflow Task 失败。每个被接受的 Update 在实体的 History 里写一条 `WorkflowUpdateAccepted` 与一条 `WorkflowUpdateCompleted`，实体长期运行时按 History 大小 Continue-As-New（先 `Await` 到没有进行中的 Handler）；有协程取得进展时所有等待中的 `Await` 条件重新求值，计入每个 Workflow Task 100 万条语句的执行预算。
- **调用方处理 `AcceptedUpdateCompletedWorkflow`**：实体在 Handler 完成前结束（例如被终止、失败、在 Handler 完成前 Continue-As-New）时，调用方得到这个错误。再调用一次 `UpdateWithStartWorkflow` 会在当前运行或新启动的实体 Run 上再执行一次 Handler，所以 Handler 必须幂等（按业务键判断是否已经处理过）。示例 `waiter` 重试有限次数：

```go
var err error
for attempt := 1; attempt <= 3; attempt++ {
    err = workflow.UpdateWithStartWorkflow(ctx, opts, "wait-result").Get(ctx, &got)
    entityClosed := workflow.IsApplicationError(err, workflow.ErrorTypeAcceptedUpdateCompletedWorkflow)
    if !entityClosed {
        break // 成功或其他错误
    }
    // 实体在 Handler 完成前结束：下一轮在新的实体 Run 上再执行一次 Handler
}
if err != nil {
    return Output{}, err
}
```

## 与 Temporal 的差异

- Temporal 的 Workflow 只能 `SignalExternalWorkflow` 与 `RequestCancelExternalWorkflow`，不能从 Workflow 里发送 Update；跨 Workflow 的请求与响应用 Nexus 或 Activity 调客户端。Tenuto 的 `UpdateWithStartWorkflow` 是扩展：结果作为调用方的持久事件写回，不经过 Activity。
- Temporal 的 `SignalExternalWorkflow` 有 `childWorkflowOnly` 选项，Tenuto 没有。
- Tenuto 没有 `RequestCancelExternalWorkflow`；需要取消时向目标发 Signal，由目标自己处理。

## 版本与载荷检查

`UpdateWithStartWorkflow` 的结果按 Update 名记为载荷位置 `result of external update "<name>"`，`auto_upgrade` 换版前与 Activity 结果一样检查 History 里已有的结果能否被新类型读回，见[换版前的载荷检查](/develop/versioning)。Update 名不是常量时，这个解码处记为无法确定。

不生成强类型桥：Update 的参数与结果类型由目标 Workflow 的 Handler 决定，生成器在调用方的包里看不到目标的 Handler 注册，`Get(ctx, &out)` 直接解码进结构体。

## 混跑与发布顺序

1. **全部** Server 副本升级到 v1.2.0 及以上之后，才发布使用这两个 API 的 Workflow 代码。没有 schema 迁移。
2. Server 在派发 Workflow Task 时声明 `external-workflow-v1` 能力。Worker 发现派发方没有声明时不提交这两种命令：Workflow Task 以 `workflow_panic` 失败，原因写明需要升级全部 Server 副本，Run 显示 Blocked，Server 升级后按退避自动继续。这个检查只看派发这个 Workflow Task 的副本：新副本派发、v1.2.0 之前的旧副本处理完成请求时，旧副本不认识这两种命令：提交整个回滚（同批命令都不落库），Workflow Task 保持 started，直到 Workflow Task 超时后重做；不记录失败原因，Run 不显示 Blocked。命令不会丢失，重做的 Workflow Task 由新副本提交时成功，但每次落到旧副本都要等一个 Workflow Task 超时。所以先完成第 1 步，能力检查不能代替它。v1.2.3 起 Server 以 `bad_command_type` 明确拒绝不认识的命令类型（Run 显示 Blocked，按退避重试），以后新增的命令落到 v1.2.3 及以上的旧副本时失败可见、不用等超时。
3. 滚动期间旧副本的到期扫描器不认识新的投递意图种类（`external_signal`、`external_update`），把它们推后，由新副本执行。
4. 不使用这两个 API 的 Program 内容与 hash 不变。

## 送达保证与例外

- 结果写成调用方的 `ExternalWorkflowSignaled`、`SignalExternalWorkflowFailed` 或 `ExternalWorkflowUpdateCompleted`，每次调用一条，之后调度调用方的 Workflow Task。Server 在后台执行操作，重启后由到期扫描器恢复；同一次操作可能被多个 Server 副本同时执行，以下保证与此无关。
- Signal：同一次 `SignalExternalWorkflow` 在目标的各 Run 上合计只写一条 `WorkflowSignaled`，结果里的 Run ID 是实际收到它的 Run。已写进的 Signal 在目标之后结束时仍按已投递返回，不再投给接续 Run。解析到的 Run 在投递之前结束、且没有收到这个 Signal 时：`runID` 为空的 Signal 改投 current Run，没有运行中的 Run 时为 `ExternalWorkflowClosed`（按 Workflow ID 解析读到的 Run 已结束时重新解析，同一个已结束的 Run 连续两次是 current 才判定已结束，v1.2.4 起；目标正在关闭时稍等后重新解析）；指定了 `runID` 的 Signal 为 `ExternalWorkflowClosed`。
- 结果只决定一次（v1.2.6 起）：调用方收到的结果与目标一致。结果是失败时目标没有收到这个 Signal、没有接受这个 Update；目标收到了 Signal 或接受了 Update 时，调用方不会收到请求失败。结果在写回它的事务里决定，调用方的 Workflow Task 正在处理、结果要等它完成才写进 History 时也一样。
- Update：同一次调用至多被一个 Run 接受，Handler 至多执行一次，不依赖时钟。被接受之后结果只来自接受它的 Run：这个 Run 结束而 Update 没有完成时结果是 `AcceptedUpdateCompletedWorkflow`，Handler 不会在同一 Workflow ID 的新 Run 上再执行。
- 例外：
  - 目标被 Reset：已接受的 Update 随 Reset 进入新 Run 时（在保留的 History 里，或作为重置点之后的外部输入重新应用；`ReapplyExcludeTypes` 排除 `update` 只影响重置点之后接受的 Update），Handler 在新 Run 上执行，调用方得到新 Run 的结果。调用方只跟随同一次接受（v1.2.4 起）：绑定的 Run 被 Reset 终止时，调用方取这个 Run 的 `WorkflowTerminated.resetRunId`（取代它的新 Run）走一步，新 Run 上这个 Update ID 的 `WorkflowUpdateAccepted` 与绑定 Run 上的那条带同一个非空 `requestId`（外部操作的 request ID，Reset 原样复制这条事件）时改绑到新 Run、在它上面取结果；新 Run 又被 Reset 时同样再走一步。其余情况调用方得到绑定 Run 的 `AcceptedUpdateCompletedWorkflow`，不会拿到另一次接受的结果：绑定的 Run 不是被 Reset 终止的（完成、失败、Continue-As-New、用户终止——reason 写成 `reset` 也一样——或结束之后才被 Reset）；Reset 没有把这次接受带进新 Run（重置点在接受之前且排除 `update`，或新 Run 从不含这次接受的 base 分叉），之后在新 Run 上用同一个 Update ID 接受的请求不算；接受事件没有 `requestId`（调用方用同一个 Update ID 加入了客户端 Update 的接受，或接受写于 v1.2.4 之前）。多个调用方用同一个 Update ID 加入另一个外部调用方的接受时，随这次接受一起跟随。已投递的 Signal 在新 Run 上再写一次（同一个 request ID），调用方的结果仍是第一次投递；这是操作者发起的重放，不是重复投递，`ReapplyExcludeTypes` 可以排除重置点之后的 Signal。
  - v1.2.6 之前的 Server 写回的失败：调用方的 Workflow Task 正在处理时写回、尚未写进 History 的失败，之后目标有了运行中的 Run（或目标类型登记）时，另一个执行者仍可能投递 Signal、让目标接受 Update；Update 的请求失败也可能写在一次已有的接受之后。混跑期间由 v1.2.5 副本写回的结果同样如此，见[升级说明](/operations/upgrades#v1-2-6-外部-workflow-操作的结果只决定一次-无迁移)。
  - v1.2.2 之前的 Server 接受、调用方也没有记下目标 Run 的 Update（v1.2.0 留下的操作，v1.2.1 上接受后进程退出或记下 Run 的事务出错）：接受它的 Run 结束后，重试会在新的 current Run 上再执行一次 Handler。
  - 接受它的 Run 结束并过了保留期（`WORKFLOW_RETENTION`）被回收，而调用方一直没有记下目标 Run（记下 Run 的事务持续失败至少一个保留期）：重试会在新的 current Run 上再执行一次 Handler。
