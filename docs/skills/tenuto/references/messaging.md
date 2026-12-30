# Signal、Query、Update

| 需求 | 使用 | History |
| --- | --- | --- |
| 通知 Workflow 一个外部事实，调用方不等结果 | Signal | 写入 `WorkflowSignaled` |
| 读取 Workflow 当前状态，不改变它 | Query | 不写入 |
| 修改状态并同步取得结果或业务错误 | Update | `WorkflowUpdateAccepted` + `WorkflowUpdateCompleted` |
| Run 不存在时先启动再投递 | Signal-With-Start、Update-With-Start | 同上 |
| 从一个 Workflow 向另一个 Workflow 发 Signal、执行 Update-With-Start 并持久等结果 | `workflow.SignalExternalWorkflow`、`workflow.UpdateWithStartWorkflow` | 调用方：Initiated + 结果事件；目标：同上 |

注册顺序：在 Workflow 函数开头、第一次阻塞之前注册全部 Query 与 Update Handler，然后才开始调度 Activity 或等待。调用端 API 的完整签名见 `client-api.md`。

## Signal

### 接收

```go
// func WaitSignal(ctx Context, name string) SignalFuture
var decision map[string]any
if err := workflow.WaitSignal(ctx, "approval-result").Get(ctx, &decision); err != nil {
    return err
}
```

- `Get` 的目标是 `*map[string]any`，内容是调用端发送的 JSON object。
- Signal 可以先于等待点到达：它保存在 History 里，Workflow 走到 `WaitSignal` 时立即取得。
- 同名 Signal 是队列（同 Temporal Signal Channel）：`SignalFuture` 第一次被消费（`Get` 返回或 Selector 回调执行）时取走下一条未消费的同名 Signal，之后 `Get` 返回同一条；`WaitSignal` 调用本身与没被选中的 Future 都不占 Signal。多个同名 Future 按消费先后分配。Selector 只在 Future 此刻能取走一条 Signal 时选中它：两个同名 Future 只到一条 Signal 时只选中一个，另一个的 `Select` 等下一条。Selector 循环里每轮内联 `WaitSignal` 不会漏 Signal。Query handler 里让还没取到 Signal 的 `SignalFuture` 取 Signal（`Get` 或 `Select`）被拒：`query handler must not consume a Signal`。
- `map[string]any` 的元素是 `any`，在 Workflow 里直接与字面量比较恒为 `false`；需要按 Signal 内容分支时把 map 交给 Activity 处理并返回 struct。

循环接收（长期接收的 Workflow 用 Continue-As-New 控制 History 长度）：

```go
for i := 0; i < in.ExpectedApprovals; i++ {
    var approval map[string]any
    if err := workflow.WaitSignal(ctx, "approval").Get(ctx, &approval); err != nil {
        return Output{}, err
    }
}
```

等待最先到达的一个：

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

在协程里接收，主协程用 `Await` 等它修改的状态：

```go
stopped := false
workflow.Go(ctx, func(ctx workflow.Context) {
    var stop map[string]any
    _ = workflow.WaitSignal(ctx, "stop").Get(ctx, &stop)
    stopped = true
})
```

### 发送

```go
err := c.SignalWorkflow(ctx, workflowID, runID, "approval-result",
    map[string]any{"message_id": messageID, "approved": true})

run, err := c.SignalWithStartWorkflow(ctx, workflowID, "approval-requested",
    map[string]any{"message_id": requestID},    // Signal 参数
    client.StartWorkflowOptions{},
    "approval-flow",                            // Workflow Type
    map[string]any{"order_id": orderID})        // 启动输入
```

`c` 是 `sdk/client` 的 Client（`client.Dial`），Namespace 取自它。

- `runID` 为空时按 Namespace + Workflow ID 解析 current Run。Signal 参数是 JSON object，可以为 nil。
- 交付是业务层 at-least-once：调用超时可能发生在事件已提交之后，重试形成第二条 Signal。payload 带稳定的 `message_id`，由处理它的 Activity 去重。
- 目标 Run 已终态时返回 `client.ErrInvalidArgument`；Workflow 不再等待该名称时 Signal 留在 History 无人消费。
- 幂等 Signal（MQ 消费者）：`c.SignalWorkflowWithOptions(ctx, client.SignalWorkflowOptions{WorkflowID, RunID, SignalName, Arg, RequestID})`、`c.SignalWithStartWorkflowWithOptions(ctx, client.SignalWithStartWorkflowOptions{WorkflowID, SignalName, SignalArg, StartWorkflowOptions, WorkflowType, WorkflowArgs, RequestID})`。`RequestID` 给稳定的业务键（消息 ID），至多 128 字节合法 UTF-8（Server 只查长度，SDK 另拒非法 UTF-8），为空时 SDK 生成。去重范围是一个 Run（含 WFT 缓冲区），重复调用返回成功；不跨 Continue-As-New / 重试 / Reset（新 Run 上会再记一条，要恰好一次就把已处理 ID 带进 CAN 输入）；Run 已结束时先报 `ErrInvalidArgument`，不判重。SignalWithStart 的 `RequestID` 同时是启动幂等键，current Run（含已结束）或链首记过就返回那个 Run。
- `SignalWithStartWorkflow`：该 Workflow ID 存在运行中的 Run 时向它写 Signal；没有 Run 或 current Run 已结束时按 Workflow Type 启动新 Run，启动与 Signal 在一个事务里提交。`workflowID` 留空时 SDK 生成，等同于每次都启动新 Run。SDK 以同一个 request ID 重发时，current Run（含已结束）或它的链首（continue-as-new、失败重试）记过这条 Signal 就返回第一次的 Run 与事件 ID，不启动第二个 Run（同 Temporal）。
- 重试 Run 在 Workflow 重试的退避期内收到 Signal：写入 History，不提前开始，退避到期一并处理；SignalWithStart、取消请求与 Update 让它立即开始（同 Temporal 默认行为）。

## 从 Workflow 调用另一个 Workflow

同一 Namespace。两个调用都是持久命令：发起写 `SignalExternalWorkflowInitiated` / `ExternalWorkflowUpdateInitiated`，结果写 `ExternalWorkflowSignaled` / `SignalExternalWorkflowFailed` / `ExternalWorkflowUpdateCompleted`，重放从 History 读回，Server 重启、换 Worker 后照样送达。来源：`docs/examples/shared-entity`。

```go
// func SignalExternalWorkflow(ctx Context, workflowID, runID, signalName string, arg any) ExternalWorkflowFuture
err := workflow.SignalExternalWorkflow(ctx, entityID, "", "finish", entity.FinishSignal{Result: "granted"}).Get(ctx, nil)

// func UpdateWithStartWorkflow(ctx Context, opts UpdateWithStartWorkflowOptions, updateName string, args ...any) ExternalWorkflowFuture
var got entity.WaitResult
err = workflow.UpdateWithStartWorkflow(ctx, workflow.UpdateWithStartWorkflowOptions{
    WorkflowID: entityID, WorkflowType: "slots.entity", Input: entity.Input{ID: entityID},
}, "wait-result").Get(ctx, &got)
```

- Signal：`runID` 为空发给 current Run。`Get` 在 Signal 写进目标 History 后返回 nil；同一次调用在目标各 Run 上合计只写一条 `WorkflowSignaled`，结果里的 Run ID 是实际收到它的 Run；已写进的 Signal 在目标之后结束或换 Run 时仍按已投递返回，不再投给接续 Run。解析到的 Run 在投递之前结束：`runID` 为空时改投 current Run（没有运行中的 Run 为 `ExternalWorkflowClosed`；读到的 Run 已结束时重新解析，同一个已结束的 Run 连续两次是 current 才判定已结束，v1.2.4 起；目标正在关闭时稍等后重新解析），指定 `runID` 时为 `ExternalWorkflowClosed`。结果与目标一致（v1.2.6 起）：调用方得到失败时目标没有收到这个 Signal，含调用方 Workflow Task 处理期间写回的失败；v1.2.5 及更早（含混跑期间 v1.2.5 副本写回的结果）在这种情况下可能报失败而目标已收到。失败是不可重试的应用错误，用 `workflow.IsApplicationError(err, workflow.ErrorTypeExternalWorkflowNotFound)` 判断：`ErrorTypeExternalWorkflowNotFound`（没有 Run）、`ErrorTypeExternalWorkflowClosed`（目标已结束）、`ErrorTypeExternalWorkflowRequestRejected`。
- Update-With-Start：语义同客户端 Update-With-Start。`WorkflowIDConflictPolicy` 目前只有 `UseExisting`（缺省，选项为以后的策略预留）：有运行中的 Run 时复用，否则用 `Input` 启动新 Run。没有 `TaskQueue`（按 Workflow Type 投递）。`UpdateID` 缺省按调用方 Run + 调用位置生成，每个调用方各执行一次；`UpdateID` 的去重范围是目标的一个 Run：多个调用方给同一个 `UpdateID`、落到同一个 Run 时只执行一次、拿同一个结果，落到不同的 Run 时再执行一次。`Get(ctx, &out)` 等 Update 完成，按 JSON tag 解码；Handler 结果可以是任意 JSON，`Get(ctx, nil)` 忽略它，标量或切片结果解码进结构体或 map 时返回 `DataConversionError`。Handler 可以长时间阻塞。同一次调用至多被一个 Run 接受、Handler 至多执行一次（与 Server 崩溃、并发执行、时钟无关）；调用方得到请求失败时目标没有接受这个 Update，目标接受了就不会得到请求失败（v1.2.6 起），结果来自接受它的 Run，那个 Run 先结束就是 `AcceptedUpdateCompletedWorkflow`，不会在新 Run 上再执行。例外：目标被 Reset 时 Update 随 Reset 进入新 Run（重置点在接受之前且排除 `update` 时不进入），Handler 在新 Run 上执行，调用方得到新 Run 的结果。调用方只跟随同一次接受（v1.2.4 起）：绑定的 Run 被 Reset 终止时，调用方取这个 Run 的 `WorkflowTerminated.resetRunId`（取代它的新 Run）走一步，新 Run 上这个 Update ID 的 `WorkflowUpdateAccepted` 与绑定 Run 上的那条带同一个非空 `requestId`（外部操作的 request ID，Reset 原样复制这条事件）时改绑到新 Run、在它上面取结果；新 Run 又被 Reset 时同样再走一步。其余情况调用方得到绑定 Run 的 `AcceptedUpdateCompletedWorkflow`，不会拿到另一次接受的结果：绑定的 Run 不是被 Reset 终止的（完成、失败、Continue-As-New、用户终止——reason 写成 `reset` 也一样——或结束之后才被 Reset）；Reset 没有把这次接受带进新 Run（重置点在接受之前且排除 `update`，或新 Run 从不含这次接受的 base 分叉），之后在新 Run 上用同一个 Update ID 接受的请求不算；接受事件没有 `requestId`（调用方用同一个 Update ID 加入了客户端 Update 的接受，或接受写于 v1.2.4 之前）。多个调用方用同一个 Update ID 加入另一个外部调用方的接受时，随这次接受一起跟随。v1.2.2 之前的 Server 接受、调用方又没记下目标 Run 的操作，以及接受它的 Run 已被保留期回收、调用方仍没记下目标 Run 的操作，重试会在新的 current Run 上再执行一次。错误常量（`sdk/workflow`）：Handler 的错误原样返回；目标先结束为 `ErrorTypeAcceptedUpdateCompletedWorkflow`；没有 Handler 为 `ErrorTypeUnknownUpdate`；validator 拒绝、类型不符、类型未登记为 `ErrorTypeExternalWorkflowRequestRejected`。
- 并发：可在 `workflow.Go` 里调用，Selector 用 `AddExternalFuture(ctx, f, func(f workflow.ExternalWorkflowFuture))`。
- 取消：调用方 `ctx` 取消时 `Get` 返回取消错误，调用方停止等待；目标不受影响（Signal 已送达就留着，Update 继续执行），调用方 Run 仍在运行时结果事件照常写回，Workflow 不再读取。调用方 Run 先结束时 Server 不再执行这次操作：未投递的 Signal 不再投递，未被接受的 Update 不再发出（含在发出命令的同一个 WFT 里结束），已接受的 Update 照常执行、结果不写回；需要确认送达或执行就先 `Get` 再返回。调用方 Reset 到外部操作尚未完成的位置被拒绝。目标被 Reset 时已投递的 Signal 随 Reset 在新 Run 上再写一次（操作者发起的重放，调用方结果不变，`ReapplyExcludeTypes` 可排除重置点之后的 Signal）。
- 重放按调用位置与 Signal / Update 名匹配 Initiated 事件，不比较目标 Workflow ID 与参数（同子 Workflow）：改了目标的代码对已发出的操作不生效。
- 共享资源实体：实体返回或 Continue-As-New 之前 `Await` 到没有进行中的 Handler（`pending == 0`），优先在空闲时结束（结束决策期间到达的 Update 让这次结束以 `unhandled_events` 作废，不会丢）；调用方遇到 `ErrorTypeAcceptedUpdateCompletedWorkflow` 时再调用一次 `UpdateWithStartWorkflow`，Handler 会在新 Run 上再执行，必须幂等。见 `docs/examples/shared-entity/waiter`。同时等待的 Handler 数没有固定上限（调用深度按协程分别计）；每个 Update 在实体 History 里写 Accepted 与 Completed 两条，长期运行的实体按 History 大小 Continue-As-New。
- 与 Temporal 不同：Temporal 不允许从 Workflow 发 Update（用 Nexus），`UpdateWithStartWorkflow` 是 Tenuto 扩展；没有 `RequestCancelExternalWorkflow` 与 `childWorkflowOnly`。
- 不生成强类型桥（调用方看不到目标的 Handler），直接 `Get` 进结构体。结果按 Update 名参与换版前的载荷检查（`result of external update "<name>"`）。
- 发布顺序：**全部** Server 升到 v1.2.0（无迁移）之后才发布用这两个 API 的代码。Worker 发现派发 Workflow Task 的 Server 没有声明 `external-workflow-v1` 时以 `workflow_panic` 失败（原因写明升级 Server），Run Blocked，升级后自动继续；但完成请求落到 v1.2.0 之前的旧副本时提交整个回滚、不记录原因，Workflow Task 等超时后重做，Run 不显示 Blocked（命令不丢，每次落到旧副本都多等一个超时），能力检查不能代替升级顺序。v1.2.3 起 Server 以 `bad_command_type` 明确拒绝不认识的命令类型（Run Blocked、退避重试）。命令属性不合法（目标或名字为空、超长、冲突策略不支持）时 Workflow Task 以 `bad_external_workflow_attributes` 失败。v1.2.1 起标量或数组结果的 `Get(ctx, nil)` 返回 nil（v1.2.0 返回错误），按那个错误分支过的 v1.2.0 Run 重放可能 non-determinism；v1.2.2 有迁移 `0008_external_update_runs`：先 `tenuto-server migrate` 再滚动替换副本，上述去重保证在全部副本升到 v1.2.2 之后成立；v1.2.3 无迁移，`ErrorType*` 常量需要 v1.2.3 的 SDK 编译，生成器把它们折叠成字符串，Program 在旧 Worker 上照常运行。见 `docs/operations/upgrades.md`「v1.2.1」「v1.2.2」「v1.2.3」。

## Query

### 注册

```go
// func SetQueryHandler(ctx Context, name string, handler func(ctx Context, input map[string]any) map[string]any) error
err := workflow.SetQueryHandler(ctx, "progress",
    func(ctx workflow.Context, _ map[string]any) map[string]any {
        return map[string]any{
            "stage":     stage,
            "processed": processed,
            "total":     total,
        }
    },
)
if err != nil {
    return err
}
```

- Handler 签名固定，写成内联闭包；名称非空；同名重复注册时后一次覆盖前一次。
- Handler 只读 Workflow 内存变量与闭包捕获；它产生的命令被丢弃。
- 业务拒绝：返回 `map[string]any{"__query_error": "progress is private"}`，调用端得到 `*client.QueryFailedError`（`Message` 是拒绝原因）。
- 内置 Query `__stack_trace` 不需要注册，由 Server 直接回答，返回 Run 的逻辑进度：`steps`（每个 Activity 的 `activity_id`、`activity_type`、状态）、`waiting`（当前等待点的类型、`activity_id`、`child_id`、`activity_type`、`timer_id`）和 `summary`；粒度为 Activity，不区分协程。

### 调用

```go
value, err := c.QueryWorkflow(ctx, workflowID, runID, "progress")
var rejected *client.QueryFailedError
if errors.As(err, &rejected) {
    return fmt.Errorf("query rejected: %s", rejected.Message)
}
if err != nil {
    return err
}
var progress map[string]any
err = value.Get(&progress)
```

| 场景 | 结果 |
| --- | --- |
| 名称未注册 | `*client.QueryFailedError`，`Message` 含 `unknown queryType` |
| 首个 Workflow Task 尚未完成 | `*client.QueryFailedError`，`workflow has not completed its first workflow task yet; query handlers are not registered`；稍后重试 |
| 重放遇到确定性失配 | `*client.QueryFailedError`，`Message` 含重放失败原因 |
| Run 已终态 | 重放终态 History 后执行 Handler |

Query 读到的是最后一个已完成 Workflow Task 之后的状态；它没有看到的 Signal、Activity 结果（完成之后或执行期间到达的）在下一个 Workflow Task 完成后才体现。Query 只读 History：Workflow Task 执行期间到达的 Signal、Update 在缓冲区里，这个 WFT 关闭前连 `signals` / `updates` 列表里也没有；这期间 Signal 应答 `event_id`、停在 Accepted 阶段的 Update 应答 `accepted_event_id` 为 0（等 Completed 的应答带真实 ID）。Server 为每个 Query 读一次 History 并在进程内重放，同时重放的 Query 数受 `WORKFLOW_QUERY_CONCURRENCY`（默认 8）限制，超出的立即应答 503 与 `Retry-After`，SDK 退避重发。

## Update

### Handler

```go
type ChangeLimitResult struct {
    Previous int64 `json:"previous"`
    Current  int64 `json:"current"`
}

// func SetUpdateHandler(ctx Context, updateName string, handler any) error
err := workflow.SetUpdateHandler(ctx, "change-limit",
    func(ctx workflow.Context, next int64) (ChangeLimitResult, error) {
        if next <= 0 {
            return ChangeLimitResult{}, workflow.NewApplicationError(
                "limit must be positive", "InvalidLimit", next,
            )
        }
        previous := limit
        limit = next
        return ChangeLimitResult{Previous: previous, Current: limit}, nil
    },
)
if err != nil {
    return err
}
```

- 签名：`func(workflow.Context, ...Args) error` 或 `func(workflow.Context, ...Args) (Result, error)`。内联函数，业务参数个数固定（不支持 `...T`）。
- 参数与 `Result` 用 struct、标量、切片或 map，嵌套深度不限。
- Handler 属于 Workflow 代码，遵守全部确定性规则；可以用 `Await`、桥、Activity Future、Timer、Channel、Selector、`workflow.Go`。
- Handler 在 `update:<UpdateID>` 协程里执行。调度同 Temporal Go SDK 的 `SDKPriorityUpdateHandling`：同一个 Workflow Task 里到达的 Update，Handler 先于主流程与 `workflow.Go` 协程运行（到第一个阻塞点）；多个 Update 按 Accepted 事件顺序执行；Signal 没有 Handler 协程，同批 Signal 由等待它的协程之后取走。冷重放、sticky 与 Query 顺序相同。
- 主流程返回或 Continue-As-New 时执行中的 Handler 被放弃，调用端得到 `AcceptedUpdateCompletedWorkflow`。结束之前（包括以错误结束）先等：`workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) })`，不要自己计数。已登记、还没开始运行的 Handler 也算未返回；它与返回之间还有阻塞步骤时，返回之前再等一次。在 Update Handler 里它恒为 `false`，生成器报错。
- Handler 的 `ctx` 不带主流程 `WithActivityOptions` 设置的选项，Handler 里发起 Activity 时在 Handler 内设置。
- Update 到达时 Handler 未注册：排队，主流程在同一个 Workflow Task 里注册后先运行到自己的第一个阻塞点，排队的 Handler 随后运行；这个 Workflow Task 结束仍未注册则以 `UnknownUpdate` 失败。
- Run 启动时就已到达的 Update（`UpdateWithStart`）：主流程在第一个 Workflow Task 里不阻塞就会返回或 Continue-As-New 时，Handler 先运行到第一个阻塞点，主流程再继续（v1.2.8 起，History 记一条 `UpdatesFirst` Marker）。用 `AllHandlersFinished` 等待的主流程已经阻塞，没有这条 Marker。
- `SetUpdateHandler` 是处理 Update 的唯一方式。

等待主流程推进后再返回（Update-With-Start 的典型用法）：

```go
// @Workflow(type="approval-workflow")
func ApprovalWorkflow(ctx workflow.Context, input CreateInput) error {
    var result CreateResult
    createDone := false

    if err := workflow.SetUpdateHandler(ctx, "create-record",
        func(ctx workflow.Context) (CreateResult, error) {
            _ = workflow.Await(ctx, func() bool { return createDone })
            return result, nil
        },
    ); err != nil {
        return err
    }

    created, err := CallCreateRecord(ctx, CreateRecordInput{RecordID: input.RecordID}, workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second})
    if err != nil {
        return err
    }
    result = CreateResult{RecordID: created.RecordID, Status: created.Status}
    createDone = true

    // 主函数返回会放弃执行中的 Handler：后续还有 Update 要处理时在这里保持运行
    var done map[string]any
    return workflow.WaitSignal(ctx, "close").Get(ctx, &done)
}
```

### 生命周期

```text
请求 → Validator（可选，Server 侧）→ WorkflowUpdateAccepted → Handler 执行
                                                   ├─ 返回结果 → WorkflowUpdateCompleted (success)
                                                   └─ 返回 error → WorkflowUpdateCompleted (failure)
```

| 场景 | History | 调用结果 |
| --- | --- | --- |
| Handler 成功 | Accepted + Completed success | `handle.Get` 解码强类型结果 |
| Handler 返回错误 | Accepted + Completed failure | `*apperror.Error` |
| 没有同名 Handler（到达的 Workflow Task 里所有协程阻塞或主协程返回时仍未注册） | Accepted + Completed failure | `*apperror.Error`，`Type() == "UnknownUpdate"`，message `no update handler registered for "<name>"` |
| 参数无法解码 | Accepted + Completed failure | Type `DataConversionError` |
| Handler 的 `Await` 尚未满足 | Accepted | Handle 保持可等待 |
| 同一 Update ID 重试或并发发送 | 同一个 Run 内复用已有记录 | 相同阶段或结果；只带 Workflow ID 的重试在 Continue-As-New 之后落到新 Run 时被当作新 Update（与 Temporal 相同） |
| 调用端 Context 先截止 | 服务端继续推进 | 用相同 Update ID 再次调用取结果 |
| Accepted 后、Handler 完成前 Run 关闭（主函数返回、失败、超时、取消、终止、continue-as-new） | Accepted + Run 终态事件，不写 Completed | `*apperror.Error`，`Type() == "AcceptedUpdateCompletedWorkflow"`，`NonRetryable()`；等待中的调用在关闭时立即返回 |
| Run 已终态后发送 | 无新 Accepted | Update ID 已记录过时返回当时的阶段或结果；新的 Update ID 返回错误 |
| Validator 拒绝 | 无事件 | `errors.Is(err, client.ErrUpdateRejected)` |

Validator 是 Server 进程内按 Update Name 注册的无状态输入校验器（`(*engine.Server).RegisterUpdateValidator`），`sdk/workflow` 没有对应 API。依赖 Workflow 状态的校验写在 Handler 里，返回 `workflow.NewApplicationError` 表达拒绝。

### 调用

```go
handle, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
    WorkflowID:   workflowID,
    UpdateID:     requestID,                      // 稳定的请求 ID：重试幂等
    UpdateName:   "change-limit",
    Args:         []any{int64(5000)},             // 按 Handler 业务参数顺序
    WaitForStage: client.WorkflowUpdateStageCompleted,
})
if err != nil {
    return err
}
var result ChangeLimitResult
if err := handle.Get(ctx, &result); err != nil {
    return err
}
```

Update-With-Start 见 `client-api.md`。

### 跨副本等待

- 等 `Completed` 的请求在 Server 上最多等 20s，到期应答 `Accepted`，`handle.Get` 以同一 Update ID 重发（幂等，不重复执行 Handler）。
- Update ID 只在一个 Run 内去重（与 Temporal 相同）。`handle.Get` 固定在接受它的 Run 上；只带 Workflow ID 的 `UpdateWorkflow` 在应答丢失、期间 Run 已 Continue-As-New 时，重发落到新 Run 并被再次执行。会 Continue-As-New 且要求恰好一次的 Workflow 把已处理的 Update ID 与结果带进 CAN 输入，Handler 命中就返回原结果（写法见 `docs/develop/updates.md#update-id-的去重范围`）。
- Run Blocked 时 Update 照常被接受，Handler 等失败退避到期的那次重试执行；`handle.Get` 在 `ctx` 结束时返回，用带截止时间的 `ctx` 限定等待。
- 受理请求的副本与完成 Update 的副本可以不同。等待方第一次按 Update ID 的索引读取这个 Update 的事件，之后每轮先读 Run 的 execution state，再只读上一轮之后新增的事件，未完成时等 Run 变化：本副本的提交立即唤醒；有等待者期间副本每 100ms 用一条批量查询读取被等待 Run 的 `next_event_id`，变大就唤醒重读。其他副本完成的 Update 最多晚 100ms 返回。`run.Get` 的 `wait-closed` 用同一机制。
- 代价：没有等待者时不读库；有等待者时每副本每秒 10 条批量读取（每 500 个 Run 一条），与等待者数量无关；Run 每变化一次，它的每个 Update 等待者读一次 execution state 与新增的事件，读取量与 History 长度无关。
- 等待者只在受理请求的副本内存里：副本重启时等待中的 `handle.Get` / `run.Get` 返回连接错误，对同一个句柄再调用一次。

## 持久化契约

Signal 名、Query 名、Update 名、Update 参数顺序与类型、结果类型、Application Error Type 都是调用端与 Workflow 之间的契约。发布新版本时保留仍有 Run 在用的 Handler 与名称，这些 Run 完成后再移除。

## Update 排查

1. 在 Run History 搜索 Update ID，看最高阶段。
2. 没有 Accepted：Validator 拒绝、目标 Run 不对或请求校验失败。
3. 只有 Accepted：Handler 已开始执行，停在 `Await`、Activity 或 Timer；用 Query `__stack_trace` 看 Run 当前等待的 Activity 或 Timer（它不区分 Handler 与主协程），或 Run 已终态。
4. Accepted + Completed failure 且 Type 为 `UnknownUpdate`：名称不一致，或注册晚于主函数第一次阻塞。
