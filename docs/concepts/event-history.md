---
title: Event History 与重放
description: Tenuto 的确定性历史、Workflow Task 与重放机制
status: Stable
---

# Event History 与重放

<FeatureStatus status="Stable" />

Event History 记录 Run 已经发生的事实。Workflow 代码每次执行都根据同一份事实表做出相同决定。

## Workflow Task 周期

```text
外部事件到达
    ↓
WorkflowTaskScheduled
    ↓
Worker poll + WorkflowTaskStarted
    ↓
从缓存增量执行或从头重放
    ↓
提交 WorkflowTaskCompleted + Commands
    ↓
Server 把 Commands 转成 Activity / Timer / Child 等事件
```

首次执行到 `ExecuteActivity` 时，Worker 产生 Schedule Activity command。下一轮重放到同一代码位置时，运行时从历史中找到 Activity 结果并写入输出变量。

### 执行期间到达的事实

Workflow Task 被 Worker 领取（`WorkflowTaskStarted`）之后、关闭之前到达的事实（Signal、Update 接受、取消请求、Activity 的开始与结果、Timer 触发、子 Workflow 结果、外部 API 写入的搜索属性）先写进 Run 的缓冲区（表 `tenuto_buffered_events`）：它们已经持久化、不会丢，但还不在 History 里，也还没有事件 ID（同 Temporal 的 buffered events）。这个 Workflow Task 关闭时，缓冲的事实按到达顺序在同一个事务里写入 History：完成时排在这次的命令事件之后，失败或超时时紧跟 `WorkflowTaskFailed` / `WorkflowTaskTimedOut`；Server 关闭 Run 时排在 `WorkflowTaskFailed(force_close)` 之后、终态事件之前。因此 History 里 `WorkflowTaskStarted` 之后紧跟它的关闭事件。Timer 在 Workflow Task 执行期间触发、而这个 Workflow Task 的命令取消了它时，缓冲的 `TimerFired` 不写入 History，History 里只有 `TimerCancelled`（同 Temporal）；Activity 与子 Workflow 在取消请求之后到达的结果照常写入。Workflow Task 完成时，写入的事实里有需要 Workflow 处理的（Signal、Update、取消请求、Activity / Timer / 子 Workflow 的结果），同一个事务调度下一个 Workflow Task 处理它们；只写入了 Activity 的开始、可重试的 attempt 失败这类事实时不调度。Workflow Task 失败或超时时，无论缓冲了什么都会调度重试的 Workflow Task（失败按退避）。

缓冲带来的可见变化：

- WFT 进行期间到达的 Signal，应答里的 `event_id` 为 0。WFT 进行期间接受的 Update，应答停在 `Accepted` 阶段时 `accepted_event_id` 为 0；等 `Completed` 的应答在 Update 完成时已写入 History，带真实的事件 ID。0 表示事实已经持久化、尚未写入 History。带同一个 `request_id` / Update ID 重发时，写入 History 之前仍应答 0，之后应答真实的事件 ID。
- Query 只读 History：WFT 进行期间到达的 Signal 与 Update，在这个 WFT 关闭之前对 Query 不可见。Query 应答里的 `signals` / `updates` 列表在这个 WFT 关闭时就包含它们，延迟上界是一次 Workflow Task 的执行时间（start-to-close 超时，默认 10s）；Query Handler 读到的 Workflow 状态要等处理它们的下一个 Workflow Task 完成之后才反映它们。

一批含结束 Workflow 的命令（Complete、Fail、Cancel、ContinueAsNew）遇到缓冲区里有需要 Workflow 处理的事实（Signal、Update、取消请求、Activity / Timer / 子 Workflow 的结果）时，这次完成以 `WorkflowTaskFailed(unhandled_events)` 作废，缓冲的事实写入 History 并立即重做，结束 Workflow 不会丢掉事实（同 Temporal 的 `UNHANDLED_COMMAND`）。缓冲区里只有 Activity 的开始、可重试的 attempt 失败或超时这类事实时，结束命令照常提交，这些事实写在终态事件之前：Temporal 的重试 attempt 不产生事件，所以不会因它作废结束命令，Tenuto 按同样的效果判定。作废之后 Run 进入正在关闭状态（同 Temporal 的 `workflowCloseAttempted`）：重做的 Workflow Task started 之后、关闭之前，新的 Signal 与 Update 不写入这个 Run（同一个 `request_id` 的 Signal、同一个 Update ID 已经记下时，重发照常返回第一次的结果，与 Temporal 先去重、后检查关闭的顺序相同），Server 以 503 `workflow operation can not be applied because workflow is closing`（Go SDK 自动重试）拒绝，重做的结束命令因此一定能提交；按 Workflow ID 重发的请求落到 Continue-As-New 的下一代 Run，Run 已结束时按已结束处理。这次 Workflow Task 关闭（提交、失败或超时）后状态清除。持续到达的 Signal 与 Update 因此不会让 Continue-As-New 无限重做。

升级到缓冲版本之前写下的 History 里，`WorkflowTaskStarted` 与 `WorkflowTaskCompleted` 之间可能夹着事实：`WorkflowTaskCompleted.seenThroughEventId` 记下 Worker 决策时看到的最后一个事件，ID 大于它的事实不属于这次决策，重放把它们归入下一批，这类 History 照常重放。

Server 不经过 Workflow Task 关闭 Run（Terminate、execution 或 run 超时、History 超限、Reset 终止被取代的 Run、父关闭策略终止子 Run）时，已被 Worker 领取、尚未完成的 Workflow Task 先以 `WorkflowTaskFailed(force_close)` 关闭，再写终态事件，同一个事务提交（同 Temporal）。因此由本版本及之后的 Server 关闭的 Run，History 里 `WorkflowTaskStarted` 之后总有它的关闭事件（`WorkflowTaskCompleted`、`WorkflowTaskFailed` 或 `WorkflowTaskTimedOut`），不会直接接终态事件；更早写下的 History，以及滚动升级期间由旧版本副本关闭的 Run，不一定如此，见 [Failure 参考](/reference/failures#服务端关闭-run-时的-workflow-task)。

## 为什么 Activity 保持安全

Workflow 重放只执行编排逻辑。真实数据库、HTTP、MQ 和文件系统操作放在 Activity 中。历史里已经存在 Activity 结果时，重放直接读取结果，Activity Worker会依据任务和历史幂等屏障执行对应 attempt。

## 确定性来源

- Activity、Timer、Signal、Update 和 Child Workflow 结果来自历史。
- `workflow.Now` 取本次 Workflow Task 的 `WorkflowTaskStarted` 时间戳，live 与重放相同。
- `SideEffect`、`MutableSideEffect`、`RandomUUID`、`RandomInt` 和 `GetVersion` 使用 Marker 固化值。
- 并发协程由确定性协作式调度器按稳定顺序推进。
- 每条 lane 使用稳定 Lane Path 生成 Activity、Timer、Child 等原语的缺省 ID。

## Sticky Execution Cache

Worker 首次接收 Run 时执行 cold restore。缓存命中后，后续 Workflow Task 只消费新增 History，复用已恢复的 execution session。缓存逐出、Worker 重启和 sticky 超时会自动回到 cold replay 路径。session 落后于 History（中间的 Workflow Task 由其他 Worker 完成）时，Worker 先按 Workflow Task 分批重放已提交的部分并比对命令，再执行新的一批。

## History 容量

默认容量边界：

| 指标 | Warning | Hard limit | 终态预留 |
| --- | ---: | ---: | ---: |
| Event 数量 | 10,240 | 51,200 | 32 |
| JSON 字节 | 10 MiB | 50 MiB | 64 KiB |

长期运行 Workflow 应读取 `workflow.GetInfo(ctx)`，在 `GetContinueAsNewSuggested()` 为 true 时携带业务状态执行 Continue-As-New。
