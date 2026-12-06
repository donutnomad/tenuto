---
title: Sticky Execution Cache
description: 增量激活、缓存配置、逐出和监控
status: Stable
---

# Sticky Execution Cache

<FeatureStatus status="Stable" />

Sticky Execution Cache 在 Workflow Worker 内保存已恢复的 execution session。缓存命中后，Worker 消费 Event History 增量并继续执行，减少重复重放成本。

## 配置 Cache

```go
workflowWorker, err := worker.New(c, worker.Options{
    Role:     worker.RoleWorkflow,
    Identity: "orders-worker-01",
    BuildID:  "orders@2026.07.21",
    ExecutionCache: &worker.ExecutionCacheOptions{
        MaxEntries:        1_000,
        MaxEstimatedBytes: 512 << 20,
        IdleTTL:           5 * time.Minute,
    },
})
if err != nil {
    return err
}
```

`ExecutionCacheOptions` 的零值字段取缺省值：`MaxEntries` 1000、`MaxEstimatedBytes` 256 MiB、`IdleTTL` 5 分钟。Sticky Execution 依赖稳定的 `Identity`。

配置 Cache 后，Worker 自动声明 incremental activation 和 sticky execution capability。

## Cache Key

Cache Entry 由以下字段共同定位：

```text
Namespace
RunID
WorkflowType
ArtifactFingerprint
ExecutorABIVersion
```

Execution Generation、Worker Build ID 和 capability 元数据用于防止旧 session 被错误复用。session 落后于 History 时（中间的 Workflow Task 由其他 Worker 完成），Worker 按 Workflow Task 分批重放增量里已提交的部分并与它们的命令比对，再执行最后一批，结果与 cold restore 相同。Sticky Generation 只记在缓存元数据里，不参与校验。

## 容量规划

```text
cache budget = worker memory limit
             - process baseline
             - workflow/activity concurrency headroom
             - Go runtime and transport headroom
```

初始建议把 `MaxEstimatedBytes` 设为 Worker 内存限制的 20%，保留至少 30% RSS 余量。`MaxEntries` 作为独立上限，避免大量小 session 占满管理结构。

## 逐出原因

| 原因 | 含义 |
| --- | --- |
| `capacity` | 容量达到上限，按 LRU 逐出空闲 Entry |
| `ttl` | 超过 IdleTTL |
| `invalidated` | Run 状态或 artifact 发生失效 |
| `generation_mismatch` | Run 的 Execution Generation（reset 后加一）或 Worker Build ID 与 Entry 不一致 |
| `shutdown` | Worker 正常退出 |

活跃 lease 会保护 Entry，容量压力期间优先逐出空闲 session。

## 监控

定期导出 `ExecutionCache.Snapshot()`：

- Entries 与 EstimatedBytes。
- Hits、Misses 与命中率。
- Admissions 与 Rejected。
- 按原因统计的 Evictions。

常用告警：预热后命中率低于 80%、持续 rejected admission、capacity eviction 超过 admission 的 10%、sticky fallback 超过 Workflow Task 的 1%。

## Sticky 绑定的生命周期

与 Temporal 相同：

- Worker 增量完成一个 Workflow Task 时，Run 在同一个完成事务里绑定到这个 Worker（sticky 会话，对应 Temporal 的 `SetStickyTaskQueue`）。完成同时调度的下一个 Workflow Task 无论由哪个副本投递，都先投给它。绑定不随时间失效，Activity、Timer 或等待 Signal 持续多久，下一个 Workflow Task 仍投给它。
- 绑定之后调度的 Workflow Task 投到该 Worker 的 sticky 队列。sticky schedule-to-start（固定 5s）从 Workflow Task 的**调度时刻**起算，投递晚了不推后它。Worker 在期限内领取，Workflow Task 消费缓存里的 session；期限过后仍未领取，Server 清除绑定，把这个 Workflow Task 改投普通队列。期限是持久的到期事项（从 Workflow Task 的调度时间推导，不另存）：定向投递的副本按期限挂 timer，副本退出时由到期扫描的 leader 在期限前挂上，回落准时，不依赖投递它的副本存活。回落与 Worker 的迟到领取在 Run 的 state 行锁下只有一方生效：先领取的照常执行，回落之后领到的定向投递按普通投递开始，已开始的不再开始第二次。
- Workflow Task 超时或失败（`non_deterministic_error`、`workflow_panic`、`payload_size_limit_exceeded` 等）之后绑定失效，下一次执行走普通队列；reset 与 Run 结束同样让绑定失效。失效按 History 判定，不需要单独清除；失效绑定上待领取 Workflow Task 的期限到期时顺手清除。
- Workflow Task 由完整 History 完成（Worker 没有配置 Execution Cache、任务的 executor ABI 与 Worker 不一致，或这次任务没有走增量）时，完成事务清除绑定，对应 Temporal 完成请求不带 sticky 属性时的 `ClearStickyTaskQueue`：之后的 Workflow Task 走普通队列，不再先投给上一个增量 Worker。Server 因新事实或恢复写入的重做（`unhandled_events`、`run_resumed`）不是 Worker 的失败，绑定保留。
- sticky 只决定路由，不参与 Workflow Task 完成的校验：完成按 Execution Generation 与激活 ID 校验，与 Temporal 只校验 scheduled / started event ID 相同。

## 回退路径

Worker 停止、缓存 miss、Entry 逐出、sticky schedule-to-start 超时或 Workflow Task 超时与失败后，任务回到普通队列并执行 cold restore。Event History 与 mutable state始终是权威数据来源。

sticky 投递的代数或目标 Worker 与 Run 当前的 sticky 会话不一致时（会话在投递交到 Worker 之后被清除或换了 Worker），这份投递按普通投递处理：Workflow Task 仍 open 时照常开始，已关闭时由 Server 确认丢弃。准备投递之后、开始之前会话才变化时，这份投递照常开始。

升级到这一版本后，已有的 sticky 绑定不再有效：每个有绑定的 Run 的下一个 Workflow Task 走普通队列，Worker cold restore 一次，之后重新绑定。
