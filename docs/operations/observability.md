---
title: 可观测性
description: Tenuto 指标、日志、追踪与告警设计
status: Stable
---

# 可观测性

<FeatureStatus status="Stable" />

Tenuto 的可观测性围绕 Run、Workflow Task、Activity Attempt 和 Task Queue 四个层次建设。

## 启用 OpenTelemetry

Tenuto 通过 OTLP/gRPC 导出 traces、metrics 和 logs。默认关闭，启用示例：

```bash
export TENUTO_OTEL_ENABLED=true
export TENUTO_OTEL_TRACE_SAMPLE_RATIO=1
export TENUTO_OTEL_METRIC_EXPORT_INTERVAL=60s
export TENUTO_OTEL_LOG_LEVEL=INFO
export TENUTO_OTEL_SHUTDOWN_TIMEOUT=5s
export OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317
export OTEL_SERVICE_NAME=tenuto-server
```

HTTP Runtime、TaskQ gRPC client 和 Worker runtime HTTP client 使用 W3C TraceContext 与 Baggage。Workflow Task、Activity 和 Timer 的 carrier 写入 scheduled history/state，并在恢复、重试和进程重启后继续传播。

关键 spans 包括 `StartWorkflow`、`RunWorkflowTask`、`CompleteWorkflowTask`、`RunActivity`、`CompleteActivity`、`FailActivity`、`FireTimer`、`DispatchWorkflowTask`、`DispatchActivityTask` 和 `persistence.transaction <operation>`。SDK 的 Update 与 Update-With-Start 产生语义 client spans。

## 日志字段

所有 Server、Worker 和客户端日志建议包含：

```text
namespace
workflow_id
run_id
workflow_type
task_queue
workflow_task_id
activity_id
scheduled_event_id
attempt
task_token_hash
```

Task Token 本身包含签名材料，日志使用哈希或截断值，避免泄露完整 Token。

Server 的日志（含 gorm 的 SQL 错误与慢查询，不含 `record not found` 与普通 SQL）都写入 `telemetry.Providers.Logger`。嵌入其他服务时用 `app.WithTelemetry` 传入写到进程 OpenTelemetry 的 Logger，见[部署 Tenuto Server](/deploy/server#嵌入其他-go-服务)。

## 指标

核心指标包括：

- Run 按状态、Workflow Type、Namespace 的数量
- Workflow Task 调度延迟、执行耗时和失败率
- Activity Schedule-To-Start、Start-To-Close、重试次数和最终失败率
- Task Queue backlog、lease 过期、投递失败和 Worker poll 数
- Replay 耗时、History 长度、Sticky Cache 命中率和逐出次数
- Update Accepted 到 Completed 的延迟

当前内置 OTel metrics：

| 指标 | 维度 |
| --- | --- |
| `tenuto.workflow.task.executions` / `tenuto.workflow.task.duration` | namespace、workflow type、outcome |
| `tenuto.activity.executions` / `tenuto.activity.duration` | namespace、activity type、task queue、outcome |
| `tenuto.task.dispatches` / `tenuto.task.dispatch.duration` | namespace、task type、task queue、outcome |
| `tenuto.task.backlog` | task type；leader 的兜底扫描补投的任务数：投递过、补投等待（30s 起翻倍）到期仍没有被领取的任务。被推后过的任务（契约拒绝、入队失败）到期再投不计 |
| `tenuto.recovery.workflow_task_repairs` | 无；启动恢复与全量补偿发现「有待处理事实、没有调度 Workflow Task」的 Run 并补调度的次数。调度与事实同事务提交，正常恒为 0，只在滚动升级期间来自旧版本写下的 Run |
| `tenuto.due.fire_saturated` | 无；到期扫描触发到期事项时等待空闲槽位的次数（同时最多 16 个 handler 事务）。持续增长说明到期扫描的 leader 跟不上到期的事项，事项会晚于截止时间触发；同时有 WARN `due item triggers are waiting for a free slot`（每 10 秒至多一条） |
| `tenuto.persistence.transactions` / `tenuto.persistence.transaction.duration` | operation、outcome |
| `tenuto.persistence.pool.connections`（gauge）/ `tenuto.persistence.pool.wait.count` / `tenuto.persistence.pool.wait.duration` | operation（`workflow` 或 `taskq` 连接池）、pool state（`in_use` / `idle`） |
| `tenuto.retention.gc.reclaimed` | gc object（`tree`、`orphan_event_run`、`orphan_tree_row`） |
| `tenuto.retention.gc.failures` | outcome（`deferred`、`parked`） |
| `tenuto.retention.gc.backlog`（gauge）/ `tenuto.retention.gc.backlog.oldest_age`（gauge，秒） | 无；只由持有 GC 租约的副本在每轮扫描后上报 |

Workflow ID、Run ID 和 Scheduled Event ID 记录在 spans 与 logs 中。metrics 维度保持低基数。

## 告警建议

| 告警 | 说明 |
| --- | --- |
| backlog 持续增长 | Worker 容量或队列路由不足 |
| `tenuto.task.backlog` 持续非零 | 投递在队列里丢失或 Worker 长时间不领取；leader 日志有 WARN `task dispatched but not claimed; redelivering`，记下 `run_id` 与 `scheduled_event_id` 查原因 |
| `tenuto.recovery.workflow_task_repairs` 非零（滚动升级之外） | 有写路径漏了 Workflow Task 调度，日志 WARN `run needed a workflow task but none was scheduled`，记下 `run_id` 报告问题 |
| Schedule-To-Start 超阈值 | 队列拥塞、Worker 不在线或 Namespace 配置错误 |
| Replay 耗时增长 | History 过大、Program 复杂度增加或 Cache 命中率下降 |
| stale task 增长 | Worker 版本、网络或重复投递异常 |
| `tenuto.workflow.task.executions` 的 `outcome=failed` 持续出现 | 有 Run 处于 Blocked（非确定性错误、路由不可用、载荷超限等），按退避重试而不前进。日志 `workflow task finished` 的 `outcome=failed` 带 `run_id`；`POST /runtime/workflow/list` 加 `"blocked_only":true` 或 Console 的 Blocked 筛选列出它们 |
| Run 长时间无进展 | Workflow 等待 Signal、Activity 或 Timer |
| `tenuto.retention.gc.backlog.oldest_age` 超过两个 `WORKFLOW_GC_SCAN_INTERVAL` | 保留期回收跟不上到期速度，或删除持续失败（看 `tenuto.retention.gc.failures` 与 leader 的 WARN `retention gc: deletion backlog is growing`） |
| `tenuto.persistence.pool.wait.count` 持续增长 | 连接池已是瓶颈；调整前按 [数据库连接数](/deploy/production#数据库连接数) 核对 MySQL 的 `max_connections` |
| Runtime API 503 增多 | 数据库或任务队列暂时不可用（连接数打满、锁等待、分区换主），Server 日志 WARN `runtime http request failed: dependency temporarily unavailable` 带原始错误 |
| WARN `task queue ack failed` 持续出现 | 任务队列的分区反复换主或 owner 不可达；确认失败不影响结局，被确认的任务在可见性超时后重投并被丢弃，持续出现时查 matching 的分区租约 |

## Trace 与 History

Console Trace 用 Program 和 History 重放生成调试视图。Trace 适合定位步骤、变量、并发 lane、Activity call 和 Child Workflow 栈。History 适合确认事件顺序、Attempt、失败详情和 Run Chain。两者结合可以区分业务阻塞、队列阻塞和 Worker 故障。
