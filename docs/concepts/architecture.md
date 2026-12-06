---
title: 系统架构
description: Tenuto Server、Worker、TaskQ、MySQL 与 Console 的协作方式
status: Stable
---

# 系统架构

<FeatureStatus status="Stable" />

Tenuto 由控制面（含内嵌 matching）、执行面、持久化层和调试界面组成。

```text
Business Service / Go Client
              │ Runtime HTTP
              ▼
┌──────────────────────────────┐
│        Tenuto Server         │
│ Runtime API · State Machine  │
│ Recovery · Timer · Schedule  │
│ Workflow Worker（默认内嵌）  │
└──────────────┬───────────────┘
               │
      ┌────────┴────────┐
      ▼                 ▼
  MySQL Store     TaskQ Matching (:7235)
  Run / History   Workflow / Activity
  Mutable State   Task Queues
      ▲                 │
      │                 ▼
      │            Activity Workers
      │                 │
      └──── Runtime HTTP┘

Tenuto Console ── Runtime HTTP ── Tenuto Server
Browser WASM ─── Event History ── Trace Replay
```

## Tenuto Server

正式入口是 `../../server/cmd/tenuto-server`。Server 负责：

- Workflow 注册、启动、取消、终止、暂停、恢复和 Reset。
- Workflow Task 与 Activity Task 的状态机推进。
- Event History 与 mutable state 原子提交。
- Durable Timer、Schedule、Child Workflow 与 Continue-As-New。
- Worker Version 路由与 Sticky assignment。
- 投递意图（outbox）的快路径投递、leader 兜底扫描与补投，以及崩溃恢复。
- Console 所需的可见性和调试 API。
- 默认在进程内执行 Workflow Task（`WORKFLOW_WORKER_ENABLED=false` 时由独立 Workflow Worker 执行）。

## Mutable State 与 Event History

Tenuto 使用双层状态模型：

- **Mutable State** 保存当前执行状态，恢复复杂度与 pending 工作量相关。
- **Event History** 保存不可变执行记录，承担重放与审计。

Activity、Timer 和 Child Workflow 的状态更新与对应事件在同一个 `RunInTx` 事务中提交。让一个 Workflow Task 或 Activity attempt 变成待领取的事务同事务写它的投递意图（`tenuto_run_tasks` 一行）：提交后由提交副本立即投递，领取它的事务删除这行；提交副本在投递前退出、入队失败、投递在队列里丢失、Activity 重试退避超出 4 秒的，由持有 `workflow:due-scanner-v2` 租约的 leader 副本每 2 秒扫描到期的行投递。定时同样以数据库为准：Run 截止时间、Timer、Activity 超时、Workflow Task 超时与失败退避都存在 state 表的到期列里（随 state 同事务写入，截到毫秒），sticky schedule-to-start 期限从待领取 Workflow Task 的调度时间列推导；同一个 leader 每 2 秒读出 4 秒内到期的事项挂到本进程按截止时间触发，提交副本只为 4 秒内到期的事项挂加速 timer（sticky 期限在定向投递时挂上）；多处同时触发时由 state 行锁下的状态转换判定只生效一次。子 Workflow 的启动与取消请求、子 Run 终态向父 Run 的传播、父关闭策略也是投递意图的种类（`child_start`、`child_cancel`、`child_close`、`parent_close_policy`）：产生事实的事务同事务写行，提交后的快路径做动作并删行，没有做完的由同一个兜底扫描做；动作按目标 Run 的 state 判重，重复执行只生效一次。当前版本的 Server 认识并执行这四种行，生产路径还不写它们（分两版上线，见[升级](/operations/upgrades#子-workflow-与关闭后动作的投递意图)），这些窗口仍由全量补偿兜底。

## TaskQ Matching

TaskQ 提供 Workflow Task 和 Activity Task 的队列、分区、lease 与 matching 服务。Tenuto Server 通过 Frontend 投递和领取任务，TaskQ membership 为 matching 节点提供服务发现与一致性哈希路由。MySQL 后端下 matching 默认运行在 Tenuto Server 进程内（`:7235`），本进程同时注册自身的广播地址并观察全部 matching 节点；`TASKQ_MATCHING_ENABLED=false` 时回到外置 matching 拓扑，本进程只观察。

## Worker 执行面

Workflow Worker 默认运行在 Tenuto Server 进程内，直接从本进程领取 Workflow Task，读取 Program 与 History，执行确定性重放并提交 commands；独立部署的 Workflow Worker 经 Runtime API 长轮询完成同样的工作。Activity Worker 从指定 Task Queue 领取 Activity，执行业务代码并上报 started、heartbeat、completed 或 failed。

## Tenuto Console 与 WASM Replay

Console 从 Server 获取 Program 与 Event History。浏览器中的 `replay.wasm` 使用同一 WLang 运行时和安全的 Workflow host 实现重放源码，生成代码行、执行线、栈帧、变量和 Activity invocation 数据。

Trace 调试只消费历史结果，外部 Activity 副作用保持隔离。
