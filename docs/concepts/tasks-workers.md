---
title: Task 与 Worker
description: Workflow Task、Activity Task、Worker poll 和任务确认模型
status: Stable
---

# Task 与 Worker

<FeatureStatus status="Stable" />

Tenuto Server 保存状态并生成 Task，Worker 通过长轮询领取任务。Task Queue 将逻辑工作负载映射到 TaskQ physical queue。

## 两类 Task

| 类型 | 执行者 | 工作内容 | 完成结果 |
| --- | --- | --- | --- |
| Workflow Task | Workflow Worker | 重放确定性代码并提交 Command | Workflow Task Completed |
| Activity Task | Activity Worker | 执行外部副作用 | Activity Completed / Failed |

Workflow Task 的输入包含 Program、History 或增量 activation。Activity Task 的输入包含 Activity Type、Payload、Attempt、Timeout 和路由信息。

## Lease 与 Task Token

- TaskQ lease token 用于队列 `ack`、`nack` 和租约管理。
- Tenuto Task Token 用于 Runtime API，绑定 Namespace、Run、Scheduled Event、Attempt、Stamp 和路由信息。
- Worker 完成 Runtime 回报后确认队列 lease。
- 过期 Attempt 或旧 generation 的回报通过 stamp 校验进入幂等路径。

## Worker 身份

Identity 标识实例，Build ID 标识代码版本。生产环境通常使用 Pod 名称作为 Identity，使用镜像版本或 Git commit 作为 Build ID。

Sticky Execution 会把后续 Workflow Task 优先路由到持有 execution session 的 Worker：增量完成 Workflow Task 的事务把 Run 绑定到这个 Worker，投递时按绑定决定路由。绑定只影响路由，不参与 Workflow Task 完成的校验。sticky schedule-to-start 从 Workflow Task 调度起 5 秒内没有被领取时，Server 清除绑定并回退到普通 Task Queue。

## 故障恢复

队列投递属于可恢复副作用。让一个 Task 变成待领取的事务（调度 Workflow Task、调度或重试 Activity）同事务写一行投递意图（`tenuto_run_tasks`），领取它的事务删除这行。Worker 依靠 Event ID、Attempt 和 Stamp 安全处理重复投递。同一张表还承载子 Workflow 启动、取消请求、子 Run 关闭传播与父关闭策略的后续动作（不经过队列，由 Server 直接执行，见[升级](/operations/upgrades#子-workflow-与关闭后动作的投递意图)）。

- 事务提交后，提交它的 Server 副本立即投递这行（快路径）。Activity 重试退避在 4 秒内到期的，由这个副本挂本地 timer 按时投递；更远的、以及副本在投递前退出留下的行，由 leader 副本的兜底扫描每 2 秒按到期时间投递。提交副本在投递前退出时，任务最多晚约 4 秒投出；leader 切换期间最多再晚一个租约（10 秒）。
- 投递之后、任务超过等待时长仍没有被领取（open 且未 started 的 Workflow Task、Scheduled 的 Activity attempt）时，兜底扫描再投递一份：投递在队列里丢失时任务不会永久停住。等待时长从 30 秒起按这行的投递次数翻倍，最长 1 小时（约 7 次翻倍后到达）；任务只是在等空闲 Worker 时，多出的份数随等待时长对数增长：Worker 全部下线 8 小时，一个待领取任务约多出 13 份投递，之后每小时最多再多一份。
- 入队失败时这行推后 2 秒，由兜底扫描重试；Server 重启不会把仍在队列里的任务再入队一次。
- 超时与定时同样不依赖某个副本的内存：Activity 超时、Workflow Task 的 start-to-close 超时、Workflow Task 失败退避、Timer 与 Run 截止时间都在数据库到期列里，由同一个兜底扫描按截止时间触发（4 秒窗口，提交副本只挂 4 秒内到期的加速 timer）。
- 一个 Workflow Task 只开始一次。不再属于它的投递（WFT 已关闭、Run 已终态，或另一份投递正在执行）由 Server 在领取时确认丢弃，不交给 Worker、不重投。
- sticky 投递在交到目标 Worker 之后、开始之前 sticky 会话被清除（schedule-to-start 期限到期、Worker 更替），这份投递按普通投递开始仍 open 的 Workflow Task。
- Worker 缓存的 session 落后时（中间的 Workflow Task 由其他 Worker 完成），它按 Workflow Task 分批重放已提交的部分、比对命令后再执行，结果与 cold restore 相同。

相关内容：[运行 Worker](/develop/workers)、[Worker 性能调优](/operations/worker-performance)、[Sticky Execution Cache](/operations/sticky-cache)。
