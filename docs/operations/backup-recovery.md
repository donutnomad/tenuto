---
title: 备份、恢复与灾难演练
description: Tenuto 数据一致性、恢复顺序和灾难演练流程
status: Stable
---

# 备份、恢复与灾难演练

<FeatureStatus status="Stable" />

Tenuto 的恢复目标是保持 Run、Event History、mutable state 和待投递任务之间的一致性。

## 必须备份的数据

- Run 与 Workflow 配置版本
- Event History 与 History Branch
- Activity、Timer、Child Workflow State
- Schedule 定义与 next_run_at
- Namespace、Search Attributes 和 Worker Build 元数据
- TaskQ 的待投递任务或可重建的 outbox

## 恢复顺序

```text
1. 恢复数据库
2. 校验 Schema 与索引
3. 启动 Tenuto Server
4. Server readiness 完成 state recovery
5. 连接 TaskQ Frontend
6. 启动 Workflow Worker
7. 启动 Activity Worker
8. 验证 Run、Queue backlog、Timer 和 Schedule
```

Server 恢复会读取 mutable state 重建 pending Activity、Timer 和 Child Workflow。历史只用于重放 Workflow 逻辑和生成下一批命令。

## 副本下线

定时器与超时以数据库为准，副本下线不需要人工恢复，也不需要接管：Run 截止时间、durable timer、Activity 超时、Workflow Task 超时与失败退避都写在 state 表的到期列里，当选 leader（lock `workflow:due-scanner-v2`）的副本每 2s 读出 4s 内到期的事项挂到本进程，按截止时间触发，已过期的立即触发；同一轮扫描再投递一份已入队却超过等待时长仍没有被领取的 open WFT 与 Scheduled Activity attempt（等待时长从 30s 起按投递次数翻倍，最长 1 小时）。提交副本为 4s 内到期的事项另挂加速 timer。重复触发由 handler 在 state 行锁下按持久化的截止时间收敛：durable timer 校验 `Scheduled` 与截止时间，Run 超时校验 Running 与截止时间，Activity 超时在事务内校验 attempt/stamp 和本次超时类型的截止时间，未到期的触发被忽略；ScheduleToClose 到期后 Activity 直接终态失败，扫描不再读出。提交副本下线不影响准时；leader 下线时最长延迟约为租约 10s 加一个扫描间隔 2s。

## 演练项目

每季度演练数据库恢复、Server 重启、TaskQ 暂停、Worker 全部退出、网络分区和单个 Run Reset。演练记录 RTO、RPO、丢失任务数、重复 Attempt 数和人工操作步骤。
