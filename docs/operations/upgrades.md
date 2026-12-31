---
title: Server 与 Worker 升级
description: 数据库迁移、Capability 顺序、兼容发布和回滚验证
status: Stable
---

# Server 与 Worker 升级

<FeatureStatus status="Stable" />

Tenuto 升级同时涉及 Server schema、Runtime 协议、Worker capability、Workflow Program 和 Console WASM。

## 推荐顺序

1. 备份数据库并验证恢复点。
2. 应用 additive schema migration。
3. 发布兼容新旧 Worker 的 Server。
4. 发布支持新 capability 的 canary Workflow Worker。
5. 对存量 History 执行 Replay 和增量 activation 验证。
6. 滚动发布全部 Worker。
7. 发布新 Workflow Program。
8. 发布匹配版本的 Console。页面与 replay WASM 是同一次构建的产物，整体部署。

## 发布链

从 `b599b4f4` 到最新版本经过下面的发布点，v1.0.0 之前的发布点是 `main` 上的合并提交，之后是版本 tag。当前生产版本是 v1.2.7，从它依次升级到 v1.2.8、v1.2.9、v1.2.12（v1.2.10 与 v1.2.11 可以跳过）；更早的部署从自己所在的一行开始，逐个经过链上的版本。1.0 之前相邻两个版本之间的升级与回滚、v1.2.7 与 v1.2.8、v1.2.8 与 v1.2.9、v1.2.9 与 v1.2.10 之间的升级与回滚各做过一次带流量的演练（`tenuto-cluster upgrade`，见[生产就绪](/operations/production-readiness#故障注入与升级)）。每个版本的混跑约束、迁移前检查与回滚目标在各特性小节的 N / N+1 表里，下表按顺序列出它们的位置。

| 顺序 | 版本 | 内容 | 迁移 | 对应小节 |
| --- | --- | --- | --- | --- |
| 0 | `b599b4f4` | 发布链的起点 | 0001、0002 | |
| 1 | `ba3ceff5` | sticky 会话移出 reducer | `0003_sticky_session`（只加列与索引） | [Sticky 回落进到期队列](#sticky-回落进到期队列-n-无迁移-n-1-迁移-0007-drop-legacy-sticky-dispatch)。升级后每个有 sticky 绑定的 Run 在下一个 Workflow Task 走普通队列，Worker 冷恢复一次 |
| 2 | `6445978e` | Buffered events 版本 N | `0004_buffered_events` | [Buffered events](#buffered-events-迁移-0004-buffered-events) |
| 3 | `59678bf7` | Buffered events 版本 N+1 | 无 | 同上 |
| 4 | `15d0502e` | 持久定时队列版本 N | `0005_due_columns`、`0006_schedule_start_retry` | [持久定时队列](#持久定时队列-迁移-0005-due-columns-0006-schedule-start-retry) |
| 5 | `39a92ab9` | Sticky 回落进到期队列版本 N | 无 | Sticky 小节 |
| 6 | `794e6428` | 子 Workflow 与关闭后动作的投递意图版本 N | 无 | [子 Workflow 与关闭后动作的投递意图](#子-workflow-与关闭后动作的投递意图) |
| 7 | `b519996a` | 持久定时队列版本 N+1 | 无 | 持久定时队列小节，迁移前的检查 SQL 必须为 0 |
| 8 | `628c5504` | Sticky 版本 N+1 | `0007_drop_legacy_sticky_dispatch`（不可回滚的删列、删表） | Sticky 小节，先于任何 N+1 副本执行 |
| 9 | `8f88d2a4` | Buffered events 版本 N+2 | 无 | Buffered events 小节，发布前的一次性检查必须为 0 |
| 10 | `6b840c0c` | 投递意图版本 N+1 | 无 | 投递意图小节 |
| 11 | `73e674bb`、`47bcd177`、v1.0.0 | wflang v2 语义级别；多副本冷启动、TaskQ 分区未归属映射 503、Reset 与批量 Reset 修复；入队 2 秒期限（Timer 延迟） | 无 | 见下文 |
| 12 | v1.1.0、v1.2.0、v1.2.1 | 强类型子 Workflow；外部 Workflow 操作 | 无 | [外部 Workflow 操作](#外部-workflow-操作-v1-2-0-无迁移)、[v1.2.1](#v1-2-1-无迁移) |
| 13 | v1.2.2 | 外部 Update 的去重记录 | `0008_external_update_runs` | [v1.2.2](#v1-2-2-迁移-0008-external-update-runs) |
| 14 | v1.2.3 到 v1.2.7（当前生产版本） | 外部操作、Channel 与生成器的修复；v1.2.7 只改 SQL 日志的去向 | 无 | 各版本小节 |
| 15 | v1.2.8 | 重放、Schedule、SDK 与生成器的修复 | `0009_schedule_last_workflow_id` | [v1.2.8](#v1-2-8-迁移-0009-schedule-last-workflow-id) |
| 16 | v1.2.9 | 启动方 `ctx` 里的值带到每个 Activity；声明类型、自带编码的类型与精确数字；一个包多个 Workflow、调用其他包的函数；生成器拒绝运行时会停住的写法 | `0010_run_header` | [v1.2.9](#v1-2-9-迁移-0010-run-header) |
| 17 | v1.2.10 | 发布前的重放检查；Workflow 测试工具包 | 无 | [v1.2.10](#v1-2-10-无迁移) |
| 18 | v1.2.11 | 修复 Activity 很多的 Worker 登记 Workflow 很慢 | 无 | [v1.2.11](#v1-2-11-无迁移) |
| 19 | v1.2.12（最新） | Worker 启动时的登记减少数据库往返 | 无 | [v1.2.12](#v1-2-12-无迁移) |

`43df7bec`（v2 解释器接入）不能单独发布：它接受 `wflang/v2` 的 Program，但解释器缺少 v2 的 `coll.nil` 语义，v2 Program 在它上面的行为与 `fc4e053a` 之后的版本不同。`fc4e053a`（v2 的生成器与 Program 校验）也不再单独发布，发布链直接到 v1.0.0：`6b840c0c` 与 v1.0.0 之间的合并点没有迁移，也没有存储格式的变化，从 `6b840c0c` 可以一步升到 v1.0.0，滚动期间新旧副本互相兼容。

`6b840c0c` 到 v1.0.0 的版本：

| 版本 | 混跑与回滚 |
| --- | --- |
| v1.0.0（含 `fc4e053a`、`73e674bb`、`47bcd177` 的内容） | 与 `6b840c0c` 混跑、回滚到 `6b840c0c` 都安全，前提是没有注册 `-lang=v2` 的 Program：`6b840c0c` 与更早的版本在注册时拒绝 `wflang/v2`，不能运行 v2 Run。注册任何 v2 Program 之前，全部 Server 与 Worker 必须已是这个版本（见 [Run 版本策略](/develop/versioning#run-版本策略)的滚动升级顺序）。已注册 v2 Program 之后，回滚目标只能是仍然带 v2 的版本 |
| `73e674bb` 相对 `fc4e053a` | 无迁移；改动在 Server 内部行为（冷启动探测、503 映射、Reset 与批量 Reset 的事务与计数），不改变存储格式 |
| `47bcd177` 相对 `73e674bb` | 无迁移；Workflow Task 与 Activity 的入队加 2 秒期限，只影响投递时机 |

## 独立 Workflow Worker 的升级顺序

默认内嵌部署中 Workflow Worker 随 Server 一起升级，不受本节影响。`WORKFLOW_WORKER_ENABLED=false` 的部署先升级全部 Server，再升级独立 Workflow Worker。

旧 Server 不识别 `CmdUpsertSearchAttributes`。新 Worker 首次走到 GetVersion 的 Workflow Task 会提交该命令，在旧 Server 上报 `workflow task command result missing` 并持续重试，直到 Server 升级完成。

## 分两版上线的改动

改变存储结构的功能分两个版本发布，滚动升级期间新旧副本混跑不会互相看不懂对方写下的数据：版本 N 能读、能处理新结构，但不产生它；版本 N+1 才开始产生。升级必须经过 N：全部副本（含独立 Workflow Worker）都是 N 之后才能发布 N+1；N+1 只能回滚到 N，不能直接回滚到 N 之前的版本。

### Buffered events（迁移 `0004_buffered_events`）

Workflow Task 被 Worker 领取之后、完成之前到达的事实（Signal、Update 接受、Activity 结果、Timer 触发、子 Workflow 结果、取消请求）将写进 Run 的缓冲区（表 `tenuto_buffered_events`），在这个 Workflow Task 关闭时按到达顺序写入 History（对标 Temporal 的 buffered events）。

| 版本 | 行为 | 混跑与回滚 |
| --- | --- | --- |
| N | 迁移建表；能读缓冲区、在 Workflow Task 关闭与 Run 关闭时写入 History、按去重键查缓冲区，但不把事实写进缓冲区，事实照常直接写 History（N+1 回滚到 N 后，某个 Run 的缓冲区还有事实时，N 在这个 Workflow Task 关闭前继续缓冲，事实顺序不乱）。新增的用户可见变化只有 `WorkflowTaskFailed(force_close)`（见 [Failure 参考](/reference/failures#服务端关闭-run-时的-workflow-task)） | 与上一版本混跑、回滚到上一版本都安全：缓冲表一直为空，上一版本不读它；上一版本能读 `force_close` 事件 |
| N+1 | 开始把事实写进缓冲区。用户可见变化：WFT 进行期间到达的 Signal 应答 `event_id` 为 0、停在 `Accepted` 阶段的 Update 应答 `accepted_event_id` 为 0；这些 Signal 与 Update 在这个 WFT 关闭之前对 Query 不可见；History 里 `WorkflowTaskStarted` 之后紧跟它的关闭事件（见 [Event History](/concepts/event-history#执行期间到达的事实)） | 只能与 N 混跑、只能回滚到 N。N 之前的版本不认识缓冲区，在它上面关闭的 Workflow Task 会把缓冲的事实留在表里，Run 结束时它们丢失；N 认识缓冲区，回滚到 N 后缓冲区非空的 Run 在当前 WFT 关闭时照常写入 History |
| N+2（N+1 发布满一个周期之后） | 删除准入开关：`BuffersFacts` 只看 Run 是否有 started 的 Workflow Task；删除 execution state 的 `LastActivationEventID`（`blocked_json` 的 `workflow_task.last_activation_event_id`）、`UnseenFacts()`、`CommitWorkflowTask` 里 unhandled 判据对 History 里未看到事实的一支与完成事件对 `ActivationPending` 的 seen 重算（完成事件之后 flush 的激活事实置位）；旧布局 History（事实写在 `WorkflowTaskStarted` 与关闭事件之间）的重放代码保留 | 只能与 N+1 混跑、只能回滚到 N+1：N 不准入缓冲（事实写进 History），N 的 Workflow Task 完成时依赖 `LastActivationEventID` 判定未看到的事实，本版本不再写它 |

N 之后的检查：`SELECT COUNT(*) FROM tenuto_buffered_events` 恒为 0。

发布 N+1 之前确认全部副本与独立 Workflow Worker 都已是 N（readiness 的版本信息或部署清单），且 N 的检查通过；不能从 N 之前的版本直接升级到 N+1。N+1 之后的检查：缓冲行只属于有已 started Workflow Task 的 Run，下面的查询（缓冲行所属的 Run 没有 open WFT，或 open WFT 尚未 started）恒为 0；负载停止后 `tenuto_buffered_events` 回到 0 行。

```sql
SELECT COUNT(DISTINCT b.run_id) FROM tenuto_buffered_events b
JOIN tenuto_execution_states s ON s.run_id = b.run_id
WHERE s.open_workflow_task_event_id = 0
   OR COALESCE(CAST(JSON_EXTRACT(s.blocked_json, '$.workflow_task.started_scheduled_event_id') AS SIGNED), 0)
      <> s.open_workflow_task_event_id;
```

需要回滚时只回滚到 N。

发布 N+2 之前确认全部副本与独立 Workflow Worker 都已是 N+1，且 N+1 已运行满一个发布周期（升级前由不缓冲的版本 started 的 Workflow Task 已全部关闭）。一次性检查，结果必须为 0（没有 Run 的 Workflow Task 仍 started、而它期间落进 History 的事实还没被 Worker 看到）：

```sql
SELECT COUNT(*) FROM tenuto_execution_states s
WHERE s.open_workflow_task_event_id > 0
  AND COALESCE(CAST(JSON_EXTRACT(s.blocked_json, '$.workflow_task.started_scheduled_event_id') AS SIGNED), 0) = s.open_workflow_task_event_id
  AND COALESCE(CAST(JSON_EXTRACT(s.blocked_json, '$.workflow_task.last_activation_event_id') AS SIGNED), 0)
      > COALESCE(CAST(JSON_EXTRACT(s.blocked_json, '$.workflow_task.started_event_id') AS SIGNED), 0);
```

N+2 发布之后只能回滚到 N+1；回滚到 N 会让 started 期间到达的事实写进 History 而没有未看到事实的判定。

### 子 Workflow 与关闭后动作的投递意图

子 Workflow 启动（`child_start`）、取消请求（`child_cancel`）、子 Run 终态向父 Run 的传播（`child_close`）与父关闭策略（`parent_close_policy`）做成 `tenuto_run_tasks` 的四个新种类：产生事实的事务同事务写行，提交后的快路径做动作并删行，没有做完的由 leader 的兜底扫描在 `fire_at` 之后做。没有迁移：表结构不变，`kind` 列已经容得下新值。

| 版本 | 行为 | 混跑与回滚 |
| --- | --- | --- |
| N | 扫描器与 handler 认识并执行四种行（动作在目标 Run 的锁下按 state 判重，目标已不存在或已终态时删行，失败按 30 秒起翻倍的退避重试）；快路径与全量补偿的动作与上一版本相同，不写这些行 | 与上一版本混跑、回滚到上一版本都安全：没有这些行；上一版本的扫描器遇到不认识的种类只记 WARN 并推后 1 分钟 |
| N+1（本版本） | 开始写四种行；快路径成功后删行，没有做完的崩溃窗口由扫描器补做，延迟上界是快路径宽限 2 秒加扫描间隔 2 秒（例外：父 Run 已终态后才由进行中的快路径建好子 Run，子 Run 提交之后、写 `parent_close_policy` 行之前崩溃时没有投递意图承载，父关闭策略由子 Run 的审计补做，上界是启动恢复或全量补偿间隔，默认 10 分钟，计入 `tenuto.recovery.child_repairs`）；启动恢复与全量补偿对子 Run 补建、取消请求补发、终态传播与写回、父关闭策略降为审计：找到仍要做的动作时补做，记 WARN `recovery repaired a child workflow action that had no delivery intent` 并计数 `tenuto.recovery.child_repairs`（`tenuto.repair.kind` 区分四种动作），正常恒为 0；终态事务按主键逐行删除 Run 的投递意图（不再按 `run_id` 范围删，避免 `tenuto_run_tasks` 的间隙锁死锁） | 只能与 N 混跑、只能回滚到 N。N 之前的版本不认识这些行，扫描器只记 WARN 并推后，行不会被执行也不会被删除，直到保留期删除 Run |

发布 N+1 之前确认全部副本（含独立 Workflow Worker）都已是 N（readiness 的版本信息或部署清单；N 之前的副本遇到这四种行只记 WARN 并推后，不执行也不删除）。N 之后的检查：下面的查询恒为 0。

```sql
SELECT COUNT(*) FROM tenuto_run_tasks
WHERE kind IN ('child_start', 'child_cancel', 'child_close', 'parent_close_policy');
```

N+1 之后的检查：`tenuto.recovery.child_repairs` 恒为 0（滚动升级期间 N 副本没有写这些行，计数可以非零，升级完成后应停止增长）；负载稳定时这些行只存在于提交与快路径之间，超过一分钟的行说明动作持续失败（`deliveries` 是失败次数），日志里有 WARN `child workflow task intent failed; deferred`。

### 持久定时队列（迁移 `0005_due_columns`、`0006_schedule_start_retry`）

到期事项（Run 截止时间、Timer、Activity 超时、Workflow Task 超时与失败退避）改为以数据库到期列为准：leader 的到期扫描（锁名 `workflow:due-scanner-v2`，每 2 秒）把 4 秒内到期的事项挂到本进程按截止时间触发，提交副本只为 4 秒内到期的事项挂加速 timer。`0005` 给 `tenuto_execution_states` 加 `workflow_task_timeout_at` 与 `workflow_task_retry_at` 两列及索引；`0006` 给 `tenuto_schedules` 加 Schedule 启动重试状态三列。两个迁移都只加列，先执行迁移再滚动发布。

| 版本 | 行为 | 混跑与回滚 |
| --- | --- | --- |
| N | 写两个到期列；到期扫描触发全部到期事项；上一版本写下的、到期列为 NULL 的 started Workflow Task 与 blocked Run 每 30 秒按 state 现算一次；上一版本留下的旧到期时间由加锁读到这一行的事务改写正确；删除周期补偿（`WORKFLOW_RECONCILE_INTERVAL` 不再读取）与启动恢复里的定时器挂载 | 可以与上一版本混跑、回滚到上一版本：扫描锁换了名字，上一版本持有旧锁 `workflow:due-scanner` 时本版本的扫描照常运行，两边的兜底扫描并存期间同一行投递意图至多多投一份（领取时丢弃）；上一版本 leader 的到期接管与本版本的扫描同时触发同一个事项时，由 state 行锁判定只生效一次；回滚后上一版本不读新列 |
| N+1 | 已删除到期列为 NULL 的现算（`ListUnindexedDueRunIDs`、`ScanUnindexedDue` 与扫描器每 15 轮的调用）与加锁读时旧到期时间的改写；到期列为 NULL 的 started Workflow Task 与 blocked Run 不再有人触发 | 只能与 N 混跑、只能回滚到 N；N 之前的版本（步 5 之前，不写到期列）的副本不能与本版本同时运行 |

发布 N+1 之前确认全部副本都已是 N，并且下面的查询为 0（没有到期列为 NULL 的 started Workflow Task 与 blocked Run；它按 `open_workflow_task_event_id` 与 `blocked` 两个索引取行，再按主键关联 `tenuto_runs`）：

```sql
SELECT COUNT(*) FROM tenuto_execution_states s
JOIN tenuto_runs r ON r.id = s.run_id
WHERE s.status = 'Running' AND r.config_error = ''
  AND ((s.open_workflow_task_event_id > 0 AND s.open_workflow_task_scheduled_at IS NULL AND s.workflow_task_timeout_at IS NULL)
    OR (s.blocked = TRUE AND s.workflow_task_retry_at IS NULL));
```

ConfigError 暂停的 Run 不计：退避到期时它的重试时刻被清掉，等 set-policy 恢复或升级重新调度。

N 的副本日志里 `due items without due columns armed` 只在升级窗口内出现；N+1 不再有这条日志。

### Sticky 回落进到期队列（N 无迁移，N+1 迁移 `0007_drop_legacy_sticky_dispatch`）

sticky schedule-to-start 期限（Workflow Task 调度后 5 秒）改为到期事项：从待领取 Workflow Task 的调度时间列推导，不新增列；定向投递的副本按期限挂 timer，到期扫描的 leader 兜底，回落在 Run 的 state 行锁下判定。兜底扫描里单独的回落循环删除。旧的 sticky 期限列 `sticky_expires_at`、索引 `idx_wf_exec_states_sticky_fallback` 与已退役的派发记录表 `tenuto_task_dispatches` N 不再引用（不读不写，保留期整树删除不再删派发记录），N+1 的迁移 `0007` 删除。混跑期间上一版本写下的 `open_workflow_task_scheduled_at` 是纳秒精度，列值（DATETIME(3)）四舍五入后可能比真实调度时间早最多 0.5ms，只靠到期扫描触发时回落最多晚一个扫描间隔（2 秒）。

| 版本 | 行为 | 混跑与回滚 |
| --- | --- | --- |
| N | sticky 回落按到期事项触发；不写 `sticky_expires_at`，不读写 `tenuto_task_dispatches` | 可以与上一版本混跑、回滚到上一版本：上一版本是到期扫描 leader 时按它的回落扫描处理，本版本是 leader 时按到期事项处理，两者都按 sticky 会话判定，同一个 Workflow Task 只回落一次；上一版本不读 `sticky_expires_at`，它在整树删除时删除的派发记录只剩步 2c 之前的版本留下的行 |
| N+1（本版本） | 迁移 `0007` 删除 `sticky_expires_at`、`idx_wf_exec_states_sticky_fallback` 与 `tenuto_task_dispatches`；PO、`schema.sql` 与 schema 守卫的 `schemaOnlyColumns`、`schemaOnlyTables` 同步去掉它们；`tenuto-cluster` 的核对不再读派发记录 | 只能与 N 混跑、只能回滚到 N：N 之前的版本写 sticky 会话时写 `sticky_expires_at`、整树删除时删 `tenuto_task_dispatches`，表与列删除之后报错 |

发布 N+1 之前确认全部副本都已是 N（readiness 的版本信息或部署清单），并且先于任何 N+1 副本执行迁移 `0007`（迁移不可回滚，之后 N 之前的版本不能再运行）。迁移前的检查，记录残留，值本身不影响删除：

```sql
-- N 与步 5 都不写非 NULL 值；非 0 的行是步 3 之前的版本写下、之后没再写过会话的旧值，没有副本读它，随列一起删除。
SELECT COUNT(*) FROM tenuto_execution_states WHERE sticky_expires_at IS NOT NULL;
-- MAX(updated_at) 早于步 2c 上线，说明没有副本还在写。
SELECT COUNT(*), MAX(updated_at) FROM tenuto_task_dispatches;
```

### 外部 Workflow 操作（v1.2.0，无迁移）

[`workflow.SignalExternalWorkflow` 与 `workflow.UpdateWithStartWorkflow`](/develop/external-workflows) 新增两种命令、五种事件与 `tenuto_run_tasks` 的两个种类（`external_signal`、`external_update`）。表结构不变。

| 顺序 | 内容 |
| --- | --- |
| 1 | 全部 Server 副本（含独立 Workflow Worker 所连的副本）升级到 v1.2.0。只升级 Server 时行为不变 |
| 2 | 发布使用这两个 API 的 Workflow 代码（Worker 与 Program） |

- 新 Worker 遇到旧 Server：Server 在派发的 Workflow Task 里声明 `external-workflow-v1` 能力，旧 Server 不声明。Worker 不把这两种命令提交给不声明的 Server，Workflow Task 以 `workflow_panic` 失败，原因 `... requires a Tenuto Server that declares "external-workflow-v1"; upgrade every Server replica ...`，Run 显示 Blocked；Server 升级后按退避自动继续。这道检查只看派发 Workflow Task 的副本：混跑期间新副本派发、旧副本处理完成请求时，旧副本不认识这两种命令：提交整个回滚（同批命令都不落库），Workflow Task 保持 started，直到 Workflow Task 超时后重做；不记录失败原因，Run 不显示 Blocked。命令不会丢失，重做的 Workflow Task 由新副本提交时成功，但每次落到旧副本都要等一个 Workflow Task 超时。所以先完成第 1 步，再发布第 2 步的代码（v1.2.3 起 Server 以 `bad_command_type` 明确拒绝不认识的命令，见「v1.2.3」）。
- 滚动期间：旧副本的扫描器遇到 `external_signal`、`external_update` 行只记 WARN 并推后 1 分钟，由新副本执行。
- 回滚：只有在没有 Run 的 History 记有这些事件时才能回滚到 v1.2.0 之前的版本。旧版本不认识这些事件与投递意图：记过它们的 Run 不能在旧版本上正确重放，未完成的操作不再推进。

### v1.2.1（无迁移）

没有 schema 迁移与存储格式变化，可以与 v1.2.0 混跑、回滚到 v1.2.0。

- Go Client：`client.Client` 接口新增 `SignalWorkflowWithOptions` 与 `SignalWithStartWorkflowWithOptions`（调用方给出 `RequestID`，见[MQ 消费者的幂等 Signal](/develop/signals#mq-消费者的幂等-signal)）。自己实现这个接口的类型与 mock 要补上这两个方法才能编译。
- `workflow.UpdateWithStartWorkflow` 的结果：Handler 返回标量或数组时 `Get(ctx, nil)` 在 v1.2.0 返回错误，v1.2.1 起返回 nil（忽略结果）。v1.2.0 上已经走过这个 `Get`、并按它的错误分支的 Run，升级后重放走另一条分支，可能报 non-determinism。升级前确认没有这样的 Run，或让它们在 v1.2.0 上跑完。
- 外部 Workflow 操作把目标 Run 记在调用方 execution state 上：Signal 重试先认已投递，Update 被接受后只在接受它的 Run 上恢复等待，见[送达保证与例外](/develop/external-workflows#送达保证与例外)。v1.2.0 Server 执行过、没有记下目标 Run 的操作在升级后照 v1.2.0 的方式重试。

### v1.2.2（迁移 `0008_external_update_runs`）

迁移只新建表 `tenuto_external_update_runs`（外部 Update 操作由哪个 Run 接受，主键是操作的 RequestID），不改已有的表。

| 顺序 | 内容 |
| --- | --- |
| 1 | 用 v1.2.2 的二进制执行 `tenuto-server migrate`。旧版本副本不读写这张表，迁移之后照常运行 |
| 2 | 滚动替换全部 Server 副本（含独立 Workflow Worker 所连的副本）。库没有执行迁移时 v1.2.2 副本启动失败 |

- 升级前检查：列出调用方还没有记下目标 Run 的外部 Update（v1.2.0 留下的操作，或 v1.2.1 上接受后没记下 Run 的操作）。这些操作在 v1.2.2 的操作记录表里没有记录，属于下面的例外；不为空时先让它们在当前版本上完成（调用方 Run 写回结果、投递意图行被删除），再滚动替换。刚发起、还没被目标接受的 Update 同样没有目标 Run，正常流量下也会出现在结果里，它们不属于例外：在没有新外部 Update 的时段执行，或用 `created_at` 只看足够早的行（下例是一小时之前，也可以换成 v1.2.1 全部上线的时刻）。结果应为空：

  ```sql
  SELECT t.run_id, t.scheduled_event_id, t.created_at
  FROM tenuto_run_tasks t
  JOIN tenuto_execution_states s ON s.run_id = t.run_id
  WHERE t.kind = 'external_update'
    AND t.created_at < UTC_TIMESTAMP(3) - INTERVAL 1 HOUR
    AND COALESCE(JSON_UNQUOTE(JSON_EXTRACT(CONVERT(s.open_waits_json USING utf8mb4),
          CONCAT('$."', t.scheduled_event_id, '".child_run_id'))), '') = '';
  ```
- 混跑：下面的去重保证在全部副本都是 v1.2.2 之后成立。滚动期间 v1.2.1 / v1.2.0 副本执行的外部操作不写操作记录、不按旧值比较目标 Run 的记录，仍可能出现修复前的重复投递与重复执行。
- 回滚：可以回滚到 v1.2.1 或 v1.2.0。旧版本启动时对库里多出的迁移 0008 只记警告，表保留、不再写入；回滚期间失去 v1.2.2 的去重保证，之后再升级到 v1.2.2 不需要再执行迁移。旧版本的保留期回收不删这张表：回滚期间被回收的 Run 的行留在表里，重新升级后也不会被删。这些行不影响行为（只有那次外部 Update 的执行者按主键读它，那次操作已经结束），需要清理时在重新升级之后执行：

  ```sql
  DELETE r FROM tenuto_external_update_runs r
  LEFT JOIN tenuto_runs u ON u.id = r.run_id
  WHERE u.id IS NULL;
  ```
- 升级前接受、调用方又没有记下目标 Run 的外部 Update（v1.2.0 留下的操作，v1.2.1 上接受后进程退出或记录事务出错）在表里没有记录：接受它的 Run 结束后，重试会在新的 current Run 上再执行一次 Handler。
- 表的行随接受它的 Run 在保留期删除时一起删除，规模与保留期内的外部 Update 调用次数成正比。接受它的 Run 已被回收、调用方仍没记下目标 Run（记下 Run 的事务持续失败至少一个保留期）时，重试会在新的 current Run 上再执行一次 Handler。

修复：

- v1.2.1 的回归：`runID` 为空的 `workflow.SignalExternalWorkflow` 在解析到的 Run 投递之前结束（完成后启动新 Run、Continue-As-New）时，调用方得到 `SignalExternalWorkflowFailed`（`ExternalWorkflowRequestRejected`），而 current Run 正在运行。v1.2.2 起改投 current Run，没有运行中的 Run 时为 `ExternalWorkflowClosed`；指定 `runID` 的 Signal 遇到同样的情况为 `ExternalWorkflowClosed`。
- 同一次外部操作被两个执行者（快路径、扫描器、其他副本）同时执行时，后到者可能覆盖先到者记下的目标 Run：Signal 被投递两次，或已投递的 Signal 被报成 `ExternalWorkflowClosed`；已接受的 Update 被改记。v1.2.2 起目标 Run 的记录按读到的旧值比较后写，写回 Signal 的失败之前在调用方 state 的锁内核对记录未变。
- 外部 Update 还没有记下接受它的 Run 时（接受后进程退出、记录事务出错、并发执行者的过期快照），重试的 Update-With-Start 只在 current Run 上去重，接受它的 Run 结束后会在新的 current Run 上再执行一次 Handler。v1.2.2 起接受 Update 的事务同时写操作记录，同一次调用至多被一个 Run 接受，不依赖时钟。客户端的 Update-With-Start 不写操作记录。
- 客户端 `UpdateWithStartWorkflow` 与按 Workflow ID（`RunID` 为空）的 `UpdateWorkflow` 行为有变化：Server 在锁外按 Workflow ID 读到的已有 Update 记录，只在那个 Run 仍是 current 时使用。修复前 current 在读取之后换成另一个 Run（上一个 Run 结束、Continue-As-New、Reset）时，Server 返回旧 Run 上的记录，却标成新 Run 的结果（错误的 Run ID 与结果，或一直等到那个 Run 结束）；v1.2.2 起在新的 current Run 上接受这个 Update，Handler 在新 Run 上执行，返回新 Run 的结果。按 `UpdateID` 重试的调用方在这个窗口里可能看到 Handler 在新 Run 上再执行一次，与 Update 的去重范围是一个 Run 的规则一致。

### v1.2.3（无迁移）

没有 schema 迁移与存储格式变化，可以与 v1.2.2 混跑、回滚到 v1.2.2。

- Server 拒绝不认识的 Workflow 命令类型：Workflow Task 以 `bad_command_type` 失败（原因写明命令类型），同批命令都不落库，Run 显示 Blocked 并按退避重试，由认识这个命令的副本提交后继续。之前的版本遇到不认识的命令时提交整个回滚（同批命令都不落库），Workflow Task 保持 started，直到 Workflow Task 超时后重做；不记录失败原因，Run 不显示 Blocked。命令不会丢失，重做的 Workflow Task 由新副本提交时成功，但每次落到旧副本都要等一个 Workflow Task 超时。v1.2.3 起这种情况立即可见（失败原因与 Blocked 状态），重试按退避进行，不再等 Workflow Task 超时。混跑期间落到 v1.2.2 及更早副本的完成请求仍是旧行为，带新命令的 Worker 仍在全部副本升级之后再发布。
- 外部 Update 的目标被 Reset：Reset 把已接受的 Update 搬到新 Run，`workflow.UpdateWithStartWorkflow` 的调用方改在新 Run 上取 Handler 的结果。v1.2.2 及更早的版本返回旧 Run 结束带来的 `AcceptedUpdateCompletedWorkflow`，而 Handler 在新 Run 上照常执行。混跑期间由旧副本执行的等待仍是旧行为。客户端 `UpdateWorkflow` 不变：结果来自请求寻址的 Run。
- `sdk/workflow` 导出错误类型常量 `ErrorTypeExternalWorkflowNotFound`、`ErrorTypeExternalWorkflowClosed`、`ErrorTypeExternalWorkflowRequestRejected`、`ErrorTypeAcceptedUpdateCompletedWorkflow`、`ErrorTypeUnknownUpdate`，与 `workflow.IsApplicationError` 一起使用。编译引用它们的 Workflow 代码需要 v1.2.3 的 SDK；生成器把常量折叠成字符串字面量写进 Program，生成的 Program 在旧版本 Worker 上照常运行。取值与之前的字符串相同，已有代码不用改。

### v1.2.4（无迁移）

没有 schema 迁移，可以与 v1.2.3 混跑、回滚到 v1.2.3。

- History 多两个可选字段：Reset 终止被取代的 Run 时 `WorkflowTerminated.resetRunId`（取代它的新 Run），外部 Update 被接受时 `WorkflowUpdateAccepted.requestId`（外部操作的 request ID）。读 History 的工具按 JSON 忽略未知字段即可；回滚到 v1.2.3 时旧版本忽略它们。
- 外部 Update 的调用方跟随目标 Reset 时只跟随同一次接受。v1.2.3 跟随到“接受过同一个 Update ID”的 Run：按终止原因 `reset` 与 current Run 推断，或取 base 的 `reset_run_id`，会跟到另一次接受——用户以 reason `reset` 终止之后、Reset 排除了这次接受之后、或很晚才观察时，新 Run 上之后用同一个 Update ID 接受的请求（客户端 Update 或另一个调用方）的结果被当成这次的结果。v1.2.4 的规则：调用方只跟随同一次接受（v1.2.4 起）：绑定的 Run 被 Reset 终止时，调用方取这个 Run 的 `WorkflowTerminated.resetRunId`（取代它的新 Run）走一步，新 Run 上这个 Update ID 的 `WorkflowUpdateAccepted` 与绑定 Run 上的那条带同一个非空 `requestId`（外部操作的 request ID，Reset 原样复制这条事件）时改绑到新 Run、在它上面取结果；新 Run 又被 Reset 时同样再走一步。其余情况调用方得到绑定 Run 的 `AcceptedUpdateCompletedWorkflow`，不会拿到另一次接受的结果：绑定的 Run 不是被 Reset 终止的（完成、失败、Continue-As-New、用户终止——reason 写成 `reset` 也一样——或结束之后才被 Reset）；Reset 没有把这次接受带进新 Run（重置点在接受之前且排除 `update`，或新 Run 从不含这次接受的 base 分叉），之后在新 Run 上用同一个 Update ID 接受的请求不算；接受事件没有 `requestId`（调用方用同一个 Update ID 加入了客户端 Update 的接受，或接受写于 v1.2.4 之前）。多个调用方用同一个 Update ID 加入另一个外部调用方的接受时，随这次接受一起跟随。
- 升级前已接受的外部 Update 没有 `requestId`：它们的目标之后被 Reset 时调用方不跟随，得到 `AcceptedUpdateCompletedWorkflow`，与 v1.2.2 的行为相同。混跑期间由 v1.2.3 副本接受的 Update 同样没有 `requestId`；由 v1.2.3 副本执行的 Reset 不写 `resetRunId`，v1.2.4 的等待方遇到这样终止的 Run 同样不跟随；由 v1.2.3 副本执行的等待仍按旧规则跟随，全部副本升级之后才完全按新规则。
- `runID` 为空的 `workflow.SignalExternalWorkflow`：Server 先读 current 指针、再读那个 Run，两次读之间目标 Continue-As-New 或被 Reset 时读到的 Run 已结束，v1.2.3 及之前把这个 Signal 判为 `ExternalWorkflowClosed`，而 current Run 正在运行。v1.2.4 起重新解析，同一个已结束的 Run 连续两次是 current 才判定已结束。目标正在关闭（`workflow is closing`）时稍等后重新解析，不再交给扫描器、约 30 秒后才重试。

### v1.2.5（无迁移）

- 多个接收方同时等待同一个 Channel 时（例如多个协程各自 `NewSelector` → `AddReceive(ch)` → `Select` 的 worker 池，生产者连续 `Send` 几个值），v1.2.4 及更早的 Worker 会让后交付的值覆盖先交付的：被覆盖的值丢失，等它的接收方永远阻塞，或者 Workflow 在丢值后照常完成。v1.2.5 把交付的值按顺序排队，每个值恰好被一个接收方取走。
- 重放兼容：只有一个待取值的执行（单个 Selector、普通 `Receive`、两者混用且没有连续交付）重放结果不变。在旧 Worker 上已经丢过值的 Run，在 v1.2.5 Worker 上重放时：丢值改变了之后记下的命令的，报 non-determinism；已经完成的 Run 重放不报错（完成结果不参与重放比对）；因丢值卡住、之后没有再记命令的 Run 可能直接继续执行。用到上述写法的 Workflow，升级 Worker 前让这些 Run 在旧版本上跑完；新旧 Worker 混跑期间同样有这个风险。
- `workflow.Channel` 可以放进 slice、作为函数参数；不能作为 map 的值。

### v1.2.6（无迁移）

没有 schema 迁移与存储格式变化，可以与 v1.2.5 混跑、回滚到 v1.2.5。

#### 外部 Workflow 操作的结果只决定一次

修复：`workflow.SignalExternalWorkflow` 与 `workflow.UpdateWithStartWorkflow` 的调用方可能收到失败，而目标实际收到了 Signal 或执行了 Update。

- Signal：调用方的 Workflow Task 正在处理时（结果进缓冲区，Workflow Task 完成时才写进 History），v1.2.5 写回 `SignalExternalWorkflowFailed`（目标当时没有运行中的 Run）之后，这次操作在 flush 之前仍显示为未完成；目标随后有了运行中的 Run 时，另一个执行者（扫描器、进程重启后的重试、另一个副本）照常投递。调用方 History 里是失败，目标收到了 Signal。
- Update：同样的窗口里写回请求失败（例如目标类型当时没有登记）之后，另一个执行者启动目标并让它接受这个 Update，Handler 照常执行，调用方得到 `ExternalWorkflowRequestRejected`。结果直接写进 History 时也有这个问题：执行者读完调用方 state 之后停顿，在别的执行者写回失败之后才执行 Update-With-Start。反过来，Update 已被另一个执行者接受、还没记下目标 Run 时，请求失败仍可能写回。
- v1.2.6 起结果在写回它的事务里决定：结果进缓冲区时这次操作立即结束，之后的执行者不再绑定目标、不再投递。Update 的请求失败与目标接受 Update 在同一张操作记录表（`tenuto_external_update_runs`）里争同一个主键：写回失败的事务以调用方 Run 写下这次操作的记录，之后的 Update-With-Start 在接受它的事务里撞上这条记录而回滚；已被接受时失败不写，调用方改在接受它的 Run 上取结果。表结构不变，这些行随调用方 Run 在保留期删除。
- 调用方 Workflow Task 处理期间写回的外部操作结果，写回时就从 Run 的等待列表（`currentWaiting`）里移除，不再等到 Workflow Task 完成。

混跑：

- v1.2.6 副本写回的结果对 v1.2.5 副本同样生效：v1.2.5 的执行者读到这次操作已结束，或者绑定目标的事务读到操作已结束而停止；v1.2.5 副本让目标接受 Update 的事务撞上 v1.2.6 写下的记录同样回滚。v1.2.5 把这条记录当作接受它的 Run，绑定时读到操作已结束，不再执行。
- v1.2.5 副本写回的结果仍是旧行为：缓冲区里的结果在 flush 之前不关闭操作，Update 的请求失败不写记录。这些操作仍可能出现上面的问题，全部副本升级、v1.2.5 写进缓冲区的结果 flush 之后才完全按新规则。

回滚：可以回滚到 v1.2.5。v1.2.6 写下的失败记录留在表里，v1.2.5 读到它时同样停止（操作已有结果）；保留期回收照常按调用方 Run 删除它们。回滚之后恢复 v1.2.5 的行为。

#### 生成器

生成器的修复不改变 Program 格式与 History。下面几种 v1.0.0 写法的包在 v1.1.0 起用生成器重新生成后不能编译或生成失败（v1.1.0 开始给每个 `@Workflow` 生成子 Workflow 桥），v1.2.6 修复；重新生成后已经能编译的包，产物与 Program 不变。

- 输入输出类型来自目录名与包名不同的包（`go-dto/` 里的 `package dto`、以 `/v2` 结尾的模块根）：桥文件缺少这个导入，报 `undefined: dto`。v1.2.6 按真实包名导入。父 Workflow 用 `pkg.ExecuteXxxChild` 调用这样的包（不写别名导入）时调用没有被改写，报 `the package is not bound by the host`，同样修复。
- 包里已有与子 Workflow 桥同名的函数（自己写的 `ExecuteXxxChild` helper）：桥重复声明。v1.2.6 不生成这个桥，生成器打出 `warning:` 说明原因，调用这个名字的代码使用自己的函数。
- 类型来自自己名为 `activity`、`workflow`、`context` 的包：桥文件里的导入名与 SDK 冲突。v1.2.6 给 SDK 的导入换名（`tenutoactivity`、`tenutoworkflow`、`stdcontext`）。
- 子 Workflow 的输入输出类型在没有契约的 DTO 包里：父 Workflow 调用桥时生成失败，报错文本错乱。v1.2.6 按父 Workflow 文件自己的导入解析类型；没有导入时报出类型写法与包路径。
- 只给源码、不给包目录的生成（`sdkgen.GenerateFromSource` 不设 `Dir`，demo 与 console 的在线生成走这条路）：取 SDK 常量的常量（`const notFound = workflow.ErrorTypeExternalWorkflowNotFound`、`const p = workflow.ParentClosePolicyAbandon`，包级或函数内）生成成功，运行时报 `E_SYMBOL variable path "notFound" not found`。v1.2.6 在生成期折叠它们；算不出值的常量（类型是其他包的具名类型、值不是直接取 SDK 常量）在生成期报 `file:line`。按包目录生成（`tenuto-workflow-gen generate`）一直按值折叠，不受影响。
- Go Client：v1.2.1 给 `client.Client` 增加的 `SignalWorkflowWithOptions` 与 `SignalWithStartWorkflowWithOptions` 保留。`client.Client` 只由 `client.Dial` 返回的实现实现，之后的版本可能再增加方法；测试里的 fake 与 mock 嵌入 `client.Client`、只覆盖用到的方法，见 [Go Client](/sdk/client#测试替身)。

### v1.2.7（无迁移）

没有 schema 迁移与存储格式变化，可以与 v1.2.6 混跑、回滚到 v1.2.6。

只改变日志：Server 自己打开的 gorm 句柄（Workflow 库、TaskQ 库、`migrate`）的日志改写入 `telemetry.Providers.Logger`（v1.2.6 及更早由 gorm 缺省 logger 直接打到 stdout，绕过 OpenTelemetry）。

- `record not found` 不再记录。v1.2.6 在 TaskQ 分区配置行不存在时每 10 s 打一条。
- SQL 错误记 `ERROR`、超过 200 ms 的查询记 `WARN`，消息都是 `SQL executed`，SQL 在 `trace.sql` 字段，只带占位符、不带参数值。按 gorm 原文本格式（`[200.123ms] [rows:1] SELECT ...`）匹配的日志告警需要改为匹配这条 JSON 记录。
- 经 `app.WithDatabase` / `app.WithTaskQDatabase` 注入的句柄不变，仍用调用方的 gorm Logger。嵌入服务传入 Logger 的写法见[部署 Tenuto Server](/deploy/server#嵌入其他-go-服务)。

### v1.2.8（迁移 `0009_schedule_last_workflow_id`）

先用 v1.2.8 的二进制执行 `tenuto-server migrate`，再按上文的顺序升级：先全部 Server，再独立部署的 Workflow Worker，然后是使用 Client 的业务服务与 Activity Worker，最后是配套的 Console 与 replay WASM。库没有执行迁移时 v1.2.8 副本启动失败。下面有几项修复改变了 Workflow 代码的重放结果，升级 Workflow Worker 之前先处理存量 Run。

#### 迁移 0009

`tenuto_schedules` 增加 `last_workflow_id`，并从 `last_run_id` 与仍在运行的 Run 回填。`SKIP` 的 Schedule 用它找上一次启动的执行链，保留期回收了那条链较早的几代之后仍然找得到。

- 耗时：加列只涉及 `tenuto_schedules`（每个 Schedule 一行），MySQL 8.0.29 起不重建表。回填读取 `tenuto_runs` 里运行中的 Run，执行期间短暂锁住这些行。5000 个 Schedule、10 万个 Run（其中 5 万个运行中）实测约 0.1 秒。
- 等锁：有事务或备份正在读 `tenuto_schedules` 时加列要等它结束，最多等 10 秒，期间 Schedule 的读写排队；超时后重新执行 `migrate`，见[数据库 Schema](/deploy/server#数据库-schema)。
- 混跑：v1.2.7 副本不读写这一列，迁移之后照常运行。它启动 Run 时没有新的互斥，`SKIP` 的保证在全部副本升级之后成立。
- 回滚：可以回滚到 v1.2.7，它启动时对迁移 0009 只记警告；回滚期间失去这项保证。
- 滚动期间（或回滚期间）由 v1.2.7 副本启动的执行链，运行时间超过保留期，或者启动之后副本退出、没有写成记录时，v1.2.8 找不到它，会并行启动第二条。在全部副本升级之后执行一次下面的语句即可纳入保证，可以重复执行：

  ```sql
  UPDATE tenuto_schedules s
    JOIN (
      SELECT namespace, SUBSTRING(workflow_id, 10, CHAR_LENGTH(workflow_id) - 30) AS schedule_id, MAX(workflow_id) AS workflow_id
        FROM tenuto_runs
       WHERE status = 'running' AND is_current AND workflow_id LIKE 'schedule-%Z' AND CHAR_LENGTH(workflow_id) > 30
       GROUP BY namespace, schedule_id
    ) r ON r.namespace = s.namespace AND r.schedule_id = s.id
     SET s.last_workflow_id = r.workflow_id
   WHERE s.last_workflow_id <> r.workflow_id;
  ```

#### 改变重放结果的修复

没有兼容开关。升级时还没结束、History 里已经走过下面写法的 Run，在 v1.2.8 上重放时报非确定性错误：Workflow Task 失败，Run 显示 Blocked 并按退避重试，不再前进。内嵌部署里 Workflow Worker 就是 Server 副本。已经结束的 Run 不受影响。

| 写法 | 修复后的行为 |
| --- | --- |
| 一条协程调用 `cancel()`，另一条协程用 `Selector` 等这个作用域里的 Future，旧版本在当时没有唤醒它（之后靠别的事件唤醒，或一直卡住），唤醒后它会发出命令 | `cancel()` 所在的 Workflow Task 里就唤醒 |
| 用显式 `ActivityID` 调度 Activity，在同一个 Workflow Task 里 `cancel()` 它，再用同一个 `ActivityID` 调度一次；Run 之后在另一个 Worker 上（或 Worker 重启后）重放过。旧版本重放时第二次调用收不到结果，协程一直等待 | 第二次调用收到结果，继续执行 |
| `Selector` 等两个以上的分支（Activity、子 Workflow、外部操作的 Future，Signal，`ctx.Done()`；没有 `ctx.Done()` 也算），其中一个的结果或 Signal 与 Run 的取消请求落在同一个 Workflow Task | 按事件到达的先后选中：结果或 Signal 先到时选中它，取消请求先到时按取消处理 |
| Update 的返回值里有带 `omitempty` 的字段，值是指向 `false`、`0`、`""` 的指针（`v1`）、装着这类零值的 `any`（`v1`、`v2`），或非 nil 的空 slice、空 map | 按 `encoding/json` 的规则编码：指针与 `any` 只有 nil 才省略（`false`、`0`、`""` 保留），空 slice 与空 map 省略 |
| 载荷（Workflow 输入、Update 参数、Signal、Activity 与子 Workflow 的结果）里的 JSON 键与结构体字段名只有大小写不同，例如 `{"name":"a"}` 解进没有 tag 的 `Name`，代码按这个字段的值决定后续命令 | 与 `encoding/json` 一样匹配到字段；之前这个字段是零值。值的类型与字段不符时解码报错 |
| `workflow.New*ApplicationError`、`NewCanceledError` 的 detail 编码不了（例如 `+Inf`），代码按这个错误的 `Type` 或文案分支，或把它作为 Workflow 结果返回 | 保留 message、`Type` 与是否可重试，去掉 details 与 cause；之前变成可重试的 `DataConversionError` |

`omitempty` 一行的编码规则同样作用于 Activity 输入、子 Workflow 输入与 Workflow 结果：升级后下游收到的 JSON 按上表变化。

下面的写法同样在 Workflow Worker 升级后改变结果，代码按这个结果决定后续命令时，存量 Run 重放失败：

| 写法 | v1.2.7 | v1.2.8 |
| --- | --- | --- |
| `v1`：结构体或指向结构体的指针存进 `[]any`、`map[string]any`，取出后断言、type switch 或比较 | 丢失类型，断言不成立 | 断言回自己的类型成立 |
| `v1`：两个内容相同的 `error` 用 `==`、`switch` 比较 | 相等 | 同一个 error 才相等 |
| 函数返回的 nil `error` 装进 `any`，再断言成 `error` 或 type switch | 断言成立，命中 `case error` | 断言不成立，命中 `case nil` |
| nil 指针装进 `any`，再 type switch | 命中 `case nil` | 命中 `case *T` |
| `v1`：`l, _ := x.(Order)` 断言失败后比较 `l == Order{}` | `false` | `true` |
| 把指针变量或指针字段传给 `Get`、`Receive` | 写入丢失 | 写回指针指向的变量 |
| `&x` 传给形参类型为 `any` 的同包函数，函数内断言成 `*T` 后读写 | 断言不成立 | 断言成立，写入 `x` |
| 对同一个失败的 Future 两次 `Get`，用 `==` 比较两个 error | 不相等 | 相等 |
| Update 的返回值或应用错误的 details 里有 `[]uint8` 或具名 `uint8` slice | 数字数组 `[1,2,3]` | base64 字符串 `"AQID"`，与 `encoding/json` 相同 |

`[]uint8` 的编码变化同样作用于 Activity 输入、子 Workflow 输入、发往外部 Workflow 的 Signal、`SideEffect` 记录与 Workflow 结果。Go 的 `[]byte` 字段两种形态都能解码；用其他语言读取这些载荷的下游要改为读 base64。

用 v1.2.8 生成的 Program 在全部 Workflow Worker 升级之后再发布：其中一部分写法（例如 `f()[1:]`、指针形参写回）在 v1.2.7 的 Worker 上执行失败。

生成器的修复只作用于用 v1.2.8 重新生成的 Program。已经发布的 Program 不变；源码含下面写法时，重新生成得到新的内容版本，`auto_upgrade` 的运行中 Run 换到新 Program 后按新结果重放，发布前用 `workflow.GetVersion` 保护，或让这个 Workflow 使用 `pinned`：

| 写法 | v1.2.7 生成的 Program | v1.2.8 |
| --- | --- | --- |
| 复合赋值、`++`、`--` 的下标或右侧含函数调用：`xs[next()] += 1`、`total += add()`（`add` 改写 `total`） | 下标求值两次；左侧取调用之前的值 | 下标求值一次，先执行调用 |
| `xs = append(xs, f())`，`f` 也改写 `xs`；`append` 的实参读取 `xs` 自身（`append(xs, 1, len(xs))`）；`a[f()], b = g()` | 丢失 `f` 的改写；后面的实参读到已追加的元素；次序不同 | 与 Go 相同 |
| 同一条语句里先读变量、字段或元素，后面的函数调用改写它：`return out, fut.Get(ctx, &out)`、`a, b := total, add(5)`、`f(n, inc())`、`[]int{n, inc()}`、`if out.N < bump(&out)`、`for i < limit && limit > shrink()` | 读到调用之前的值 | 读到调用之后的值 |
| 结构体字面量里两个以上字段的函数调用有副作用：`Row{B: next(), A: next()}` | 按字段名次序调用 | 按源码次序调用 |
| 三段式 `for` 的循环体顶层重新声明循环变量：`for i := 0; i < 3; i++ { i := i * 10; ... }` | 写回循环计数器，循环次数不同 | 循环体里是新变量 |
| 闭包（含 `defer` 的闭包）引用外层变量，同一个块在闭包之后声明同名变量；`undo := func() { undo(); ... }` 里调用外层的 `undo` | 闭包读写后声明的变量 | 闭包读写外层变量 |
| `var x, y = 1, x`，第二个值读外层的 `x` | 读到新声明的 `x` | 读到外层的 `x` |
| 调用桥新建的变量与实参引用的外层变量同名：`if page, err := CallList(ctx, Req{Token: page.Next}, opts); err == nil { ... }`、内层块里的 `out, err := CallCharge(ctx, Req{ID: out.ID}, opts)` | Activity 收到新变量的零值；两个变量类型不同时报 `E_TYPE` | Activity 收到外层变量的值 |
| 切片表达式的操作数是函数调用：`f()[1:]`、`copy(f()[1:], src)` | `f` 执行两次 | `f` 执行一次 |
| `v1`：裸块 `{ ... }` 里声明与外层同名的变量；`v1`、`v2`：只有 `default` 的 `switch` 里声明同名变量 | 改写外层变量 | 块内是新变量 |
| `v1`：nil 指针装进 `any`，再写 `x == nil` 或 `switch x { case nil: }` | 等于 nil | 不等于 nil |
| `any` 断言或 type switch 成 `byte`、`rune` | 不成立 | 与 `uint8`、`int32` 相同 |
| 局部变量、形参、函数与内建函数、`true` / `false` / `nil`、预声明类型同名：`len := func(s string) int {...}` | 调用内建函数 | 调用本地声明 |

`copy` 的目标是 `b[2:]`、`o.Data`，`defer delete(...)`，值为函数、slice、map 的 map，`make([]byte, n)`，经指针形参写回，`map[string]error`、`[]error{err, nil}`，以及 `[]byte` 载荷字段，在 v1.2.7 上生成失败或运行时失败（Run Blocked 或失败）；升级后可以使用，因此 Blocked 的 Run 继续执行。

不兼容的 Run 不会在升级时立即显示出来：它要等下一个事件（Activity 结果、Timer、Signal）触发 Workflow Task，重放失败之后才显示 Blocked。等待 30 天 Timer 的 Run 可能 30 天后才停住，升级之后持续监控 Blocked，见[告警建议](/operations/observability#告警建议)。

处理办法：

- **升级前**：按源码找出命中上表的 Workflow，让它们运行中的 Run 在旧版本上结束后再升级。用[重放检查](/operations/replay-check#升级-tenuto-版本)确认哪些 Run 会停住；Query 与 Console Trace 的重放不做命令比对。
- **新旧 Worker 不混跑**：滚动升级期间同一个 Run 的 Workflow Task 会在两种 Worker 之间切换，新启动的 Run 也可能命中。先停掉全部旧 Workflow Worker 再启动新的（内嵌部署是一次性替换全部 Server 副本），或在低峰一次性替换。停机期间 Workflow Task 留在队列里。
- **已经停住的 Run**：用 [Reset](/operations/reset) 回到第一个 Workflow Task，或终止后重新启动。

  ```go
  newRunID, err := c.ResetWorkflowExecution(ctx, client.ResetWorkflowExecutionOptions{
      WorkflowID: workflowID,
      RunID:      runID,
      Reason:     "v1.2.8 replay mismatch",
      ResetType:  client.ResetTypeFirstWorkflowTask,
      RequestID:  "v128-" + runID,
  })
  ```

  Reset 创建新 Run 并终止原 Run，第一个 Workflow Task 之后的步骤全部重新执行：Activity、子 Workflow、发往其他 Workflow 的 Signal 与 Update 都会再发生一次，执行前确认它们幂等。外部发来的 Signal 与 Update 缺省重新应用到新 Run。

回滚到 v1.2.7 有同样的问题：在 v1.2.8 上走过上表写法的 Run，以及用过超长缺省 ID（见下文修复列表）的 Run，在 v1.2.7 上重放失败。用 `UpdateWithStart` 启动、第一个 Workflow Task 的 History 里有 `UpdatesFirst` Marker 的 Run 也一样，回滚前让它们结束。v1.2.8 能记下超出 64 位整数范围的整数值 `float64`（例如 Activity 返回 `1e20`），v1.2.7 解码不了这种 History，这些 Run 回滚后读不出来，重新升级后恢复。

#### 对外行为变化

| 变化 | 生效于 | 要做的动作 |
| --- | --- | --- |
| Update 结果与应用错误 details 解进 `any`、`map[string]any`、嵌套 map、命名 map 类型时，整数是 `int64`（超过 `int64` 的是 `uint64`），之前是 `float64` 或 `json.Number` | 业务服务升级 SDK | 把 `.(float64)`、`.(json.Number)` 断言改为 `.(int64)` |
| `reset`、`reset-activity`、`set-policy`、`activity-states`、`get-config` 同时给出 `workflow_id` 与 `run_id` 而两者不匹配时返回 404，不再对 `run_id` 执行 | Server；Go SDK 调用方同时要升级 SDK（旧 SDK 在给了 `RunID` 时不发送 `workflow_id`） | 修正配错 ID 的调用方 |
| `start-batch` 请求体里有不认识的字段（例如 `filter.workflow_type`）时返回 400，之前忽略该字段、按其余条件执行 | Server | 去掉多余字段；过滤条件见 [Batch Operation](/operations/batch-operations#选择哪些-run) |
| 网关用 301 / 302 / 303 把 SDK 的请求重定向成 GET 时，SDK 返回错误；不带返回体的调用收到非 JSON 的 2xx 应答时也返回错误。之前 `Signal`、`Cancel`、`Terminate` 等返回成功而请求没有送达 | 业务服务与 Worker 升级 SDK | 检查网关的认证配置 |
| 取消排队中或退避中的 Activity、并在同一个 Workflow Task 里以完成、取消或 Continue-As-New 结束 Run 时，History 有 `ActivityCancelRequested`，没有 `ActivityCancelled` | Server | 依赖这个事件的读取方改看 Run 的终态 |
| Continue-As-New 换成另一个 Workflow Type 时，来自定义的版本策略、目标 Worker 与 `original_workflow_config_version` 按新类型取值；`set-policy` 设置的策略沿用。只影响升级后执行的 Continue-As-New | Server | 无 |
| Run 结束后用同一个 request ID 重发 Signal，返回第一次的结果，之前返回 400 | Server | 无 |
| `app`、`heartbeat_ttl`、`reset_type` 超过 64 字符，`weight` 超出 32 位整数，领取任务的 Worker identity 或 build id 超过 191 字符时返回 400（MySQL 后端之前应答 500）；`worker.New` 遇到超长的 identity、build id 直接报错 | Server；Worker 升级 SDK | 缩短超长的值 |
| 原来无提示卡住的 Run（代码改动后重放走到 `ContinueAsNew`）显示非确定性错误 | Workflow Worker | 按[确定性约束](/develop/determinism)修复代码 |
| 排队或退避中的 Activity 让取消无法生效的 Run，升级后自动以 canceled 结束 | Server | 无 |
| Workflow 接触的类型里有 `json.Number` 或实现了 `MarshalText` / `UnmarshalText` 的类型时，生成失败并报出类型路径。之前生成成功，载荷按 Go 的底层类型编码，与 `encoding/json` 不同 | 用 v1.2.8 重新生成 | `json.Number` 改成 `int64`、`float64` 或 `string`；其余改成 `string`，在 Activity 里转换 |
| 包里的手写代码与其他代码生成器（mock、gorm 等）的过时产物对不上时，生成失败并报出手写代码的位置。之前跳过这类错误 | 用 v1.2.8 重新生成 | 先运行其他生成器，再运行 `tenuto-workflow-gen` |
| 包里有类型错误时 `tenuto-workflow-gen` 报出位置、以退出码 1 结束，`workflow.json` 保持不变。之前以 0 退出并写出新的 `workflow.json`，见[运行生成](/develop/code-generation#在-tenuto-仓库中) | 用 v1.2.8 重新生成 | 修正报出的类型错误 |

#### 其他修复

- `-lang=v2`：元素是 `time.Duration` 的 slice 与 map（`[]time.Duration{time.Second, in.Wait}`、`map[string]time.Duration`、`map[int]time.Duration`）在构造或取值后运算时报 `E_TYPE`，Run Blocked。重新生成后与 Go 相同；`map[int]time.Duration` 等整数 key 的 map 还需要 Workflow Worker 先升级到 v1.2.8。
- `UpdateWithStart` 启动的 Run，主流程登记 Handler 后不阻塞就返回或 Continue-As-New 时，Update 随 Run 结束而失败，或者返回成功而 Handler 改写的状态没有进入结果与下一代的输入。现在 Handler 先运行到阻塞点，History 记一条 `UpdatesFirst` Marker。主流程会阻塞的 Run 执行次序不变，存量 Run 的重放不受影响，见 [Handler 缺失](/develop/updates#handler-缺失)。
- `workflow.GetInfo(ctx)` 的 `GetContinueAsNewSuggested()`、`GetCurrentHistoryLength()`、`GetCurrentHistorySize()` 在 `tenuto-workflow-gen` 里报 `not bound by the host`，只能读字段。现在按文档的写法生成，`workflow.Info` 也可以传给同包函数。读取 `ContinueAsNewReasons` 之前能生成、执行时 Workflow Task 失败，现在生成时报错。调用 `GetInfo` 的 Workflow 重新生成后内容版本改变：类型表不再收录 `protocol.WorkflowInfo`，语句相同，运行中的 Run 换到新 Program 后重放结果相同。
- Program 引用 `workflow.ErrCanceled` 时 Console 的 Trace 报 `already registered`，整个回放失败；Worker 执行不受影响。
- `SKIP` 的 Schedule 在三种情况下并行启动第二条执行链：上一条链的第一代被保留期回收、启动之后没有写成记录、手动触发与到期触发同时发生。启动与记录现在在同一个事务里提交，并发触发时 `run_count` 不再少计。
- `SKIP` 的 Schedule 到期时读取上一次 Run 的状态失败一次（例如数据库连接断开），这个到期点就被跳过，没有计数。现在退避重试；手动触发返回读取错误，之前返回 409。
- 经 HTTP/2 访问 Server 时，流被重置或收到 `GOAWAY` 的调用不重试。
- 连接失效而没有关闭时，Worker 的长轮询、上报与路由心跳一直停在上面，Worker 不再领取任务。现在可以重发的请求有应答上限，到期后换连接重发，正在执行的 Activity 的结果与心跳在各自的期限之内送达，见[瞬时错误与重试](/sdk/client#瞬时错误与重试)。
- Activity 复用同一个 map 上报心跳时，Worker 可能以 `concurrent map read and map write` 崩溃。现在 `RecordHeartbeat` 返回之前就复制 details。
- 开始 Activity 的请求在连接中断后重发，与原请求同时到达 Server 时，Worker 可能放弃这个 attempt，等到 StartToClose 超时才重跑。现在两个请求得到相同的开始结果。
- Worker 确认 Activity 任务的请求不通时，Activity 函数最多晚 5 秒才开始，Start-To-Close 短的 Attempt 因此超时。现在确认与执行同时进行。
- Activity 输入与心跳详情合计超过 4 MiB 时，确认与退回任务的请求被 413 拒绝，任务反复投递。现在这两个请求不带载荷。
- 并发的 Worker 几乎每个请求都新建连接，满载时每个 Activity 约 5 条。现在复用空闲连接。
- 数据库连接还在但不再应答时，Server 收到 `SIGTERM` 后超过 90 秒不退出。现在各组件最多用 15 秒停止，部署平台的终止宽限期要相应调整，见[优雅退出](/deploy/server#优雅退出)。
- 刚停止或崩溃的副本还在成员表里时（最后一次心跳之后 20 秒内），新启动的 Server 可能报 `initialize TaskQ queue ... connection refused` 并退出。现在它重试到 `WORKFLOW_STARTUP_TIMEOUT`（缺省 30 秒）。
- 内嵌部署停机时若有 TaskQ 请求还在途中，已停止的实例可能继续占着分区锁，直到进程退出，这期间该分区的任务由到期扫描补投。现在停止之后不再取得分区。
- `SignalWithStart`、`UpdateWithStart` 与同一 Workflow ID 的另一个启动请求并发时返回 409、Signal 或 Update 没有写入。
- 对已请求过取消的 Run 只按 Workflow ID 重复取消时，History 多记 `WorkflowCancellationRequested`。
- MySQL 后端的 Schedule 输入里超过 2^53 的整数在触发时变成别的值；Console 的 Start、Signal、Schedule、Query 表单提交时改掉这类整数。已经启动的 Run 保留原来的输入。
- 超出 64 位整数范围、绝对值小于 1e21 的整数值 `float64`（例如 Activity 结果里的 `1e20`）编码失败，Activity 反复执行。
- UpdateID 接近 191 字符时，Handler 里 Activity、Timer、子 Workflow 等的缺省 ID 超长，Workflow Task 反复失败。超长的缺省 ID 现在用协程路径的哈希代替路径部分。
- 对同一个失败的 Future 调用两次 `Get`，得到的两个 error 用 `==` 比较为 `false`。现在返回同一个 error，与 Go 相同。
- MySQL + TaskQ 下 Activity 输入加心跳详情超过 4 MiB 时重试任务投不出去，Run 一直 running。TaskQ 单条消息上限现在是 16 MiB；外置 matching 要做同样配置，见[容量限制](/operations/capacity-limits#载荷大小)。
- 超过 4 MiB 的 Activity 失败上报被丢弃，或 detail 不能编码成 JSON 时丢失 `Type` 与 `NonRetryable`，不可重试的失败因此重跑。现在去掉 details 与 cause 后上报，见[容量限制](/operations/capacity-limits#载荷大小)。
- 超过 1024 字符的换版失败原因与配置错误写不进数据库，现在截短保存。
- 迁移的第一条语句失败后 `tenuto-server migrate` 无法续跑。
- `list-schedules` 给负的 `offset` 或超大的 `limit` 时应答 500。
- Console Trace 里结构体变量显示 `{}`、超过 2^53 的整数走错分支、有类型的入参在变量 `input` 里显示成别的整数；Event History 里外部 Signal / Update 事件缺少来源 Workflow Task 链接。
- Console 把 Run 输入、结果、事件、Query 与 Update 结果里超过 2^53 的整数显示、复制、导出成别的值。现在与原文逐字相同。
- 最后一个 Workflow Task 还没完成时，Trace 对其中还没有记录的 `SideEffect`、`GetVersion`、`RandomUUID` 等报 `no cached marker`。现在停在该调用处，状态为 running。
- 等待定时器、Signal、子 Workflow、Channel 或 Selector 的运行中 Run，Trace 右上角显示 `completed`。现在显示 `running`，并写明每条执行线在等什么。
- Console 连不上 Server 时提示的是构建期地址。现在显示运行时配置的地址，构建 Console 不再需要 Server 地址。

### v1.2.9（迁移 `0010_run_header`）

先执行 `tenuto-server migrate`，再升级全部 Server，然后升级 Activity Worker，最后让启动 Workflow 的服务登记 [`ContextPropagator`](/develop/context-propagation)。不登记时行为不变。

- 迁移 0010 给 `tenuto_runs` 与 `tenuto_schedules` 各加一列可空的 `header_json`，在表的末尾，MySQL 8.0.12 起不重建表。它要等正在使用这两张表的事务结束，最多等 10 秒，超时后重新执行 `migrate`，见[数据库 Schema](/deploy/server#数据库-schema)。
- 混跑：v1.2.8 副本忽略请求里的 `header`，由它启动、接续或重试的 Run 不带这些值；v1.2.8 的 Worker 忽略 Task 里的 `header`。所以全部 Server 与 Activity Worker 升级之后再登记。
- 升级之前启动的 Run 没有这些值，`Extract` 收到空的 `header`。`Extract` 对缺少的键返回错误时，这些 Run 的 Activity 会一直失败：先让它们结束，再启用这项检查。
- 回滚：可以回滚到 v1.2.8，它启动时对迁移 0010 只记警告。回滚之后，已经带着这些值的 Run 也受影响：v1.2.8 派发的 Activity（含重试）不带它们，v1.2.8 产生的接续、重试、reset 与子 Run 永久丢失它们，再次升级也不会恢复。回滚之前先让依赖这些值的 Run 结束，或让 `Extract` 在缺少必需的键时返回错误，避免 Activity 以空租户执行。
- 新函数 `workflow.AllHandlersFinished` 与 `workflow.WithActivityOptions` 由 Workflow Worker 执行：全部 Workflow Worker 升级之后，再发布用到它们的 Workflow。v1.2.8 的 Worker 领到这样的 Workflow Task 时失败、按退避重试，由升级后的 Worker 领走后继续。已有的 Workflow 不受影响。
- 修复：Workflow 函数里给 `ctx` 赋值（`ctx, cancel := workflow.WithCancel(ctx)`）在运行时以 `cannot assign to read-only variable "ctx"` 失败。现在可以赋值，需要升级 Workflow Worker。
- 修复：桥调用的 `ctx` 实参是表达式时（`act.CallCharge(next(), in)`），表达式执行两次，副作用也发生两次。现在与 Go 相同，只求值一次；用新的生成器重新生成后生效，Workflow 的内容版本随之改变，命令顺序不变。
- 生成器拒绝 `workflow.Context` 形参不叫 `ctx` 的 Workflow：它在运行时第一次使用这个变量时就失败。
- 修复：派发 Activity 时读取 Run 失败一次（例如数据库连接断开），任务照样投出，`activity.GetInfo(ctx)` 的 `WorkflowID`、`WorkflowType` 为空。现在由到期扫描重投。
- 修复：内存后端（`WORKFLOW_BACKEND=memory`）重投 Worker 退回的 Activity 时丢失输入。
- 超过 64 位的整数与位数超出 `float64` 的小数原样保存（见[数字精度](/concepts/payloads#数字精度)）。旧版本拒绝超过 64 位的整数，并把这类小数改写成 `float64`。全部 Server 与 Worker 升级完成之后再发送这样的值；发送之后不能回滚到旧版本。
- 按值存放的 `big.Int` 从编码成 `{}` 改为编码成数字，升级发送方即生效。
- 新字段 `client.Options.JSONUnmarshalers` 登记接口类型的解码函数，不登记时行为不变。
- 自带 JSON 或文本编码的类型与有方法的接口可以经过 Workflow（见[不透明值与内置数值类型](/develop/go-subset#不透明值与内置数值类型)）。按顺序升级：全部 Server，然后全部 Worker，最后发布用到这些类型的 Workflow。它们生成 `wlang/program/v3`：旧 Server 拒绝登记，旧 Worker 领不到这样的任务（任务留在队列里等新 Worker，其他 Workflow 照常执行），旧版本的 Trace 回放与 `tenuto-cluster` 检查拒绝这样的 Program。发布之后不能回滚到旧 Server：它读不了超过 64 位的数字与 v3 Program。其余 Workflow 的产物逐字节不变。
- 只实现了 `UnmarshalJSON` / `UnmarshalText`（没有对应编码方法）的具名类型，wire 指纹从按结构计算改为 `json` 标量。新 Server 对照契约时，任一侧是 `json` 的位置不判定，已登记的 Workflow 与升级后的 Worker 照常配合；全部 Server 升级之后再升级用到这种类型的 Worker，旧 Server 会以 `contract mismatch` 拒绝它领取。
- 新功能[声明类型](/develop/go-subset#调用自己类型的方法)：Workflow 调用业务类型的方法。顺序是：升级全部 Server 并在 `app.Run` 里传 `app.WithTypes(...)`，升级全部 Workflow Worker 并设置 `worker.Options.WorkflowTypes`，最后发布调用这些方法的 Workflow。少登记类型的 Server 拒绝注册这样的 Workflow，artifacts 目录里已有它的 Server 启动失败；少登记的 Worker 领不到它的任务，其他 Workflow 照常执行。增加方法或改签名按同样顺序。
- Workflow 里结构体 `error` 类型的字面量与变量在生成期报错；这些写法之前生成成功、运行时以 `type ... not registered` 失败。
- 生成器新增一批拒绝，都是之前能生成、运行时让 Run 停住或结果与 Go 不同的写法（见[生成期拒绝的语法](/develop/go-subset#生成期拒绝的语法)）：值是 `time.Time` 的 map、`WaitGroup` 与 `Selector` 作函数参数、函数类型位置上的 `nil`、名为 `Context` 的数据类型、点导入等。已登记的 Workflow 不受影响，重新生成时按报错改写。其中一条也会拒绝碰巧正确的代码：闭包捕获三段式 `for` 里被原地修改的结构体循环变量，在循环体开头复制一份即可。
- `time.Duration` 可以放进 slice、map 与 `any`：`[]time.Duration{...}`、`map[string]time.Duration{...}` 之前让 Run 停住；`v.(time.Duration)` 与 `case time.Duration` 之前在多数 Program 里不成立，重新生成后按 `int64` 判断（差异 GD-2）。

### v1.2.10（无迁移）

逐个替换 Server 与 Worker，先后顺序不限，可以与 v1.2.9 混跑，也可以回滚到 v1.2.9。Server 的缺省行为、存储格式与 Workflow 的执行结果都与 v1.2.9 相同，已生成的 Workflow 无需重新生成。

- 新增命令 [`tenuto-replay`](/operations/replay-check) 与 `worker.NewReplayer`：发布前用新代码或新版 Tenuto 重放运行中的 Run，列出会停住、结束或暂停的 Run。命令只读 Server，可以连接 v1.2.7 及以上的 Server，所以从 v1.2.7 升级之前就能用它检查。
- 新增包 [`sdk/tenutotest`](/develop/test-kit)：在 `go test` 里运行 Workflow，等待时间自动快进。

### v1.2.11（无迁移）

只需要升级 Server，可以与 v1.2.10 混跑，也可以回滚到 v1.2.10。

- 修复：Activity 很多的 Worker 登记 Workflow 很慢，启动因此超时。`tenuto_activity_worker_versions` 按 Activity 类型与 Task Queue 展开，每行都存了这个 Worker 的全部契约，而每登记一个 Workflow 都要重读全部在线 Worker 的行。114 个 Activity、2 个队列的 Worker 有 228 行、20 MB，登记 39 个 Workflow 在本机 MySQL 上用 4.4 秒；现在每行只存自己的契约，同样的登记是 0.2 MB、0.2 秒。
- 旧 Server 写下的行在 Worker 下一次登记（重启）时改写，在那之前照常可用，只是仍按旧的大小读取。

### v1.2.12（无迁移）

先升级 Server，它带来绝大部分效果；Worker 可以之后随自己的发布升级。可以与 v1.2.11 混跑，也可以回滚到 v1.2.11。

- 修复：Worker 启动时的登记往返数据库太多，数据库每次往返约 10 毫秒时，114 个 Activity、2 个队列、39 个 Workflow 的 Worker 要 11 秒才就绪，超过调用方的启动期限。升级 Server 之后，内容没变的重启是 1.4 秒，首次启动约 4 秒。
- Server：一次登记的 Activity 路由分批写入，每 100 行一条语句，之前每行一条；内容已经登记过的 Workflow 查到就返回，不再重读路由表、不再开写事务。
- Worker：启动时只登记一次 Activity 路由，之后直接心跳续期。之前登记完 Workflow 会把同一批路由再登记一遍。

## Capability 握手

新 Program 依赖的 WLang capability 必须先出现在 Server 和可领取任务的 Worker 中。Worker 会声明 executor ABI、incremental activation 和 sticky execution capability。

混跑期间，能力不足的 Worker（含旧版本 Worker）领到的任务由 Server 在 100ms 到 2s 后放回队列，它的同一次长轮询继续领取能执行的任务；具备能力的 Worker 领走放回的任务。Server 按 Workflow Type 与缺少的能力记限频 WARN。

```bash
curl -sS -X POST http://tenuto-server:7400/runtime/workflow/capabilities \
  -H 'Content-Type: application/json' -d '{}'
```

## Sticky 版本边界

Artifact fingerprint、Executor ABI、Build ID 或 generation 变化会触发 session 驱逐。升级窗口内 cold restore 增加属于预期现象，Worker CPU 和数据库读取容量应保留余量。

## 回滚准备

- 新旧 Server 都能读取迁移后的 schema。
- 回滚 Worker 可以解释升级期间写入的 Marker 和 Payload。
- Console WASM 与 Server artifact capability 保持配套。
- Schedule leader 和 TaskQ membership 在滚动期间保持多数可用。
- 到期扫描 leader（`workflow:due-scanner-v2`）在滚动期间有存活的新版本副本；leader 切换期间到期事项最多晚锁 TTL（10 秒）加一个扫描间隔（2 秒）触发。

## 验证

检查 readiness、Run 启动、Signal/Update、Activity completion、Timer fire、Child、Continue-As-New、Sticky fallback、History pagination、Trace 和 Schedule trigger。

相关内容：[Workflow 版本管理](/develop/versioning)、[预生产测试](/operations/pre-production-testing)。
