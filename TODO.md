# TODO

## MySQL 下的验证

2026-11-27 在测试库 172.16.0.6:3306 上补跑完成（这个 MySQL 实例上还有其他项目的库，清理时只动 `tenuto_` 开头的库）：

- [x] `go test -p 1 ./server/...`（`TENUTO_TEST_MYSQL=1`）：47e4a9ee 与 67030ac7 均通过。
- [x] upgrade-demo（MySQL）RESULT PASS；multiprocess（MySQL）RESULT PASS。
- [x] `tenuto-cluster r5 -scenario server|worker|upgrade`（2 副本 + 2 Worker）全部 PASS。server 场景首次运行发现 Update 跨 Continue-As-New 重复执行，结论是与 Temporal 相同的 Run 内去重语义：文档已补充，r5acct 负载改为在 Workflow 里去重。
- [x] 2 副本 MySQL soak 31 分钟（kill-worker 8 次、kill-replica 1 次、pause-replica 5 次）：1800 个 Run 全部结束并核对通过，每次故障 1s 内恢复，26 次 Activity 重复执行全部是 Worker 被 kill 时正在执行的 attempt。数据库连接数 38–45，TaskQ 积压接近 0，overdue 始终为 0。副本 RSS 斜率 9–17 MiB/h。
- [x] retention GC：2 副本 MySQL soak 101 分钟（retention 1h，故障 49 次）。6000 个 Run 全部核对通过。60 分钟之后各表行数持平（Run 约 8600、`tenuto_task_dispatches` 约 8.8 万、events 约 31.7 万），回收速度等于产生速度。副本 RSS 斜率 −25～+11 MiB/h。
- [ ] soak 报告 `unmatched records: 100`（核对之后才写完、没被取走的执行记录），没有逐条核对。
- [x] 删除残留的测试库：`tenuto_e2e_r5_worker2` 与 8 个 `tenuto_test_*`（2026-11-27）。

## 已知遗留

### 依赖模块

- [x] TaskQ（github.com/donutnomad/taskq）：MySQL 连接断开时 `dispatchTask` 的 UPDATE 结果不确定，任务约 54s 后才补投。TaskQ e7a795a 改为下一次可见性扫描（每秒）按 `dispatched_at` 条件撤回（2026-11-30）。

### wlang 上游

以下各项都已写进 `docs/develop/go-subset.md` 的差异表。

- [ ] 类型化的值经 `[]any`、`map[string]any` 或 struct 的 any 字段传递后，类型名会丢失。上游修法是给 any 载体做接口装箱，涉及数百行，风险高。
- [ ] any 中的具名基础类型按底层值比较。依赖上一项；修了之后还要撤回 sdkgen 对具名类型的统一。
- [ ] any 中 `int` 与 `int64` 不区分。需要新增 int 语言类型，300 行以上。
- [ ] 非 struct 指针按内容比较，而不是按地址。需要引入指针单元，200 行以上。

### 与 Temporal 的有意差异

以下各项都已写进文档。

- 单条命令超限或 workflow panic 时 Run 进入 Blocked，而不是 terminate；每次退避重试多写 3 条 History，Temporal 用 transient WFT，不写入 History。
- History 超过硬上限时，写入 WorkflowFailed(HistoryLimitExceeded)，Temporal 写的是 Terminated。
- DST 回拨时重复的那个小时只触发一次。
- 迟到的 Activity 完成落在已关闭的 Run 上时，Worker 收到的是成功，Temporal 返回 NotFound。

### 其他

- [ ] 落后的 sticky session 追赶增量时（修复见 51f55316），重放比对失败的错误文案里 `Workflow Task <n>` 是相对增量的序号，与冷路径的序号不同；事件 ID 正确。要改成绝对序号需要 session 记录已完成的 WFT 数。
- [ ] 可选加固：sticky 缓存命中时比较 `StickyGeneration`，或服务端在 `GetWorkflowActivation` 标记游标落后（增量里含其他 Worker 完成的 WFT），用于观测。Worker 端已能正确追赶，暂不做。
- [ ] TaskQ 分区在副本间移动时（例如集群启动），poll 收到 `FailedPrecondition: partition not owned by this node`，runtime HTTP 把它映射成 500 而不是可重试的 503；Worker 退避后恢复（实测约 30s）。应归类为暂时性错误。
- [ ] Worker 停止时的 `shutdown-worker` 只结束接到请求的副本上的长轮询。多副本部署时，落在其他副本上的长轮询仍由 Worker 直接断开，那一刻出队的任务要等可见性超时（60s）或兜底扫描的补投等待（投递后 30s）中先到的一个才重投（解耦改造步 2c 之后）。彻底解决需要跨副本广播 session 关闭（例如经 DB 或 TaskQ 通知）。
- [x] D13 的 N 版（子 Workflow 与终态后动作做成 outbox 种类）：`tenuto_run_tasks` 新增四个种类 `child_start`、`child_cancel`、`child_close`、`parent_close_policy`（键与语义见 `execution/child_outbox.go`）；扫描器与 handler（`engine/server_child_outbox.go`）认识并执行它们，快路径（原有的事务外动作）成功后单语句删行（`RunTaskStore.CompleteRunTask`），写入由 `execution.childOutboxDefault`（N 为 false）控制，测试用 `execution.SetChildOutboxForTest` 两种状态都跑；步 2c 的「不认识的种类推后 1 分钟」仍是混跑时的双保险。
- [ ] D13 的 N+1 版（子 Workflow 与终态后动作的行写入）：前置条件是全部副本（含独立 Workflow Worker）都已是 N（readiness 的版本信息或部署清单；N 之前的副本遇到这四种行只记 WARN 并推后，不执行也不删除，行留到保留期删除 Run），且 `SELECT COUNT(*) FROM tenuto_run_tasks WHERE kind IN ('child_start', 'child_cancel', 'child_close', 'parent_close_policy')` 为 0（N 不写）。放行条件（先满足再打开写入）：MySQL 死锁重放。终态路径先 `closePendingStates`（`terminal.go:34`，`DELETE FROM tenuto_run_tasks WHERE run_id=?` 范围删，RR 下无命中也锁间隙）再 INSERT `child_close`/`parent_close_policy`（`child_outbox.go:98-107` 附近），两个并发终态事务在同一间隙互等即死锁；`maxDeadlockAttempts=3` 连续死锁会向调用方报错。修法候选：改为按已知主键逐行点删（WFT、Activity、child 键）代替 `run_id=?` 范围删，或这类事务用 READ COMMITTED；单纯先插后删只降概率。放行标准：`TENUTO_TEST_MYSQL` 下多 Run 同时终态的压测里 `deadlock victim` WARN 为 0 或极低。改动：`execution.childOutboxDefault` 改为 true，`TENUTO_TEST_CHILD_OUTBOX` 的 TestMain 开关随之反向（默认回归即写入状态，保留 `SetChildOutboxForTest(false)` 模拟 N 版副本的用例）；`recoverParentLinks`、`recoverChildWorkflows`、`reconcileClosedRun`（子 Run 补建、取消请求补发、终态传播与写回）与子 Run `reconcileRun` 里的 `recoverParentClosePolicy`（父关闭策略与取消请求补做）降为审计，与 `recoverWorkflowActivation` 同形：发现需要补做时补做、记 WARN 并计数（新指标，例如 `tenuto.recovery.child_repairs`，正常恒为 0），不再承担正常路径；全量补偿间隔可以从 10 分钟放宽；同步更新 README 不变式 1、4、8、10，`docs/operations/production-readiness.md` 的崩溃窗口上限（改为快路径宽限 2s 加扫描间隔 2s）、`docs/operations/upgrades.md` 的「子 Workflow 与关闭后动作的投递意图」、`docs/skills/tenuto/`，删除本条与「步 5 之后的观察」。可选的后续：把 `MarkChildStarted` 拆到独立事务（`child_start` 行在父 Run 的 Started 标记完成之后才删，已建好子 Run 而子关联仍是 Initiated 时 handler 只补标记）以消除锁序的登记例外，把父 Run 加进 reset 的 `LockRuns` 计划（子在前父在后）以消除 `repointChildLink` 的例外；`cmd/tenuto-cluster` 的核对加「子 Workflow 全部结束后没有这四种行残留」。
- [ ] 解耦改造步 6 的 N+1 版（旧 sticky 列与派发记录表）：步 6（N）起本版本不再引用 `tenuto_execution_states.sticky_expires_at`（PO 去掉了这一列，插入取列默认值 NULL，写会话不再置它）、索引 `idx_wf_exec_states_sticky_fallback` 与表 `tenuto_task_dispatches`（`TaskDispatchPO`、`DeleteRunDispatches` 已删，保留期整树删除不再删它）；上一版本（步 5）不读它们，只在写会话时把 `sticky_expires_at` 置 NULL、整树删除时删派发记录。N+1 先确认全部副本都已是 N（readiness 的版本信息或部署清单；N 之前的副本在迁移之后写会话、整树删除会报 Unknown column / table），再加迁移 `0007`：`ALTER TABLE tenuto_execution_states DROP INDEX idx_wf_exec_states_sticky_fallback, DROP COLUMN sticky_expires_at` 与 `DROP TABLE tenuto_task_dispatches`，同步 `schema.sql` 与 `WorkflowExecutionStatePO.MysqlCreateTable()`，删掉 schema 守卫里 `schemaOnlyColumns` 的 `sticky_expires_at` 与 `schemaOnlyTables` 的 `tenuto_task_dispatches`，并删掉 `cmd/tenuto-cluster/verify.go` 里两条读 `tenuto_task_dispatches` 的统计。迁移前的检查（记录残留，值本身不影响删除；版本以部署清单为准）：`SELECT COUNT(*) FROM tenuto_execution_states WHERE sticky_expires_at IS NOT NULL;`（N 与步 5 都不写非 NULL 值；非 0 的行是步 3 之前的版本写下、之后没再写过会话的旧值，没有副本读它，随列一起删除）与 `SELECT COUNT(*), MAX(updated_at) FROM tenuto_task_dispatches;`（`MAX(updated_at)` 早于步 2c 上线，说明没有副本还在写）。
- [ ] 解耦改造步 4（buffered events）与 sticky：WFT 完成事务已经写 sticky 会话（`execution.CommitWorkflowTaskStickySession`），刷出缓冲、调度下一个 WFT 的事务就是它，不需要再挪调用位置；`UnseenFacts` 删除后会话的 `BoundEventID` 仍取完成事件 ID，`Routable` 的「绑定之后调度」判据不变。
- [ ] 解耦改造步 5 的 N+1 版（持久定时队列）：先在 MySQL 上确认没有到期列为 NULL 的行（`docs/operations/upgrades.md` 里的 SQL），之后删除 `execution.DueItemStore.ListUnindexedDueRunIDs`、`Server.ScanUnindexedDue` 与 `DueScanner` 里每 15 轮的调用，以及 `executionrepo` 加锁读时改写旧到期时间的 `dueColumnsStale` / `staleDueColumns`（只为上一版本副本留下的行存在）；`WorkflowExecutionState.BlockedRetryAt` 在 `WorkflowTaskRetryAt` 为 nil 时现算退避的回退保留（从 History 重建的 state 仍会用到）。
- [ ] 解耦改造步 5 之后的观察：周期补偿删除后，没有到期索引的崩溃窗口（子 Run 补建、终态传播与写回、父关闭策略、子 Run 取消请求补发）只由启动恢复与全量补偿（默认 10 分钟）兜底，原先周期补偿对候选 Run 每 30 秒顺带补做；这些窗口在 D13（子 Workflow 与终态后动作做成 outbox 种类，独立一步，分 N/N+1）落地后由投递意图承载。
- [ ] 观察 N+1 写入打开后 `tenuto_run_tasks` 上终态事务的死锁重放频率：终态事务先 `DeleteRunTasks`（`DELETE … WHERE run_id = ?`，REPEATABLE READ 下取间隙锁）后写 `child_close` 与 `parent_close_policy`，两个处理不同 Run 的终态事务落在同一个间隙时会互相等待（已知的「先删后插」模式，由 `RunInTx` 的死锁重放吸收，记 WARN）。`TestChildOutboxRacesCloseCancelAndScan` 在 MySQL 上写入关闭时 15 次运行 0 次死锁重放，打开后 15 次运行 5 次（每次运行约 9 个父子 Run 与 4 个并发扫描器，没有事务失败）。正式 soak 里 `execution transaction chosen as deadlock victim` 的频率明显升高时，把写入挪到删除之前并让 `DeleteRunTasks` 只删待投递的种类（需要改两个后端的契约）。
- [x] sticky 第二阶段（解耦改造步 6）：sticky schedule-to-start 回落是到期索引的一种（`execution.DueStickyFallback`，期限 = `open_workflow_task_scheduled_at` + 5s，不新增列，走索引 `idx_wf_exec_states_sticky_open_wft`），定向投递时挂加速 timer、leader 的到期扫描兜底；handler 在 state 行锁下按 `FallbackDue` 判定（`execution.FallBackStickySession`）。删除了 `ListStickyFallbackCandidates`、`ClearStickySession` 与兜底扫描里的回落循环。
- [ ] 观察 sticky 会话是否要搬到独立表（D15 与设计 C §1.9：只在测得行锁争用时再做）：会话与 execution state 同一行，写会话只发生在 WFT 完成事务（本来就持有这把行锁）与 sticky 回落事务里；回落事务只在 sticky Worker 5 秒内没领取（或会话已失效）时才开：定向投递挂的加速 timer 随领取停掉，回落 handler 先做不加锁的预判，已领取或仍 Routable 的不开事务。判断依据：压测或生产里 `tenuto.persistence.transaction.duration{operation="sticky_fallback"}` 与 `complete_workflow_task`、`start_workflow_task` 的 p99 同步升高，且 MySQL `performance_schema.data_lock_waits` （或 `SHOW ENGINE INNODB STATUS` 的锁等待）里等 `tenuto_execution_states` 行锁的一方是 `sticky_fallback` 事务；`Innodb_row_lock_waits` 上升而 `tenuto.persistence.transactions{operation="sticky_fallback"}` 的计数很少（回落事务只在真正需要回落时出现，计数高说明 sticky Worker 常常领不到，先查 Worker 可用性）时，争用来自别处，不搬。
- [x] 解耦改造步 4 的 N+1 版（buffered events 准入）：`execution.bufferAdmissionDefault` 改为 true；事实进缓冲时 `withWorkflowLease` 与其余写路径不调度、不重投（`EnsureWorkflowTaskScheduled` 遇到 open WFT 不写），WFT 关闭事务 flush 之后按 `ActivationPending` 同事务调度，删除不再读取的 `WorkflowTaskCompletionResult.UnseenFacts`；文档写明 D1（缓冲中的 Signal `event_id` 与 Update `accepted_event_id` 为 0）与 D2（Query 只看 History），升级文档写明只能与 N 混跑、只能回滚到 N；`cmd/tenuto-cluster` 的 `checkHistory` 加「WorkflowTaskStarted 之后紧跟它的关闭事件」。
- [ ] 解耦改造步 4 的 N+2 版（N+1 发布满一个周期之后）：先做一次性检查，确认没有 Run 满足 `LastActivationEventID > WorkflowTask.StartedEventID` 且 WFT 仍 started（升级前由不缓冲的版本 started、期间事实直接写进 History 的旧布局 WFT 已全部关闭）；之后删除 `LastActivationEventID`、`UnseenFacts()`、`CommitWorkflowTask` 里 unhandled 判据的 `UnseenFacts` 一支与完成时 `ActivationPending` 的 seen 重算（设计 A §6），并删除 `SetBufferAdmissionForTest(false)` 模拟 N 版副本的用例与 `BuffersFacts` 里「缓冲区已非空时继续缓冲」的回滚兼容分支。`splitUnseen`、`SplitColdRestoreHistory` 回退段等旧布局 History 的重放代码保留。
- [ ] 观察缓冲上限（D14）：Temporal 在缓冲超过 100 条或 2MB 时以 force close 失败 started 的 WFT。Tenuto 第一版不做，缓冲已受 History 硬上限与 WFT 超时约束；soak 与生产里缓冲行数（`tenuto_buffered_events` 每个 Run 的行数、flush 耗时）出现异常再加。
- [ ] Reset 历史代（base 不是 current）时，同一事务终止的实际 current Run 上的 Signal / Update 不重新应用到新 Run，只搬 base 的。对标 Temporal 需要按 current 的 History 选出重新应用的事件。
- [x] Reset 漏搬 Signal（解耦改造步 4 修复）：事务外读 History 之后、Reset 事务之前落库的 Signal / Update 不会搬到新 Run。现在提交事务在原 Run 的行锁下按读取位置补读（`ExecutionTx.ListEventsAfter`，原 Run 期间自己结束了也补读），终止原 Run 时 flush 出的缓冲事件一并搬运。
- [x] sticky 第一阶段（解耦改造步 3）：sticky 会话移出 reducer（`sticky.Session`，有效性按 `OpenScheduledAt`、`LastAbandonedEventID` 等折叠事实惰性判定），绑定写进 WFT 完成事务，fence 只看执行代数与激活 ID。
- [x] 派发记录退役（解耦改造步 2c）：投递去重与补投由投递意图（`tenuto_run_tasks`）与 leader 的兜底扫描负责，每个 Run 不再在 `tenuto_task_dispatches` 留下约 10 行；`dispatch.Repository`、`Deliver` 与 reconciler 的补投已删除。
- [ ] Reset 在 CAS 冲突时会留下孤儿 History 分支。
- [ ] update handler 优先运行（SDKPriorityUpdateHandling）没有按 History 设开关。等到需要兼容已部署的 Run 时再补。
- [x] Schedule 启动失败的重试状态只保存在内存里，leader 切换后会重新计时（解耦改造步 5 修复，迁移 `0006_schedule_start_retry`）：重试状态随 Schedule 落库。
- [ ] 批量 Reset 中途崩溃后重做时，已经 Reset 过的 Run 被计为 skipped。
- [x] 启动恢复失败时，Timer 会晚约 45s 触发（解耦改造步 5 修复）：到期事项以数据库到期列为准，由 leader 的到期扫描触发，启动恢复不再承担定时。
- [ ] 多属性过滤时，驱动属性按键名选择，而不是按选择性选择。
- [ ] 待观察：`compiler/sdkgen` 的 `TestGenerateDoesNotDependOnGeneratedFiles` 在高负载下失败过一次（与 MySQL 全量测试并发，耗时 95s，`open testdata/tmp-orders-*/zz_orders_contract_gen.go: no such file or directory`），单独与整包重跑都通过。
- [ ] 待观察：upgrade-demo（memory）在 21fc843e 上失败过一次，之后连续 12 次都通过，失败时的服务端日志没有保留。
  - 失败位置：场景 4，app-a v1 下线后，pinned Run 在 Signal 之后调度 fulfillment.restock，ActivityScheduled 写入后 30s 内没有被领取，driver 等待超时。
  - 疑似原因：投递丢失，要等 30s 补投等待后补投（步 2c 起由兜底扫描负责）；也可能只是负载下的计时问题。
  - 再次出现时，先保存 `.run/upgrade-demo/logs/` 再排查。
