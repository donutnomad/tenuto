---
title: 生产就绪与验证结果
description: Tenuto 的正确性保证、生产必需配置、多副本故障注入与压测的实测数字、已知限制，以及在自己的基础设施上复现验证的方法
---

# 生产就绪与验证结果

本页给运维方一个上线判断依据：Tenuto 保证什么、生产环境必须配置什么、哪些场景测过以及实测数字、已知限制，以及如何在自己的环境里重跑同样的验证。各项的完整定义在链接的页面里。

## 保证

| 范围 | 保证 | 定义 |
| --- | --- | --- |
| Activity | 至少执行一次（at-least-once）。超时重试、Worker 在上报结果前崩溃都会让同一个业务操作再执行，每个 Activity 都必须幂等 | [投递与执行次数](/develop/activity-execution#投递与执行次数)、[Activity 幂等](/best-practices/activity-idempotency) |
| Workflow 状态转换 | 每次转换恰好提交一次：History 追加与 mutable state 在同一个事务提交；写事务先以 `SELECT ... FOR UPDATE` 锁住 Run 的 execution state 行再判定，多个副本处理同一个 Run 时由行锁互斥；Workflow Task、Activity、Timer、Child 的关闭按 first-wins 生效，旧 Attempt 与旧任务由 generation stamp 拦下 | [原子边界](/reference/data-model#原子边界)、[幂等](/reference/data-model#幂等)、[Server 副本](/deploy/production#server-副本) |
| 确定性重放 | Workflow 代码由 History 重放得到同一命令序列；改变命令序列的修改由 `GetVersion` 或 `pinned` 保护，失配时 Run 进入 Blocked State，修复后继续 | [确定性约束](/develop/determinism)、[Event History 与重放](/concepts/event-history) |
| 升级兼容 | `pinned` 的 Run 固定启动时的 Program；`auto_upgrade` 的 Run 在 Workflow Task 边界换到 latest，换版前检查 History 里已有的载荷能否被 latest 的类型读回，读不回时以 `ConfigError` 暂停而不换版。Schema 迁移只向前，每个迁移保持上一个版本的 Server 可用 | [Run 版本策略](/develop/versioning#run-版本策略)、[换版前的载荷检查](/develop/versioning#换版前的载荷检查)、[数据库 Schema](/deploy/server#数据库-schema) |
| 保留期回收 | 开启 `WORKFLOW_RETENTION` 后，GC leader 回收终态满保留期的整棵 History tree，孤儿兜底扫描回收主路径够不到的残留 | [Retention GC](/reference/configuration#retention-gc)、[保留期回收](/operations/capacity-limits#保留期回收) |

### 故障时的行为

| 故障 | 行为 |
| --- | --- |
| 副本崩溃（`kill -9`） | 它持有的 TaskQ 分区由其他副本接管，期间投递短暂停顿（见[已知限制](#已知限制与非目标)）；成员表约 20s 后剔除它，在此之前入队换到其他 owner 的分区；它刚提交、还没投递的任务由持有 `workflow:due-scanner-v2` 租约的 leader 在约 4s 内投出（leader 是它自己时，另一个副本在租约 10s 到期后接任）；它提交的定时器与超时都在数据库到期列里，由 leader 的到期扫描按截止时间触发（不晚于一个扫描间隔，leader 是它自己时最多晚租约 10s 加一个间隔），在途 Workflow Task 由 leader 按 start-to-close 截止时间超时后重新调度 |
| 副本卡顿（`SIGSTOP`） | 租约与锁在恢复前不释放，到期后由其他副本接管，与崩溃相同 |
| MySQL 连接中断、主从切换 | 进行中的事务失败；Runtime API 对可以重发的调用应答 503（带 `Retry-After`），对 Reset、Schedule Create / Trigger、批量操作启动应答 502；Go SDK 重试 503 与连接错误。见 [HTTP API 失败应答](/reference/http-api#失败应答) |
| MySQL 卡死（连接不断、无应答） | 副本的 readiness 失败，网关不再分给它新请求；驱动在停滞连接上等多久由 DSN 的 `timeout`、`readTimeout`、`writeTimeout` 决定，不设时等到恢复 |
| 副本之间网络分区 | Run 的正确性由数据库行锁与 fencing 保证，与副本之间的连通性无关；投递在分区恢复后继续（F2 验证过的时长见下文） |

数据库可用性本身由运维方负责，见[已知限制](#已知限制与非目标)。

## 生产配置清单

| 项目 | 要求 | 参考 |
| --- | --- | --- |
| 数据库 | MySQL 8.0 或更高（表使用 `utf8mb4_0900_bin`）。首次部署与每次升级先执行新版本的 `tenuto-server migrate`，再启动或滚动替换副本；DDL 权限只给执行 migrate 的账号 | [数据库 Schema](/deploy/server#数据库-schema) |
| DSN | Server 强制设置 `parseTime=true`、`loc=UTC`、`interpolateParams=true`；连接字符集 `utf8mb4` | [必需配置](/deploy/server#必需配置) |
| 连接池 | `副本数 × 2 × WORKFLOW_DB_MAX_OPEN_CONNS + 余量 < max_connections`（每个副本 Workflow 与 TaskQ 两个池） | [数据库连接数](/deploy/production#数据库连接数) |
| 认证 | 开启 `WORKFLOW_HTTP_AUTH_TOKEN`（或 `_FILE`）与 / 或 mTLS（`WORKFLOW_HTTP_TLS_CLIENT_CA_FILE`）；开启 mTLS 时配置明文的 `WORKFLOW_HEALTH_ADDR` 供探针使用；HTTPS 用 `WORKFLOW_HTTP_TLS_CERT_FILE` / `_KEY_FILE` | [安全部署](/deploy/security) |
| Console | 放在你自己的 SSO 或鉴权代理之后；Server 凭证只配在 Console 服务端（`TENUTO_SERVER_AUTH_TOKEN`、`TENUTO_SERVER_TLS_*`），不用 `NEXT_PUBLIC_API_URL` | [Console 权限](/deploy/security#console-权限) |
| 跨副本密钥 | `WORKFLOW_TASK_TOKEN_SECRET` 与 `WORKFLOW_HISTORY_PAGE_TOKEN_KEY_BASE64` 在所有副本相同；`WORKFLOW_NODE_ID` 每个副本唯一 | [Server 副本](/deploy/production#server-副本) |
| matching 地址 | 副本之间可达 matching 端口（默认 7235）；经 NAT、代理或 Kubernetes Service 才能到达时设 `TASKQ_MATCHING_ADVERTISE_ADDR` | [Server 副本](/deploy/production#server-副本) |
| 保留期 | 设置 `WORKFLOW_RETENTION`（至少 `1h`），并对 `tenuto.retention.gc.backlog.oldest_age` 告警 | [Retention GC](/reference/configuration#retention-gc) |
| 遥测 | `TENUTO_OTEL_ENABLED=true` 与 OTLP endpoint；按告警建议配置连接池、503、GC backlog 告警 | [可观测性](/operations/observability) |
| 优雅退出 | 网关在 `SIGTERM` 前摘除副本；`terminationGracePeriodSeconds` 大于 `WORKFLOW_HTTP_SHUTDOWN_TIMEOUT`（缺省 20s）加 `TENUTO_OTEL_SHUTDOWN_TIMEOUT`（缺省 5s），例如 30s | [优雅退出](/deploy/server#优雅退出) |
| pprof | `WORKFLOW_PPROF_ADDR` 保持空（缺省关闭），排查时只绑定本机或运维网段 | [可选 CPU Profile](/deploy/server#可选-cpu-profile) |
| 构建 | Go ≥ 1.27.4（`go.mod` 的 `toolchain`）；`GOTOOLCHAIN=local` 的环境自备 | [构建](/deploy/server#构建) |

代码、发布与回滚侧的检查项见[生产上线检查清单](/quickstart/production-checklist)。

## 验证结果

测试环境：一台笔记本，MySQL 与其他数据库共用同一个实例，3 个 Server 副本与 2 个 Activity Worker 进程和 MySQL 在同一台机器上（`tenuto-cluster` 的缺省拓扑，见[多副本故障注入与压测](/operations/cluster-testing)）。数字是这套环境下的结果，独立的数据库与 Server 机器上应当更好，作为下限看待。

测量版本：升级与回滚演练覆盖整条发布链，终点是 `73e674bb`；故障注入与冷启动在 `73e674bb` 上运行。B1 在 `dc4a3e45` 上重测，浸泡（S2）在 `4af9f923` 上重测，两者都包含 `47bcd177` 的 Timer 延迟修复（包含 `47bcd177` 的 Timer 延迟修复，服务端代码与 `73e674bb` 加 `47bcd177` 相同，其余是验证工具与文档的改动；`dc4a3e45` 到 `4af9f923` 之间增加了数据库会话 `wait_timeout` 与 Timer 判定的行锁窗口和接任余量）；上两轮的浸泡数字保留在 S2 行的对比里。F2、F3、S1、B2 沿用此前版本的结果，没有在发布链终点重测。

### 故障注入与升级

| ID | 场景 | 结果 |
| --- | --- | --- |
| F1 | `tenuto-cluster failover`，3 副本、2 Worker，各含 Activity、Timer、Signal、子 Workflow；`kill -9` leader、kill Worker、`SIGSTOP` 副本 10 s、kill 副本。最终版本（`73e674bb`）跑 300 个 Workflow，另用 v2 语义的 Program 跑 150 个 | 300/300 与 150/150 通过；300 个的一轮 2 400 个 Activity、2 418 次执行（18 次重复，原因是 kill Worker 时正在执行与 kill 副本时结果未落库），无未匹配记录；History 不变式、重放与库内残留核对全部干净。故障窗口内 Timer 延迟最大 10.0 s（300 个的一轮）与 9.5 s（150 个的一轮），都在 kill leader 之后；无故障的基线（300 个 Workflow、600 个 Timer）p50 5 ms、p99 32 ms、最大 119 ms |
| F2 | 60 个 Workflow，数据库与网络故障：断开全部 48 条数据库连接、leader 的数据库黑洞 8 s、全部副本数据库延迟 +50 ms、副本分区 10 s、副本隔离 10 s、API 黑洞 8 s | 60/60 通过 |
| F3 | 规模：300 个 Workflow × 50 个顺序 Activity + 3 个子 Workflow + 4 KB 载荷，期间 kill leader、断开数据库连接、kill Worker | 300/300 通过，18 600 次 Activity，1 次重复执行 |
| F4 | 滚动升级与回滚（`tenuto-cluster upgrade`）：从生产版本 `b599b4f4` 到 `73e674bb` 的整条[发布链](/operations/upgrades#发布链)，每一对相邻版本各做一次升级、一次回滚，每次 900 个 Workflow，migrate 后在流量下逐个替换 3 个副本 | 12 次升级、12 次回滚全部通过（每次 900/900，核对无违规）；3 个副本的替换耗时 20.9–30.9 s。`6b840c0c` 到 `47bcd177` 没有迁移与存储格式变化，`47bcd177` 与 `73e674bb` 之间没有单独做升级演练 |
| F5 | 冷启动：3 个副本同时启动（`73e674bb`），重复 3 次 | 3/3 次 3 个副本都就绪，副本日志里 MySQL 1213（affected-rows 探测死锁）出现 0 次 |

### 压测

| ID | 场景 | 结果 |
| --- | --- | --- |
| B1 | `tenuto-cluster bench` 闭环并发 10，Workflow = 3 个零耗时 Activity + 100 ms Timer，`dc4a3e45`，3 副本、2 Worker，共享的远程 MySQL 8.0.43（同一实例上有其他项目在用） | 856 个 Workflow 全部完成，无错误；集群合计约 14 Workflow/s（约 113 task/s）；完成延迟 p50 0.58 s、p95 1.0 s、p99 1.6 s、最大 3.1 s；副本 CPU 平均 72–78%（峰值约 100–108%），RSS 峰值 61 MiB；MySQL 全局计数约 430 条语句/Workflow（计数含同一实例上其他库的语句，不是该库独有）。早先版本在另一套 MySQL 环境里测得约 25 Workflow/s、每个 Workflow 约 256 条语句，两次的 MySQL 与网络环境不同，不能直接比较吞吐 |
| B2 | 保留期回收吞吐（MySQL 门控的 `TestRetentionGCThroughput`） | 约每分钟 10 600 棵 tree，每棵 16 条语句 |

### 浸泡

| ID | 场景 | 结果 |
| --- | --- | --- |
| S1 | Soak #1：2 h，3 副本，每 2 分钟从 10 种故障里随机注入一个，共 56 次故障 | 13 522 个 Workflow，107 688 次 Activity 执行；除数据库延迟 +50 ms（38 s）外，每种故障的最长恢复时间 1 s。它发现的 GC 吞吐与瞬时错误问题已修复 |
| S2 | Soak #3：`4af9f923` 上 2 h，开启 bearer-token 认证，3 副本、2 Worker，保留期 1 h，每 2 分钟随机一个故障，共 59 次（api 黑洞 2、数据库黑洞 3、断开数据库连接 12、数据库延迟 4、隔离 6、kill leader 10、kill 副本 5、kill Worker 6、分区 5、SIGSTOP 副本 6），共享的远程 MySQL 8.0 | 14 400/14 400 个 Workflow 完成并通过核对，启动与 Signal 重试 0 次，无重复 Signal；115 200 个 Activity、115 314 次执行（114 次重复：kill Worker 后重试 50，api 黑洞、数据库黑洞、隔离、SIGSTOP 之后结果未落库 64），无未匹配记录。每种故障的最长恢复时间都在 1 s 以内。`tenuto_runs` 约 1 小时后稳定在 14 730–14 840 行；副本 RSS 峰值 86.5 MiB（结束时约 69 MiB），斜率 −6.1、+12.1、+5.2 MiB/h（取同一进程最长的无重启窗口，replica-1 的窗口只有 17 分钟），Worker 峰值约 30 MiB；数据库连接数（工具的计数）峰值 67，MySQL `Threads_connected` 峰值 68。Timer 延迟（14 531 个）p50 5 ms、p90 11 ms、p99 5.9 s、最大 11.4 s（落在 leader 故障窗口内，没有超限）。**本次运行判为未通过**：19 个 Timer 超过上限 3 s（延迟 3.0–5.4 s），分属三个截止时间在 leader 故障窗口之外的时段；另有 229 个超过 3 s 的 Timer 落在故障窗口内，没有超限。(1) 17:30:14–17:30:17（9 个，延迟 3.3–5.4 s）：17:29:48 kill leader replica-1，replica-0 在 17:29:57.6 接任到期扫描锁（在 14 s 窗口内）；这些 Timer 的截止时间在窗口之后，而 17:30:16–17:30:20 副本 0 与 2 对数据库的访问同时超时（锁续约 `context deadline exceeded`，`workflow-tasks/0`、`/1`、`/3` 与 `activity:cluster/cluster/1` 报 `lock no longer owned`，入队在 2 s 期限上 `DeadlineExceeded`，触发槽位在 17:30:18.8 满了一次，`in_flight 17`），入队失败按设计推后 2 s 重投。(2) 17:37:49–17:37:54（6 个，延迟 3.0–3.7 s）：17:37:48 起 30 s 的数据库延迟 50 ms（全部副本），入队事务的语句数乘以 50 ms 超过 2 s 期限（`task dispatch failed ... DeadlineExceeded`），重投推后 2 s，延迟落在 3–4 s；`db-latency` 的上限是 3 s，没有放宽窗口。(3) 17:49:56–17:49:58（4 个，延迟 3.2–3.4 s）：17:49:48 kill 非 leader 的 replica-1（leader 是 replica-2），17:49:59.9 起 replica-2 的锁续约超时并在 17:50:00 放弃三个分区锁，随后入队 `DeadlineExceeded`、重投。(1) 与 (3) 的共同点是几个副本对 MySQL 的访问在数秒内同时变慢；没有查到这个停顿的来源（两次都出现在被 kill 的副本重启前后，相隔约 +18 s 与 +1 s，MySQL 一侧没有采到数据），已有证据只支持「数据库访问停顿叠加 2 s 入队期限与重投」，不是 leader 接任慢。证据在 `~/tenuto-runs/soak-final2/violations/`（`late-timers-near-violations.tsv`、`run-events.tsv`、`replica-*-window-warn.log`、`soak-summary.json`）。与上一轮（`dc4a3e45`，同样判为未通过：29 个 Timer 超限、最大 15.1 s、185 次重复执行、Timer p99 3.7 s、RSS 峰值约 83 MiB）相比：完成数、恢复时间、RSS 与行数趋势相当；最大延迟 15.1 s 降到 11.4 s，超限个数 29 降到 19，重复执行 185 降到 114；上一轮的两类违规（接任开销超出旧上限、被黑洞副本挂起事务的行锁）本次没有再出现，本次的违规是判定窗口之外的数据库访问停顿与 `db-latency` 下的入队期限。再上一轮（`73e674bb`）最大延迟 20.0 s、重复执行 136 次 |


### Console

Console 在真实浏览器里完整走查两遍，一遍开启认证、一遍关闭认证。

## 已知限制与非目标

| 限制 | 说明 |
| --- | --- |
| 单个 MySQL 主库是扩展与可用性上限 | 没有分片；所有副本共享 Workflow 库与 TaskQ 库（`TASKQ_DB_DSN` 可以指向另一个实例分担负载）。数据库高可用、备份与故障切换由运维方负责，见[备份、恢复与灾难演练](/operations/backup-recovery) |
| TaskQ 分区易主时投递停顿 | 副本加入或离开时分区 ownership 变化，期间投递停顿 2–3 s；B1 的 p99 尾部即来自这里。这期间入队失败的任务由兜底扫描在 2s 后重试；已入队却在队列里丢失的任务，由兜底扫描在 30s 补投等待（按投递次数翻倍）之后补投 |
| leader 切换期间定时有延迟 | 定时器、超时、Workflow Task 失败退避与 sticky schedule-to-start 期限以数据库到期列为准，由 leader 的到期扫描（每 2s，窗口 4s）按截止时间触发；提交副本下线不影响准时，leader 下线时最多晚 `workflow:due-scanner-v2` 租约 10s 加一个扫描间隔 2s。大批事项同时到期时由 leader 一个副本触发（同时最多 16 个事务）。触发之后的 Workflow Task 与 Activity 入队有 2s 期限（`dispatchTimeout`）：matching owner 失联（网络分区、半开连接）时，入队按失败处理，投递意图推后 2s 由扫描重投（按 round-robin 重新选分区），失联的 owner 不会占住触发槽位、拖住其他到期事项。实测：非 leader 的副本被分区时，Timer 最大延迟在修复前是 16 299 ms 与 16 689 ms（两次定向运行，修复前 scanner leader 的 16 个触发槽位卡在没有期限的 TaskQ 入队（AddTask）上，goroutine dump 里全部停在那里），在 `47bcd177` 上是 204 ms 与 1 755 ms；这个修复之后的 2 小时浸泡（`dc4a3e45`）里，leader 被隔离时 Timer 延迟约 12.2 s（略超 12 s 上限），leader 的数据库被黑洞 20 s 时最大延迟 15.1 s：新 leader 在约 9.6 s 接任，这个 Timer 所属的 Run 被被黑洞副本挂起的事务锁住，直到黑洞解除才触发，不是触发槽位被占（见 S2 与下一行）。leader 被隔离时，Timer 最大延迟 11.5 s：租约接管（约 10 s 加扫描间隔 2 s）叠加同一处卡住的入队；leader 被 kill 的接管延迟同属租约界。两个副本同时 kill 的场景里 Timer 最大延迟约 15 s，这是全集群下线：到期事项在第一个副本恢复后才触发，延迟约等于全集群的下线时长 |
| 数据库黑洞时被挂起事务的行锁 | 副本与 MySQL 之间的流量停滞（网络黑洞、半开连接）时，副本上已开始的写事务停在 MySQL 里，持有的行锁（Run 的 execution state 行）不释放，其他副本触发、完成这个 Run 的 Timer、Activity 或 Signal 时在行锁上等待。只有注入时刻正在写的那几个 Run 受影响，其余 Run 与 leader 接任不受影响。行锁的释放时刻：停滞结束、事务继续提交；或副本的数据库读超时（缺省 `readTimeout` 60s，可在 DSN 里设置）到期、副本关闭连接、MySQL 回滚事务。实测（`adcce6c4`，3 副本，leader 被 `db-blackhole`）：黑洞 60 s 与 150 s 各一次，被锁的 Run 的 Timer 延迟分别是 60.0 s 与 56.6 s：60 s 的一次与读超时同时到期，150 s 的一次在挂起的语句满 60 s 读超时、副本关闭连接时释放，不随黑洞时长继续增长；其余 Timer 在 11.5 s 内（租约接任）。验证工具的连接代理在副本关闭连接时会关闭到 MySQL 的连接；真实网络里连接静默丢包时，MySQL 服务端看不到关闭，行锁要等 MySQL 发现连接失效。引擎对此设了上界：Server 在 Workflow 库与 TaskQ 库的每条连接上设置会话 `wait_timeout`，缺省为 `WORKFLOW_DB_CONN_MAX_IDLE_TIME`（缺省 1 分钟）加 1 分钟，即 120 s；事务停滞、MySQL 不再收到该连接的语句时，已开始的事务最迟这么久被 MySQL 断开连接并回滚，行锁释放（原先取服务端缺省的 8 小时；服务端正在执行的语句不受 `wait_timeout` 管）。这是配置层面的保证，没有做黑洞注入复测，上面的实测仍是 `adcce6c4` 的数据；`app.WithDatabase` 注入的 DB 句柄不适用，滚动升级期间旧副本仍是服务端缺省值。`wait_timeout` 必须大于连接池的空闲上限，否则 MySQL 会先断开池里的空闲连接、产生 invalid connection 错误，所以取空闲上限加 1 分钟；DSN 里显式写了 `wait_timeout` 时保留该值，但不大于 `WORKFLOW_DB_CONN_MAX_IDLE_TIME` 时启动报错（`tenuto-server migrate` 不设置）。仍建议运维方在 MySQL 侧与网络上配置较短的 TCP keepalive，并把副本的 `readTimeout` 设成能接受的 Timer 延迟上限（缺省 60s 大于 InnoDB 行锁等待上限 50s，调小会让正常的长查询以连接错误失败） |
| 崩溃窗口内的子 Workflow 后续动作有延迟 | 副本在提交之后、完成后续动作之前崩溃时，子 Run 补建、子 Run 取消请求补发、子 Run 终态向父 Run 的传播与终态写回、父关闭策略由投递意图行（`child_start`、`child_cancel`、`child_close`、`parent_close_policy`）经 leader 的到期扫描补做，最长晚快路径宽限 2s 加扫描间隔 2s（见[升级](/operations/upgrades#子-workflow-与关闭后动作的投递意图)）；例外：父 Run 已终态后才由进行中的快路径建好子 Run（`child_start` 行已被父终态事务删掉），子 Run 提交之后、写 `parent_close_policy` 行之前崩溃时没有投递意图承载，父关闭策略由子 Run 的审计补做，上界是启动恢复或全量补偿间隔（默认 10 分钟），计入 `tenuto.recovery.child_repairs`；启动恢复与全量补偿只做审计，补做时记 WARN 并计数 `tenuto.recovery.child_repairs`，正常恒为 0 |
| WLang 只限制单个值 | 单个字符串 16 MiB、数组 10 万元素、对象 10 万键，没有每次执行的总内存上限；`Budget.MaxAllocBytes` 接受但不执行。合计内存由副本的内存限制兜底，只登记受信流水线构建的 Program。见[资源上限](/deploy/security#资源上限) |
| 没有内置多租户授权 | 认证通过的调用方拥有全部 Namespace 的全部权限，Namespace 只是寻址范围；按调用方或 Namespace 分权在网关按路径分组做，见[网关授权](/deploy/security#网关授权) |
| Activity 至少一次 | 同上文「保证」，Activity 必须幂等 |
| History 与请求大小 | 单个 Run 的 History 上限 51,200 个事件或 50 MiB，请求体 4 MiB；长期运行的 Workflow 用 Continue-As-New，见 [History 容量管理](/operations/history-scaling) |
| 长时间分区没有测量数据 | 验证只覆盖 F2 里的分区、隔离与黑洞时长；数据库卡死时连接等待时长取决于 DSN 超时参数 |
| Preview 能力 | Workflow / Activity Reset、Schedule、Batch Operation、Signal-With-Start、异步 Activity 完成、Search Attributes、Trace 是 Preview，见[能力与成熟度](/reference/capabilities) |
| 单集群 | 没有多集群复制、Namespace Failover 与 History Archival |
| 独立 Workflow Worker 的升级顺序 | `WORKFLOW_WORKER_ENABLED=false` 时先升级全部 Server，再升级 Worker，见 [Server 与 Worker 升级](/operations/upgrades) |

## 在自己的环境里复现

在仓库根目录构建工具，DSN 不带库名，库名以 `tenuto_e2e` 或 `tenuto_bench` 开头且事先不存在。工具只创建、删除 `-db` 这一个库，从不重启或改配置 MySQL 服务端。参数与核对项的完整说明见[多副本故障注入与压测](/operations/cluster-testing)。

```bash
GOWORK=off go build -o bin/tenuto-cluster ./cmd/tenuto-cluster
export TENUTO_CLUSTER_DSN='user:password@tcp(db-host:3306)/'

# F1：缺省进程故障计划（kill leader、kill Worker、SIGSTOP、kill 副本）
./bin/tenuto-cluster failover -db tenuto_e2e_f1 -workflows 150

# F2：数据库与网络故障
./bin/tenuto-cluster failover -db tenuto_e2e_f2 -workflows 60 -start-rate 5 \
  -faults '5s:db-drop:all,10s:db-blackhole:leader:8s,25s:db-latency:all:50:10s,30s:partition:random:10s,45s:isolate:random:10s,60s:api-blackhole:1:8s'

# F3：长 History、子 Workflow 扇出与载荷
./bin/tenuto-cluster failover -db tenuto_e2e_f3 -workflows 300 -start-rate 20 -activities 50 -children 3 -payload-bytes 4096 \
  -activity 0s -timer 1s -signal-delay 2s -deadline 40m \
  -faults '60s:kill-leader:10s,120s:db-drop:all,180s:kill-worker:5s'

# F4：滚动升级；A、B 用两个提交各自构建的 tenuto-server，缺省 A = B 演练机制本身
./bin/tenuto-cluster upgrade -db tenuto_e2e_f4 -workflows 600 -server-bin-a ./server-a -server-bin-b ./server-b

# S1：2 小时浸泡，每秒 2 个 Workflow，每 2 分钟一个随机故障，保留期 1h 让 GC 在后一小时运行
./bin/tenuto-cluster soak -db tenuto_e2e_soak -duration 2h -keep

# 定向场景：r5 是独立 Workflow Worker（worker|server|upgrade），r4 是 hb|sig|sched|reset|sa（sched 让 Schedule 跨越全部副本停机）
./bin/tenuto-cluster r5 -scenario worker -db tenuto_e2e_r5_w -replicas 2 -workers 2
./bin/tenuto-cluster r4 -scenario sched -db tenuto_e2e_r4_sched -replicas 2 -workers 2

# B1：闭环压测
./bin/tenuto-cluster bench -db tenuto_bench_1 -concurrency 10 -steps 3 -timer 100ms -duration 60s

# B2：保留期回收吞吐与每个 Workflow 的语句数
TENUTO_TEST_MYSQL=1 TENUTO_TEST_MYSQL_DSN="$TENUTO_CLUSTER_DSN" \
  GOWORK=off go test ./server/integration -run 'TestRetentionGCThroughput|TestStatementBudgetPerWorkflow' -count=1 -v
```

在生产形态的环境里验证时，加 `-auth` 以 Bearer 认证运行，`-server-env` 传入与生产相同的变量，`-db-max-open-conns` 按目标 MySQL 的 `max_connections` 设置。

通过标准：

| 模式 | 通过 |
| --- | --- |
| `failover`、`upgrade`、`r4`、`r5` | 退出码 0，报告没有违规：全部 Run `completed` 且输出符合期望，History 不变式、重放、Activity 执行记录与库内状态核对通过。重复执行与库内残留只报告，不算违规 |
| Timer 延迟（所有模式的库内核对） | 无故障与其他故障时 Timer 的触发延迟不超过 3s；注入时刻的到期扫描 leader 被 kill、isolate、partition、pause、`db-blackhole`（心跳卡住，租约丢失）时，截止时间在注入前 3s 到注入后 14s 内的 Timer 最晚在注入时刻 + 14s（租约 10s、扫描间隔 2s 加接任余量 2s）触发；`db-blackhole` 与 isolate（任意目标副本）使被挂起事务持有行锁，截止时间在注入前 3s 到故障结束（至多 60s 读超时）内的 Timer 最晚在故障结束 + 3s 触发；全部副本同时下线时，下线窗口内的 Timer 最晚在恢复时刻 + 14s 触发；查不到 leader 时副本故障按 leader 处理并给出警告；任何提前触发都违规。判定细节见[多副本故障注入与压测](/operations/cluster-testing#核对) |
| `soak` | 退出码 0，`soak-summary.json` 没有违规与 RSS 警告；每次故障在 `-recover-timeout` 内恢复；运行超过保留期 + 30 分钟时 `tenuto_runs` 确有回收 |
| `bench` | 没有结果错误；副本日志里没有 `task dispatched but not claimed; redelivering`；吞吐与延迟和本页、你自己的上一次结果对比，比较时保持硬件与 MySQL 配置相同 |
| 两个测试 | `go test` 通过：GC 一轮删完且每分钟至少 1000 棵；每个 Workflow 的语句数在预算内 |
