---
title: Runtime HTTP API
description: Workflow、Workflow Task 与 Activity Runtime 端点参考
status: Internal
---

# Runtime HTTP API

<FeatureStatus status="Internal" note="由同一发布版本的 Server、SDK、Worker 和 Console 协同使用" />

Tenuto 的 Go Client 使用 JSON Runtime HTTP API。业务系统通过 SDK 调用，Console 与 Worker 使用同一协议。Runtime API 按版本协同发布，内部请求结构和端点允许随 Server、SDK、Worker 与 Console 同步演进。

## 失败应答

所有 Runtime 端点共用一套状态码。4xx 与 504 的响应体是纯文本错误信息；500、502、503 的响应体是固定文本，具体原因记录在 Server 日志的 `runtime http request failed` 一行（字段 `method`、`path`、`err`；500 记 ERROR，502、503 记 WARN）。

| 状态码 | 含义 | 例子 |
| --- | --- | --- |
| 400 | 请求本身的问题：参数不合法，或请求与目标当前的状态不相容。改正请求后重试 | `workflow type is empty`、`invalid cron_expression: ...`、对已结束的 Run 发 Signal（`workflow <run> is completed`）、过期的 task token、标识超过长度上限（`workflow id has 200 characters, the limit is 191`，上限见下文[标识长度](#标识长度)） |
| 401 | Server 配置了 `WORKFLOW_HTTP_AUTH_TOKEN`，请求没有带 `Authorization: Bearer <token>` 或 token 不对；应答带 `WWW-Authenticate: Bearer realm="tenuto"` | `unauthorized` |
| 404 | 目标不存在 | Run、Workflow ID 没有 current Run（`no current run`）、Workflow Config、Definition、Schedule、Batch Operation |
| 409 | 与已有记录或并发写入冲突。重新读取后重试 | Schedule ID 已存在、Schedule 被并发修改、current Run 已被其他请求切换、Run ID 已存在、取消已结束的 Batch Operation |
| 413 | 请求体超过 4 MiB | `request body exceeds 4194304 bytes`；Workflow Task 的提交被拒绝时 Worker 改报 `payload_size_limit_exceeded`，见 [容量上限](/operations/capacity-limits#载荷大小) |
| 415 | POST 的 `Content-Type` 不是 `application/json`（可带 `charset` 等参数），没有请求体的端点也一样 | 表单或 `text/plain` 提交：`Content-Type must be application/json` |
| 500 | Server 故障：数据库返回的非瞬时错误（缺表、数据超长等）或代码错误。原因看 Server 日志 | `internal server error` |
| 502 | 同 503 的瞬时失败发生在重发会再执行一次的端点上：`reset`、`create-schedule`、`trigger-schedule`、`start-batch`。失败不说明请求有没有部分生效（例如 Reset 的事务已提交、随后入队时连接数打满），先读状态确认再决定是否重发；带 `request_id` 的 Reset 可以用同一个 `request_id` 直接重发（Go SDK 自动重发） | `service temporarily unavailable; the request may have taken effect` |
| 503 | Server 依赖的 MySQL 或任务队列暂时不可用：连接数打满（`Error 1040`、`1203`）、锁等待超时（`1205`）、死锁（`1213`）、连接没有建立或在途中断开（`2006`、`2013`、`invalid connection`、读写超时）、TaskQ matching 分区换主或在副本间移动（gRPC `Unavailable`，或 `FailedPrecondition: partition not owned by this node`，或 TaskQ 的入队、`nack` 重试用完 `max retries exceeded`）；在途的非长轮询请求数超过 `WORKFLOW_HTTP_MAX_IN_FLIGHT`；同时重放的 Query 数达到 `WORKFLOW_QUERY_CONCURRENCY`；Signal 或 Update 遇到正在关闭的 Run（带结束命令的 Workflow Task 因新事实作废、重做的 Workflow Task 进行中，见 [Event History](/concepts/event-history)）；请求在生效之前被取消。带 `Retry-After: 1`，请求可以原样重试，Go SDK 自动重试 | `service temporarily unavailable`、`too many requests in flight; retry`、`request cancelled before taking effect; retry`、`workflow operation can not be applied because workflow is closing` |
| 504 | 请求在 Server 端等待超时 | `context deadline exceeded` |

成功应答总带 JSON 响应体（长轮询的 204 除外）；2xx 空响应体说明应答没有完整送达，Go SDK 把它当作传输错误。

Update validator 的拒绝是 400，响应体是 `protocol.Failure` 的 JSON。长轮询到期没有任务时返回 204，没有响应体：请求的等待到期与队列（TaskQ）的长轮询先到期都是这个应答。

## 标识长度

标识按字符计数（不是字节），超过上限的请求应答 400：

| 标识 | 上限 |
| --- | --- |
| Namespace、Task Queue、Activity Worker 登记的 `build_id` 与 `app`（`app` 同时是队列名）、`heartbeat_ttl`、Schedule 时区、Batch Operation 的 `reset_type` | 64 |
| Activity Type、Activity Worker 登记的 `identity` | 128 |
| 领取 Workflow Task 的 Worker identity 与 build id（`poll` 请求头）、开始 Activity 的 `worker_identity` 与 `worker_build_id`（`begin` 请求体） | 191 |
| Workflow ID、Workflow Type、Activity ID、Timer ID、Update ID、marker 名与 ID、Schedule 描述与 cron 表达式 | 191 |
| 启动与 Signal 的 `request_id` | 128 字节 |
| Batch Operation 的 `reason` | 1024 |

`register-activity-worker-version` 的 `weight` 取 32 位有符号整数范围（-2147483648 到 2147483647），超出返回 400。

子 Workflow 的 Workflow ID 是 `<父 Run ID>/<ChildID>`，整体不超过 191。Workflow 代码发出的命令（Timer ID、子 Workflow ID 与 Type、Activity ID、Activity Type、Task Queue、marker 名与 ID）超长时，Workflow Task 以 `bad_start_timer_attributes`、`bad_start_child_workflow_attributes`、`bad_schedule_activity_attributes` 或 `bad_record_marker_attributes` 失败，Run 显示 Blocked，修复代码后恢复。缺省 ID 由协程路径拼出，Update Handler 的路径含 Update ID：拼出的缺省 ID 超过上限时，路径部分换成它的哈希。子 Workflow 的缺省 ChildID、没给 `UpdateID` 的 `workflow.UpdateWithStartWorkflow` 的缺省 ID 要接在 `<Run ID>/` 之后，上限按 154 计。

MySQL 表（含 TaskQ 的表）的排序规则是 `utf8mb4_0900_bin`：标识按字节比较，区分大小写、重音与尾随空格，`order-ab12` 与 `order-AB12`、`Prod` 与 `prod`、`t` 与 `t ` 是不同的标识，与内存后端一致。

## Namespace 与寻址

按 Run ID 或 Workflow ID 寻址的端点都带 `namespace`：`get-run`、`wait-closed`、`history`、`history-page`、`query`、`signal`、`update`、`search-attributes`、`cancel`、`terminate`、`reset`、`reset-activity`、`activity-states`、`get-config`、`set-policy`。省略 `namespace` 等同于 `default`。

- 给了 `run_id` 时，Run 必须属于请求的 Namespace，同时给了 `workflow_id` 时还必须属于这个 Workflow ID；不满足时返回 404 `run not found`，与 Run 不存在相同，Run 不受影响。
- 只给 `workflow_id` 时，在请求的 Namespace 里解析它的 current Run。

Workflow Worker 的 `config`、`events`、`status` 不接受 Run ID，按请求里的 `task_token` 读取这个 Workflow Task 所属的 Run：只有持有该任务租约的 Worker 能读取。

## Workflow Runtime

| 方法 | 路径 | 用途 |
| --- | --- | --- |
| POST | `/runtime/workflow/register` | 注册 Workflow Config 并激活为 latest |
| POST | `/runtime/workflow/artifacts` | 登记 Workflow Config；缺省不改变 latest |
| POST | `/runtime/workflow/set-policy` | 修改单个 Run 的版本策略并重新调度 |
| POST | `/runtime/workflow/set-worker-target` | 设置 Workflow 的 Activity Worker target |
| POST | `/runtime/workflow/start` | 启动 Workflow；请求体见「启动请求体」 |
| POST | `/runtime/workflow/start-version` | 按 Config Version 启动 Workflow |
| POST | `/runtime/workflow/get-run` | 获取 Run |
| POST | `/runtime/workflow/wait-closed` | 长轮询等待 Run 结束；请求体见「等待 Run 结束」 |
| POST | `/runtime/workflow/list` | 查询 Run List；给出 `run_ids` 时已结束的 Run 也返回，结束的 Run 带 `closed_at`。`limit` 缺省 50、最大 1000，`run_ids` 最多 1000 个，越界返回 400。应答 `{items, total, has_more, next_page_token}`：`total` 是满足条件的 Run 总数（与翻页无关），`has_more` 表示这一页之后还有 Run；`filter.skip_total: true` 时不计算总数（`total` 为 0），Run 很多时这一页更快。翻页用 `page_token`：应答的 `next_page_token`（有下一页时非空）原样放进下一次请求，Server 从上一页最后一行之后读，深页与第一页代价相同（同 Temporal `ListWorkflowExecutions` 的 next_page_token）。token 绑定签发时的过滤条件（namespace、`run_ids`、`workflow_id`、`statuses`、`search_attributes`、`include_terminal`、`blocked_only`、`order_desc`），条件变了再用返回 400；`limit` 与 `skip_total` 可以每页不同。 过滤语义：普通键按值全等，值为空串时只匹配显式写成空串的键，缺失的键不匹配（同 Temporal SQL visibility 的 `= ''`）；`TemporalChangeVersion` 按成员匹配；多个键是「与」。 MySQL 后端为每个 (Run, 键值) 维护一行索引（`tenuto_run_search_attributes`，与搜索属性同事务写入），按搜索属性过滤的列表以按键名排序的第一个属性走索引、在数据库侧按 (created_at, run_id) 游标分页，一页只读本页的行；其余属性逐行核对，代价与第一个属性的匹配数成正比，多属性过滤时让选择性最高的属性的键名排在最前（键名按字节序比较）。 |
| POST | `/runtime/workflow/history` | 读取完整 Event History |
| POST | `/runtime/workflow/history-page` | 分页读取 Event History |
| POST | `/runtime/workflow/signal` | 发送 Signal |
| POST | `/runtime/workflow/signal-with-start` | 原子解析 current Run 或启动后发送 Signal |
| POST | `/runtime/workflow/query` | 执行 Query |
| POST | `/runtime/workflow/update` | 发送 Update |
| POST | `/runtime/workflow/update-with-start` | 原子解析 current Run 或启动后发送 Update |
| POST | `/runtime/workflow/search-attributes` | 更新 Search Attributes |
| POST | `/runtime/workflow/cancel` | 取消 Run |
| POST | `/runtime/workflow/terminate` | 终止 Run |
| POST | `/runtime/workflow/reset` | Reset Workflow |
| POST | `/runtime/workflow/reset-activity` | Reset Activity |
| POST | `/runtime/workflow/dispatch-pending` | 触发一次全量补偿：给缺少投递意图的待领取任务补写意图（应答 `workflow_tasks`、`activity_tasks` 为补写行数），补写的行由兜底扫描投递 |
| POST | `/runtime/workflow/capabilities` | 查询 Runtime capability |

### 定义登记与 Run 策略请求体

`/runtime/workflow/register` 与 `/runtime/workflow/artifacts` 使用同一个请求体，响应是 `WorkflowConfigRef` `{namespace, workflow_type, version}`：

```json
{
  "namespace": "orders",
  "workflow": { "type": "order-flow", "...": "产物 _wl.gz 数组里的一个元素" },
  "activate_if_new": false
}
```

- `register` 登记并把该内容激活为 latest，`activate_if_new` 不参与。
- `artifacts` 在 `activate_if_new` 为 `false`（缺省）时只登记，latest 保持不变；为 `true` 时采用 Worker 启动登记的语义：新内容首次出现或尚无 latest 时激活，同 hash 重复登记保持 latest。
- `tenuto-workflow-gen generate -url` 调用 `artifacts`，加 `-publish` 调用 `register`。

`/runtime/workflow/set-policy`：

```json
{
  "namespace": "orders",
  "workflow_id": "order-1001",
  "run_id": "01a1...",
  "policy": "pinned"
}
```

`workflow_id` 可省略，给出时按[寻址规则](#namespace-与寻址)校验。`policy` 取 `auto_upgrade` 或 `pinned`，其他取值返回 400（`unknown workflow policy ...`）；目标 Run 已结束时返回 400，body 为 `cannot set policy: workflow <run_id> is <status>`。调用清除该 Run 的 `config_error` 并重新调度 Workflow Task，响应是更新后的 Run。

## Visibility 与管理

| 方法 | 路径 | 用途 |
| --- | --- | --- |
| POST | `/runtime/workflow/list-namespaces` | Namespace 列表 |
| POST | `/runtime/workflow/get-config` | Workflow Config 详情 |
| POST | `/runtime/workflow/list-configs` | Workflow Definition 列表 |
| POST | `/runtime/workflow/list-workers` | Worker 列表 |
| POST | `/runtime/workflow/list-task-queues` | Task Queue 列表 |
| POST | `/runtime/workflow/run-stats` | 一个 Namespace 内按状态聚合的 Run 数量 |
| POST | `/runtime/workflow/activity-states` | Activity mutable state |
| POST | `/runtime/workflow/register-activity-worker-version` | 注册 Activity Worker Build ID |
| POST | `/runtime/workflow/heartbeat-activity-worker-version` | 刷新 Activity Worker Build ID TTL；登记不存在（从未登记，或到期超过一天后被清理）时应答 404，Worker 应重新调用 `register-activity-worker-version` |
| POST | `/runtime/workflow/deregister-activity-worker-version` | 注销 Activity Worker 的路由，`{namespace, identity, build_id}`；`Worker.Stop()` 调用 |
| POST | `/runtime/workflow/shutdown-worker` | 结束一个 Worker 实例在本副本上在途的领取长轮询（Workflow Task 与 Activity Task，应答 204），`{namespace, identity, session}`，`session` 即该实例请求头 `X-Workflow-Worker-Session` 的值；之后 2 分钟内这个 session 的新 poll 立即应答 204。`Worker.Stop()` 在断开连接之前调用；缺少 `identity` 或 `session` 时 400 |
| POST | `/runtime/workflow/start-batch` | 受理批量操作：`{"req":{namespace,type,filter,reason,reset_type}}`，返回 202 与 `pending` 记录，后台异步处理；请求体里有不认识的字段（包括 `filter` 里的，例如 `workflow_type`）、`type` 未知或 Reset 缺 `reset_type` 时返回 400，不产生记录 |
| POST | `/runtime/workflow/get-batch` | `{namespace, operation_id}`，返回记录的状态与进度；不存在时 404 |
| POST | `/runtime/workflow/list-batches` | `{namespace, offset, limit}`，按创建时间从新到旧分页，`{items, total}`；`limit` 缺省 50 |
| POST | `/runtime/workflow/cancel-batch` | `{namespace, operation_id}`，取消 `pending` / `running` 的批量操作并返回最新记录；已取消时原样返回，已结束时 409 |

批量操作记录的字段：`id`、`namespace`、`type`、`filter`、`reset_type`、`reason`、`status`（`pending` / `running` / `completed` / `failed` / `cancelled`）、`total_count`、`succeeded_count`、`failed_count`、`skipped_count`、`errors`（最多 20 条 `{run_id, message}`）、`created_at`、`started_at`、`finished_at`、`updated_at`。各计数对每种类型的含义与选择、恢复语义见 [Batch Operation](/operations/batch-operations)。

## Schedule

```text
/runtime/workflow/create-schedule
/runtime/workflow/get-schedule
/runtime/workflow/update-schedule
/runtime/workflow/delete-schedule
/runtime/workflow/pause-schedule
/runtime/workflow/resume-schedule
/runtime/workflow/list-schedules
/runtime/workflow/trigger-schedule
```

`create-schedule` 的请求体用 `workflow_type` 指定要启动的 Workflow Type，`catchup_window`（纳秒，可省略）是补触发窗口：省略或 0 取 365 天，小于 10 秒返回 400，`update-schedule` 的 `update.catchup_window` 同样校验；Schedule 的应答带 `catchup_window`、`missed_catchup_window`、`buffer_dropped` 与 `start_failed`（见 [错过触发](/develop/scheduling#触发流程与错过触发)）。`list-schedules` 的 `filter.workflow_type` 按它过滤。每次触发启动的 Run 的 Workflow ID 是 `schedule-<Schedule ID>-<名义触发时间>`，搜索属性带 `TemporalScheduledById`（Schedule ID）与 `TemporalScheduledStartTime`（名义触发时间，UTC RFC 3339 秒级）；`list` 与 `start-batch` 的 `filter.search_attributes` 写 `{"TemporalScheduledById": "<Schedule ID>"}` 选出这个 Schedule 的全部 Run。这两个键与 `TemporalChangeVersion` 由 Server 维护，`search-attributes` 写入它们返回 400。

`trigger-schedule` 的请求体是 `{namespace, schedule_id}`，应答是这次启动的 Run `{workflow_id, run_id}`，Workflow ID 取调用时刻（同一秒内重复触发得到同一个 Run），不改变 Schedule 的下一次执行时间；`SKIP` 下上一次触发的执行链仍在运行时返回 409 `previous scheduled run is still running`。

## 启动请求体

`workflow_type` 是 `@Workflow` 的 `type`，选择定义；`workflow_id` 标识这次执行，留空时服务端生成 UUIDv7 文本并在响应里返回。

| 路径 | 请求体 | 响应 |
| --- | --- | --- |
| `start` | `{namespace, workflow_type, workflow_id?, input, request_id?, header?}` | `{run_id, workflow_id}` |
| `start-version` | `{ref, workflow_id?, input, header?}` | `{run_id, workflow_id}` |
| `signal-with-start` | `{namespace, workflow_type, workflow_id?, start_input, signal_name, signal_input, request_id?, header?}` | `{run_id, workflow_id, event_id}` |
| `update-with-start` | `{namespace, workflow_type, workflow_id?, start_input, update_name, update_id, update_args, wait_stage, header?}` | Update 阶段与结果，含 `run_id`、`workflow_id` |

`header` 是字符串到字符串的对象，随新 Run 保存，每个 Activity Task 的 `header` 字段带上同样的值；JSON 编码后超过载荷上限（`WORKFLOW_PAYLOAD_SIZE_LIMIT_BYTES`，缺省 2 MiB）返回 400。`signal-with-start` 与 `update-with-start` 复用进行中的 Run 时忽略它。`create-schedule` 同样接受 `header`，每次触发的 Run 都带上。继承规则见 [把 ctx 里的值带进 Activity](/develop/context-propagation)。

`start-version` 的 `ref` 是 `{namespace, workflow_type, version}`，指定一份已登记的配置内容版本；版本不存在时返回 404。

`start` 在该 Workflow ID 已有进行中的 Run 时返回 `current run conflict`；`signal-with-start` 与 `update-with-start` 复用进行中的 Run。三者在 current Run 已结束时都启动新 Run，新 Run 使用该 Workflow Type 当前 active 的 Program。

`request_id`（至多 128 字节，超出返回 400）让调用方安全地重发应答丢失的请求。`start` 的 `request_id` 记在 `WorkflowStarted` 里：Workflow ID 的 current Run（运行中或已结束）由同一个 `request_id` 启动时，应答这个 Run，不报冲突、不启动新 Run。`signal` 与 `signal-with-start` 的 `request_id` 记在 `WorkflowSignaled` 里：同一个 Run 上同一个 `request_id` 只记一条，重发应答这条 Signal 的 `event_id`。`signal` 寻址的 Run 已结束时，这个 `request_id` 已经记下的应答第一次的 `event_id`（第一次应答 0 的缓冲 Signal 在 Run 结束时已写入 History，重发应答它的事件 ID），没有记下的返回 400。只给 `workflow_id` 时寻址重发时的 current Run：两次请求之间启动了新 Run 时，新 Run 上没有这个 `request_id`，按新的 Signal 处理。`signal-with-start` 启动新 Run 时 `request_id` 同时记在 `WorkflowStarted` 里；同一个 request ID 的重发：current Run（运行中或已结束）记过这条 Signal，或 current Run 的链（continue-as-new、失败重试）由这个 request ID 启动时，返回第一次的 Run 与 `event_id`，不启动新 Run、不再记 Signal。Go SDK 为每次调用生成 request ID，见 [瞬时错误与重试](/sdk/client#瞬时错误与重试)。

`signal` 的应答是 `{event_id}`。`event_id`（`signal` 与 `signal-with-start`）是这条 `WorkflowSignaled` 的事件 ID；Signal 在 Workflow Task 进行期间（已被 Worker 领取、尚未关闭）到达时为 0：它已经持久化、在缓冲区里，这个 Workflow Task 关闭时才写入 History、分配事件 ID，见 [Event History](/concepts/event-history#执行期间到达的事实)。同一个 `request_id` 的重发在写入 History 之前应答 0，之后应答真实的事件 ID。

## 载荷中的数字

请求体里的用户载荷（`input`、`start_input`、`signal_input`、Schedule 的 `input`、Activity 的 `output` 与心跳 `details`、Workflow 命令的输入输出）按数值原样进入 History：整数解码为 int64，超出 int64 范围的正整数为 uint64，带小数点或指数的为 float64。超过 2^53 的整数不经过浮点数，精度不丢失。超出 64 位范围、又写成不带指数的整数：文本与 Go `encoding/json` 编码某个 `float64` 的结果一致时（例如 `100000000000000000000`）按 float64 接收，其余返回 400。

## Workflow Task Runtime

Workflow Worker 使用 `/runtime/workflow-task/*`：

```text
poll · ack · nack · config · events · status
complete · activation · complete-activation · timed-out · failed
```

`config`、`events`、`status` 的请求体是 `{task_token, program_version?}`，读取 token 所属的 Run。`complete` 提交按完整 History 重放得到的命令；`activation` 与 `complete-activation` 是 Execution Cache 命中时的增量激活与提交。两组端点都只接受 Workflow Task 的 token。

`failed` 的请求体是 `{task_token, cause, reason}`，`cause` 只接受 Worker 的失败原因：`non_deterministic_error`（重放与 History 不一致）、`execution_session_invalid`（Execution Cache 的 session 校验失败，下一次从完整 History 恢复）、`workflow_panic`（Workflow 代码或解释器 panic，见 [Failure 参考](/reference/failures#workflow-代码的-panic)）、`payload_size_limit_exceeded`（命令总量超过上限，或 `complete` 被 413 拒绝，见 [容量上限](/operations/capacity-limits#载荷大小)）。`unhandled_events`、`run_resumed`、`reset_workflow` 由 Server 写入（Workflow Task 需要重做，不计连续失败、不退避），`force_close` 由 Server 在不经过 Workflow Task 关闭 Run 时写入（伴随终态事件，见 [Failure 参考](/reference/failures#服务端关闭-run-时的-workflow-task)），Worker 上报它们或其他取值返回 400。`unhandled_events` 只在一批含结束 Workflow 的命令（Complete、Fail、Cancel、ContinueAsNew）、而 Workflow Task 执行期间有需要 Workflow 处理的事实（Signal、Update、取消请求、Activity / Timer / 子 Workflow 的结果）进了缓冲区时写入；其他命令照常提交，缓冲的事实随完成写入 History、交给下一个 Workflow Task。

## Update 请求体

`/runtime/workflow/update`：

```json
{
  "namespace": "orders",
  "workflow_id": "order-1001",
  "run_id": "",
  "name": "change-limit",
  "update_id": "req-1",
  "wait_stage": "Completed",
  "args": [{"encoding": "json/plain-v1", "data": "NTAwMA=="}]
}
```

`/runtime/workflow/update-with-start`：

```json
{
  "namespace": "orders",
  "workflow_type": "order-flow",
  "workflow_id": "order-1001",
  "start_input": {"order_id": "order-1001"},
  "update_name": "change-limit",
  "update_id": "req-1",
  "update_args": [],
  "wait_stage": "Accepted"
}
```

`args` / `update_args` 按 Handler 业务参数的顺序排列，零参数 Handler 传空数组。`wait_stage` 取 `Accepted` 或 `Completed`（区分大小写），省略为 `Accepted`；其他取值返回 400。响应是 `{update_id, run_id, accepted_event_id, stage, outcome}`；`run_id` 是接受这次 Update 的 Run，之后按它等待结果；`accepted_event_id` 是 `WorkflowUpdateAccepted` 的事件 ID，只在应答停在 `Accepted` 阶段、而这条事件仍在缓冲区里（Update 在 Workflow Task 进行期间被接受，这个 Workflow Task 关闭时才写入 History，见 [Event History](/concepts/event-history#执行期间到达的事实)）时为 0；等 `Completed` 的应答与写入 History 之后的重发带真实的事件 ID；`outcome` 在 Update 完成后出现，只含 `success`（结果 Payload）或 `failure`（`message`、`type`、`timeoutType`、`nonRetryable`、`details`、`cause`）之一。

## 等待 Run 结束

`/runtime/workflow/wait-closed` 的请求体是 `{namespace, workflow_id?, run_id, timeout_millis?}`。Run 已结束或在等待期间结束时应答 `{run, close_event}`：`run` 与 `get-run` 的 `run` 相同，`close_event` 是这个 Run 的结束事件（`WorkflowCompleted`、`WorkflowFailed`、`WorkflowCancelled`、`WorkflowTerminated` 或 `WorkflowContinuedAsNew`）。等待到期、或 Server 停止时 Run 仍在运行，应答 204 且没有响应体，调用方再发一次。`timeout_millis` 省略时等 30s，最长 60s。

只等请求寻址的这一个 Run：`WorkflowContinuedAsNew` 的 `nextRunId` 与带 `newExecutionRunId` 的 `WorkflowFailed` 指向下一个 Run，调用方对它再发一次（SDK 的 `WorkflowRun.Get` 就是这样跟随执行链）。Run 由受理请求的 Server 副本结束时立即应答，由其他副本结束时最多晚 100ms，见 [跨副本唤醒](/develop/updates#跨副本唤醒)。

## Activity Runtime

Activity Worker 使用 `/runtime/activity/*`：

```text
poll · ack · nack · begin · heartbeat
cancellation · complete · fail · release
```

`begin`、`heartbeat`、`cancellation`、`complete`、`fail`、`release` 的请求体只寻址一次 Attempt，不带任务载荷（与 Temporal 的 task token 加 identity 相同）：

| 字段 | 含义 |
| --- | --- |
| `task_token` | 必填，租约里 `task.task_token` 的值 |
| `worker_identity`、`worker_build_id` | 可选，记进 `ActivityStarted` 与 Activity state，只用于观测 |
| `request_id` | 只用于 `begin`：Worker 为每份投递生成一次（SDK 用 UUID），最长 128 字节 |
| `details` / `output` / `failure` | 分别用于 `heartbeat`、`complete`、`fail` |

`begin` 把 Attempt 记为 started 并答复 `{execute, reason, started_time, payload_size_limit}`。`execute` 为 `true` 时 `started_time` 是 Server 记下的 Attempt 开始时间（`activity.Info.StartedTime`），`payload_size_limit` 是 Activity 结果与心跳详情的字节上限（见 [容量上限](/operations/capacity-limits#载荷大小)），Worker 立即 `ack` 队列租约，然后执行 Activity；之后 Attempt 的存活由 StartToClose、ScheduleToClose 与 Heartbeat 超时判定。应答丢失后重发的 `begin` 带同一个 `request_id`，Server 把它认作开始这次 Attempt 的同一个请求，返回 `execute: true` 与原来的 `started_time`（Temporal `RecordActivityTaskStarted` 的 RequestId 语义）。Attempt 已由别的请求开始、已结束或任务已过期时 `execute` 为 `false`（`reason` 如 `attempt_already_started`、`activity_closed`、`stale_task`），Worker `ack` 丢弃这份投递。Run 收到取消请求不影响 `begin`：Workflow 代码可能在取消之后调度清理 Activity。

`ack` 只清理队列，结局在此之前已经落库（`begin` 记下 started，或 `begin` 判定不执行），因此任务队列的确认失败不让请求失败：TaskQ 分区换主期间重试用完、租约属于旧的 ownership epoch（`stale ack token`）时 `ack` 仍应答 200，Server 记 WARN `task queue ack failed`。任务在可见性超时（TaskQ 默认 60s）后重新投递，`begin` 按 started 返回 `attempt_already_started`，Worker 确认丢弃。`/runtime/workflow-task/ack` 相同：Worker 在结果上报之后确认，重新投递的 Workflow Task 已关闭，Server 在 `poll` 里确认丢弃。`nack` 发生在结局落库之前，任务队列暂时不可用时应答 503，Worker 重试。

`heartbeat` 记录进度并答复 `{cancel_requested, reason}`：

- Workflow 请求取消这个 Activity 时 `reason` 为 `activity_cancel_requested`。Worker 取消 Activity 的 `ctx`；Activity 以取消错误或 `context.Canceled` 结束时，Worker 用 `fail` 上报 `type` 为 `CanceledError` 的失败（带取消错误的 details），Server 记 `ActivityCancelled`；Activity 返回成功或其他错误时照常上报。
- Run 已关闭（`run_closed`、`run_cancelled`、`run_terminated`）、Run 不存在（`run_not_found`，例如已被 retention 回收；以 200 答复而不是 404，Worker 才能与反向代理的 404 区分）、Activity 已结束（`activity_closed`）或这次 Attempt 已过期（`stale_task`）时 Worker 取消 `ctx`，之后不上报这次 Attempt 的结果。心跳请求得到其他错误时只算一次失败的心跳。

`cancellation` 只做上面的取消检查，不记录心跳。

`release` 交还一个已开始、因 Worker 停止而没有结果的 Attempt，请求体是 `{task_token, worker_identity, worker_build_id}`。Server 不记失败，把 Attempt 恢复为待派发、序号不变、stamp 递增（被交还的执行晚到的结果按过期丢弃），从交还时刻起算 Schedule-To-Start 并立即重新派发；Attempt 已结束、已过期或尚未开始时什么也不做。`Worker.Stop()` 调用它，见[运行 Worker](/develop/workers#优雅退出)。

`poll` 返回的租约是 `{task, token}`：`token` 是队列的租约凭据，`ack` / `nack` 原样带回；`task` 的字段是 snake_case（`type`、`namespace`、`workflow_id`、`workflow_type`、`run_id`、`activity_id`（即 `activity.Info.ActivityID`）、`scheduled_event_id`、`scheduled_time`、`attempt`、`stamp`、`activity_type`、`task_queue`、`input`、`task_token`、`last_heartbeat_details`、超时字段以纳秒计等）。

## Task Token

Workflow Task 和 Activity Task 使用 Server 签发的 HMAC Task Token。Token 只签寻址与 fence 字段：任务类型、Namespace、Workflow ID / Type、Run、Scheduled Event、Attempt、Stamp、Activity ID / Type、Task Queue、四个超时、execution 与 sticky generation、activation ID 和目标 Worker。Activity 输入、心跳详情、trace context 不进 Token，Token 的长度与载荷大小无关（与 Temporal `common/tasktoken` 相同）。Worker 应原样回传 Token。

Token 的格式随这次改动变化，之前签发的 Token（包括外部系统为异步完成保存的 Token）不再能被校验：升级前完成或放弃在途的异步完成，升级后由 Activity 重新签发。

## 鉴权

Server 内置两种可选的身份认证，缺省关闭：`WORKFLOW_HTTP_AUTH_TOKEN` 要求 `/runtime/*` 与 `/admin/*` 带 `Authorization: Bearer <token>`（`/health/*` 不校验），`WORKFLOW_HTTP_TLS_CLIENT_CA_FILE` 在 TLS 握手阶段要求客户端证书。两者只认证、不授权：通过认证的调用方可以读写全部 Namespace、登记 Program、冒充 Worker。按调用方或 Namespace 授权由网关承担，路径分组与配置见 [安全部署](/deploy/security)。

```bash
curl -X POST -H 'Content-Type: application/json' -H "Authorization: Bearer $TENUTO_AUTH_TOKEN" \
  -d '{}' http://localhost:7400/runtime/workflow/list-namespaces
```

## 分区管理

`/admin/partitions` 与 Runtime API 在同一个 HTTP 端口上，认证与 Runtime API 相同（配置了 token 时同样要求 Bearer token），只对运维网段开放；memory 后端应答 501。

| 方法 | 请求 | 应答 |
| --- | --- | --- |
| GET | `?queue=<物理 queue 名>` | `{queue, read, write}` |
| POST | `{"queue": "<物理 queue 名>", "partitions": <n>}`，`Content-Type: application/json` | `{queue, read, write, previousRead, previousWrite}` |

POST 把读写分区数都设为 `n`，只增不减：`n` 小于当前值时 409；`n` 取 1–1024，越界 400；`Content-Type` 不是 JSON 时 415。

## Activity worker target

`POST /runtime/workflow/set-worker-target` accepts `{namespace, workflow_type, target_worker_identity}` and returns the new `WorkflowConfigRef`. An empty target restores default scheduling. The target must be an online compatible Activity worker in the namespace. The endpoint returns HTTP 400 with an explanatory message for unavailable or incompatible targets.

The saved version applies to new runs, including future schedule starts. Existing runs and activity retries retain their original target. Workflow orchestration keeps its existing workflow-task routing. `list-configs` exposes `target_worker_identity` and `target_worker_status`; `activity-states` exposes the persisted `targetWorkerIdentity` alongside the actual `workerIdentity` and `workerBuildId` after start; an activity state carries no build of its own.

### Reset 边界

`reset` 与 `reset-activity` 的请求体带 `namespace`（省略为 `default`），按「Namespace 与寻址」的规则定位 Run。`reset` 的请求体是 `{namespace, workflow_id?, run_id, reason, reset_type, reset_event_id, reapply_exclude_types, request_id}`，`reset-activity` 的请求体是 `{namespace, workflow_id?, run_id, activity_id, reset_heartbeat, reason}`：`activity_id` 指定 Run 里一个尚未关闭的 Activity（同一 Run 里未关闭的 Activity 的 ID 互不相同），没有时返回 400。

`reset_event_id` 接受 WorkflowTaskStarted、Completed、Failed、TimedOut。Started 保留至该事件；关闭事件映射到同轮 Started。新运行保留此前已提交轮次的历史，重新执行所选轮次及后续步骤，沿用原运行配置版本与目标 worker。首次/末次 WorkflowTask 选择遵循相同映射。

`/runtime/workflow/reset` 要求 `reset_type`（`first_workflow_task` 或 `last_workflow_task`）或 `reset_event_id`，二者选一；缺少定位时返回 400。可选的 `request_id`（最长 128 字节）让重复的请求返回第一次 Reset 出的 `run_id`，见 [Reset 的 request_id 去重](/operations/reset#request-id-去重)。Batch Reset 只接受 `reset_type`，缺少时创建被拒绝（400）。

重置点上未结束的 Activity 与 Timer 不阻止 Reset：未开始的 Activity 在新 Run 里以 Attempt 1 重新派发，已开始的写 `ActivityFailed`（`ResetWorkflowError`），未触发的 Timer 保留原 deadline，规则见 [分叉点上未结束的 Activity 与 Timer](/operations/reset#分叉点上未结束的-activity-与-timer)。重置点上有未结束的子 Workflow 时返回 400 `cannot reset: pending child workflows exist at reset point`。校验发生在终止原 Run 之前，失败的请求不影响原 Run。终止被 reset 的 Run 与创建新 Run 在同一个事务里提交：写入失败时原 Run 保持运行，没有新 Run。Console 的 Reset 弹窗直接展示错误。
