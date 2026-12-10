# Tenuto

Tenuto 是面向 Go 应用的持久化 Workflow 编排平台。Workflow 用普通 Go 编写，由生成器编译为确定性的 WLang Program；Tenuto Server 保存 Event History 与当前执行状态，负责 Activity、Timer、Signal、Update、Child Workflow 的调度、重试和超时；Worker 按历史确定性地重放 Program，业务进程或 Server 重启后，Run 从已提交的状态继续执行。仓库包含 Go SDK、Workflow 编译器、解释器 Worker、HTTP Server（内存与 MySQL 两种后端）、Next.js Console 和中文文档站。

文档站：<https://donutnomad.github.io/tenuto/>

## 功能

- **持久化执行**：Activity、Timer、Signal、Query、Update、Child Workflow 与 Continue-As-New，状态跨进程保存，崩溃后自动恢复。
- **普通 Go 编写 Workflow**：`@Workflow` / `@Activity` 注解生成类型化调用桥与可注册产物；`workflow.Go`、`WaitGroup`、Channel、Selector 由确定性协作式调度器执行。
- **确定性 SDK**：`workflow.Now`、`SideEffect`、`GetVersion`、`RandomUUID`、`RandomInt` 把非确定性值固化到 History。
- **强类型 Update 与 Application Error**：Handler 返回 Result 与 error，Update-With-Start 支持同步业务接口。
- **版本与路由**：定义按内容哈希版本化，版本是 Run 的属性（`pinned` / `auto_upgrade`）；Activity 按 Task Queue 投递，Worker 领取时按它这个 Build ID 上报的契约校验。
- **多租户与可见性**：Namespace 隔离 Run、配置、队列与 Worker 路由；Search Attributes 与 Run 列表查询。Namespace 是寻址范围，不是权限边界：Server 内置可选的 Bearer token 与 mTLS 认证（缺省关闭），按调用方分权由网关承担，见 [安全部署](docs/deploy/security.md)。
- **生产运行时**：MySQL mutable state、TaskQ matching、Sticky 增量激活、Schedule、Reset、批量操作与保留期清理。
- **Console**：Run、Event History、Worker、Schedule 管理，以及基于浏览器 WASM 重放的源码级 Trace 调试台。

## 环境要求

| 工具 | 版本 | 用途 |
| --- | --- | --- |
| Go | `go.mod` 声明的版本 | Server、SDK、Worker、编译器与 Console WASM 模块 |
| Node.js | 20+ | Console 与文档站 |
| pnpm | 10+ | Console 与文档站依赖 |
| make、curl、lsof | 系统自带版本 | 开发命令与健康检查 |

本地开发使用内存后端，不需要数据库。生产部署使用 MySQL：首次部署与每次升级先执行 `tenuto-server migrate`（版本化、只向前的 schema 迁移），再启动 Server，见 [部署 Tenuto Server](docs/deploy/server.md)。

## 快速开始

```bash
git clone https://github.com/donutnomad/tenuto && cd tenuto
pnpm --dir console install
make dev
```

`make dev` 构建 Console 的 WASM 重放模块，在后台启动内存后端的 Tenuto Server（`http://localhost:7400`）与 Demo Worker/Seeder，再在前台启动 Console（`http://localhost:7401`）。Demo 在 `demo` Namespace 下创建线性流程、并发 fan-out、重试、Child Workflow 与 Trace 样例，日志写入 `.run/`。`make stop` 停止后台进程。

另开一个终端运行下面的示例 Worker，再启动一次 Run：

```bash
make build-example
./bin/tenuto-startup-example          # 连接 http://localhost:7400，Namespace startup-demo

curl -sS http://localhost:7400/runtime/workflow/start \
  -H 'Content-Type: application/json' \
  -d '{"namespace":"startup-demo","workflow_type":"startup-greeting","workflow_id":"greeting-1","input":{"name":"tenuto"}}'
```

在 Console 的 `startup-demo` Namespace 中查看这次 Run 的 Event History 与 Trace。完整步骤见 [五分钟快速开始](docs/quickstart/index.md)。在自己的 Go 模块里接入（`go get`、注解、生成、注册 Workflow 与 Activity）见 [接入已有项目](docs/quickstart/integrate.md)。

多个服务进程协作的完整业务示例在 [`examples/shop`](examples/shop)：下单、支付、仓储三个服务加 Tenuto Server，`./examples/shop/run-demo.sh` 一键演示重试幂等、补偿、Signal 与服务宕机后恢复，不需要数据库。

## 最小示例

Workflow 与 Activity 写在同一个包里（[`docs/examples/startup-workflow/workflow.go`](docs/examples/startup-workflow/workflow.go)）。生成器读取注解，产出 `CallSayHello` 调用桥、包级 `RegisterActivities` 和嵌入二进制的 `WorkflowDefinition()`：

```go
package startupflow

import (
	"context"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
)

type GreetInput struct {
	Name string `json:"name"`
}

type GreetOutput struct {
	Message string `json:"message"`
}

type SayHelloInput struct {
	Name string `json:"name"`
}

type SayHelloOutput struct {
	Message string `json:"message"`
}

// @Workflow(type="startup-greeting",name="Startup Greeting",policy=auto_upgrade,version=v1)
func Greet(ctx workflow.Context, in GreetInput) (GreetOutput, error) {
	out, err := CallSayHello(ctx, SayHelloInput{Name: in.Name})
	if err != nil {
		return GreetOutput{}, err
	}
	return GreetOutput{Message: out.Message}, nil
}

// @Activity(type="startup.say-hello",queue="startup")
func SayHello(_ context.Context, in SayHelloInput) (SayHelloOutput, error) {
	return SayHelloOutput{Message: "hello " + in.Name}, nil
}
```

一个 Worker 同时执行这个包的 Workflow 与 Activity：启动时先上报 Activity 路由，再登记随二进制发布的 Workflow 定义，然后开始拉取任务。节选自 [`docs/examples/startup-workflow/worker/main.go`](docs/examples/startup-workflow/worker/main.go)：

```go
c, err := client.Dial(client.Options{HostPort: url, Namespace: namespace})
if err != nil {
	return err
}
defer c.Close()

registry := activity.NewRegistry()
if err := startupflow.RegisterActivities(registry); err != nil {
	return fmt.Errorf("register activities: %w", err)
}
w, err := worker.New(c, worker.Options{
	Workflows:          []registration.Definition{startupflow.WorkflowDefinition()},
	Activities:         registry,
	Identity:           "startup-worker-1",
	BuildID:            "startup-v1",
})
if err != nil {
	return err
}
w.Start(ctx)
defer w.Stop() // 优雅停止：等在途任务结束，注销 Activity 路由
if err := w.WaitReady(readyCtx); err != nil {
	return fmt.Errorf("worker ready: %w", err)
}
```

应用代码用同一个 Client 启动 Workflow 并等待结果：

```go
run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "greet-ada"}, "startup-greeting", startupflow.GreetInput{Name: "Ada"})
if err != nil {
	return err
}
var out startupflow.GreetOutput
if err := run.Get(ctx, &out); err != nil {
	return err
}
```

导入路径：`github.com/donutnomad/tenuto/sdk/client`、`github.com/donutnomad/tenuto/sdk/worker`、`github.com/donutnomad/tenuto/sdk/activity`、`github.com/donutnomad/tenuto/sdk/registration`。

## 仓库结构

```text
tenuto/
├── sdk/            # 业务代码使用的 Go SDK
│   ├── workflow/   #   Workflow API：Activity 调用、Timer、并发原语、Signal/Query/Update、确定性值
│   ├── activity/   #   Activity 注册表、Activity 上下文与 heartbeat
│   ├── apperror/   #   Application Error
│   ├── client/     #   客户端：启动、Signal、Query、Update、取消、终止、读取、Schedule、批量操作
│   ├── worker/     #   Worker：拉取并执行 Workflow Task 与 Activity Task
│   ├── registration/ # 随二进制发布的 Workflow 定义
│   └── internal/   #   SDK 实现细节：runtime HTTP 传输层
├── compiler/       # Workflow 编译器：Go 源码 → WLang Program 与可注册产物（tenuto-workflow-gen）
├── program/        # Program 与 Workflow 定义模型、解析和线上格式
├── protocol/       # 跨进程契约：任务载荷、Payload、Failure、Update、History 事件与命令
├── server/
│   ├── cmd/tenuto-server/ # Tenuto Server 入口与统一 go:generate 指令
│   ├── app/        #   组合根：按后端装配依赖
│   ├── biz/        #   领域模型（definition、execution、dispatch、schedule）、用例与执行引擎
│   ├── http/       #   Runtime HTTP handler
│   ├── infra/      #   内存后端、MySQL 持久化（GORM + gsql）、TaskQ、选主、SQL schema 与迁移
│   ├── integration/ #  端到端集成测试
│   └── demo/       #   `make dev` 使用的 Demo Worker/Seeder
├── telemetry/      # 遥测配置、slog 与运行时装配
├── cmd/tenuto-cluster/ # 多副本故障注入与压测工具（docs/operations/cluster-testing.md）
├── internal/       # 仓库内部共享实现：Worker 运行时（worker/）、WLang 解释器与增量激活（executor/）、JSON 数值
├── console/        # Next.js Console；console/wasm 是浏览器重放模块
├── examples/shop/  # 多进程业务示例：独立 Go 模块，三个服务 + Tenuto Server
└── docs/           # VitePress 中文文档站、可运行示例（docs/examples）与 Agent skill（docs/skills/tenuto）
```

## Mutable State 架构

Tenuto Server 用两层数据描述一个 Run，二者在同一个事务内一起更新：

- **Event History** 是 append-only 的事实日志。Workflow 的每个外部结果（Activity 完成、Timer 触发、Signal、Update、Child 关闭）都写成事件，Worker 按 History 重放 Program，得到相同的命令序列。
- **持久化 mutable state** 是当前调度状态的唯一权威：`ActivityState`、`TimerState`、`ChildWorkflowState` 每个 pending 项一行，主键为 `run_id + scheduled_event_id`；`WorkflowExecutionState` 保存 Run 级投影（open Workflow Task、搜索属性等），sticky 会话（`sticky.Session`）与它存在同一行、不经投影维护。判断 attempt、是否 started、是否终态，一律读 mutable state。

两层由 `server/biz/domain/execution` 的 `ExecutionManager` 统一提供：它组合 History、Run 与各类 state 的存储接口，`RunInTx` 在一个事务内执行 History 追加与 state 读写。内存后端（`server/infra/memory`）与 MySQL 后端（`server/infra/persistence`）实现同一接口契约。

不变式：

1. **同一事务提交**：History 追加与对应 state 的 upsert 在同一个 `RunInTx` 内提交，二者不会只写一半。Run 行的状态变更是 `Run` 上的方法（终态、升级与配置诊断、运行中策略、截止时间），由 `execution` 包里接收调用方 `ExecutionTx` 的函数与同一业务事实的事件一起提交，引擎不直接写存储；continue-as-new 与带重试的失败，接续 Run（Run 行、`WorkflowStarted`、current 切换、重试的退避 timer）与旧 Run 的终态事件、终态 Status 在同一个事务里提交，没有只写一半的窗口。WFT 的调度意图与产生它的事实同事务提交：启动（含 SignalWithStart、UpdateWithStart）、接续 Run、Signal、Update、取消请求、WFT 完成（进行期间到达的事实、Marker、Update 完成、立即取消的 Activity）与作废、WFT 超时、Activity 完成、失败与超时（不再重试时）、Timer 触发、子 Run 关闭传播、set-policy 恢复，都在事务末尾调用 `execution.EnsureWorkflowTaskScheduled`，需要 WFT 时同事务追加 `WorkflowTaskScheduled` 并写 WFT 的投递意图（`tenuto_run_tasks` 行）；Run 不在 Running、因 ConfigError 暂停、处于 WFT 失败退避、或是仍在首个 WFT 退避期内的重试 Run 时不调度，没有事务外的调度。提交后引擎立即投递这行（快路径）并记一次投递（`RecordRunTaskDelivery`，按快照 CAS），领取它的 `StartWorkflowTask` 事务删除它，暂停与 Run 终态的事务删除 Run 的投递意图。测试二进制里两个后端在 `RunInTx` 提交前核对：execution state 的 `NeedsWorkflowTask` 为真时，本事务必须写了这个 Run 的 WFT 投递意图，或 Run 处于上述不调度的状态之一，否则事务失败。Activity 的投递意图同样与让 attempt 可派发的事实同事务提交：WFT 完成的调度命令写首个 attempt 的行（attempt 1、stamp 1），失败或超时后重试写新 attempt、stamp 的延迟行（`fire_at` 为 `NextAttemptAt`），Worker 停止交还、Reset Activity 与 Reset Workflow 带进新 Run 的未开始 Activity 写立即行；`StartActivity` 的事务删除它，没有开始就结束的 Activity（取消、ScheduleToStart 等超时）在结束的事务里删除，契约不兼容的领取把它推后到退避之后（`DeferRunTask`）。提交后快路径按 `ActivityTaskFromState` 从 state 重建任务投递，`fire_at` 在 4 秒内的延迟行在本进程挂 timer 到期投递，更远的留给扫描。补投由 leader 的兜底扫描（`engine.DueScanner`，锁名 `workflow:due-scanner-v2`，每 2 秒）负责：每轮读 `fire_at` 已到的行（`ListDueRunTasks`，至多 500 行），按 state 判定陈旧（WFT：Run 已终态或暂停、WFT 已关闭或已 started；Activity：不是 Scheduled 或 attempt、stamp 与行不同）的用带 `deliveries`、`fire_at` 条件的单语句删除（`DeleteStaleRunTask`），其余投递并记一次投递；投递之后没有被领取的行按投递次数翻倍的等待（30 秒起，最长 1 小时）再投，入队失败的行推后 2 秒（`DeferRunTask`；一次入队有 2 秒期限，TaskQ owner 失联时超时按入队失败处理，触发 handler 不会因它占住触发槽位与 Workflow 级锁）。提交副本在投递前退出、入队失败、投递在队列里丢失、进程重启丢掉本地 timer，都由这个扫描兜底；sticky 路由在投递时按会话解析（`sticky.Session.Routable`），schedule-to-start 期限从 open WFT 的调度时间（`OpenScheduledAt`）推导，投递晚了不推后它；这个期限是到期事项的一种（`DueStickyFallback`，见不变式 4），到期时清除会话、改投普通队列。派发记录表（`tenuto_task_dispatches`）已由迁移 `0007` 删除。投递意图另有四种子 Workflow 与 Run 关闭后动作的种类（D13，键 `(run_id, kind, scheduled_event_id)`）：`child_start`（行属父 Run，`scheduled_event_id` 是父 `ChildWorkflowStarted` 事件 ID，即子关联的主键；父 WFT 完成事务里的 StartChild 命令写它，动作是建子 Run 并回写父 Run 的子关联）、`child_cancel`（同一个键形状，RequestCancelChild 命令写它，动作是对子 Workflow 的当前 Run 写取消请求，子 Run 还没有建好时等待）、`child_close`（行属子 Run，`scheduled_event_id` 是它的 `ParentScheduledEventID`；子 Run 的终态事务写它，continue-as-new、失败后由重试 Run 接续与 reset 终止的 Run 不写；动作是在父 Run 事务里记录子关闭事件并调度父 WFT）与`parent_close_policy`（行属父 Run，`scheduled_event_id` 为 0；父 Run 的终态事务在仍有子 Workflow 等待时写它，含 continue-as-new 与重试；动作是按子关联的策略终止、请求取消或放弃仍在运行的子 Run）。终态事务在 `DeleteRunTasks` 之后写 `child_close` 与 `parent_close_policy`。动作是原有的幂等函数，每个在目标 Run 的锁下按 state 判重：事务提交后的快路径先做，成功后单语句删行（`CompleteRunTask`），没有做完（进程退出、出错）的由扫描器在 `fire_at`（提交时刻加 2 秒）之后做，目标 Run 已不存在或已终态、子关联已结束时直接删行；失败的行按 `RunTaskRedeliveryWait` 退避（`deliveries` 记失败次数）；子 Run 在父 Run 关闭之后才建好时，建好之后读到父 Run 已终态的快路径补写 `parent_close_policy` 行并执行策略。本版本（N+1）写入这四种行（`execution.childOutboxDefault` 为 true），崩溃窗口由这些行承载、全量补偿降为审计；只能与 N 混跑、只能回滚到 N，见 [Server 与 Worker 升级](docs/operations/upgrades.md#分两版上线的改动)。
2. **读改写加锁**：修改 state 时在事务内用 `Get*StateForUpdate` 读取（MySQL 为 `SELECT ... FOR UPDATE`），校验后写回。写 Run 行的事务先取该 Run 的 execution state 行锁；写路径依据 Run 字段（状态、策略、配置错误、当前内容版本）做的判定，基于事务内 `ExecutionTx.GetRunForUpdate` 在这把锁下读到的 Run，多个 Server 副本处理同一个 Run 时不会依据另一个副本已改过的旧值。事务之外读到的 Run 只用于寻址、只读查询与 Run 创建后不变的字段（namespace、History 分支）；一次 Activity 运行时请求只读一次 Run。MySQL 上一个事务对每个 Run 的 execution state 只加锁读一次，之后的事件追加、Run 更新与激活都改这一份，提交前写回一次（一条 UPDATE），与事务追加几个事件无关；行锁从第一次读取持有到提交。一个事务锁两个已存在的 Run 时先用 `ExecutionTx.LockRuns` 声明顺序：子 Run 向父 Run 传播关闭时先子后父（`ChildThenParent`），reset 按 Run ID 升序（`SameWorkflow`）；本事务创建的 Run（含 `SetCurrentRunCAS` 的新 current）不参与排序。同一个 Run 内先锁 execution state 行、再锁 Activity / timer / child state 行与缓冲事件行（`tenuto_buffered_events`，只在持有这个 Run 的 state 行锁之后访问，flush 一律加锁读）：Activity 的开始、完成、失败、超时、交还与 reset，timer 触发，取消命令与 Run 关闭都按这个顺序取锁；Activity 心跳只写 Activity 行，只锁这一行。锁另一个 Run 的 child 行时不要求先取那个 Run 的 state 行锁（子 Run 启动时标记父 Run 的 child 行 `MarkChildStarted`、reset 子 Workflow 时改父 Run 的 child 链接 `repointChildLink`），方向与关闭传播一致；这两个登记例外保持：子 Run 的创建与父 Run 的 Started 标记必须在同一个事务里，拆成两个事务见 TODO.md「D13 的可选后续」。D13 的四种行都在产生事实的事务里作为 L3 写入，写行的事务只持有自己 Run 的 L1；handler 自己不开事务，读 state 后调用原有的幂等函数，它们各自开事务、各自先锁目标 Run 并按 state 判重，`CompleteRunTask` 是事务外按主键的单语句 DELETE，不新增同一事务持有两个 Run 的 L1 的场合。投递意图（outbox，`tenuto_run_tasks`）行与外部 Update 操作记录（`tenuto_external_update_runs`，接受外部 Update 的事务在持有目标 Run 的 L1 之后插入）行是最内层（L3，叶子）：事务在 execution state 行（L1）与 Activity / timer / child / 缓冲事件行（L2）之后写它（`ExecutionTx.UpsertRunTask`、`DeleteRunTask`、`DeleteRunTasks`），持有它之后不再取已存在 Run 的 L1，取 L2 只限本事务已持有 L1 的 Run；`RunTaskStore` 的单语句 UPDATE 不在事务里，只锁它改写的那一行。终态事务的 `DeleteRunTasks` 先不加锁一致性读列出该 Run 现有的行、再按主键点删，不做 `run_id` 范围删（REPEATABLE READ 下范围删没命中行也取间隙锁）；前提是调用事务在任何不加锁读之前已持有该 Run 的 L1 行锁（所有终态入口都以 `GetRunForUpdate` / `lockedState` 开头），所以快照晚于所有持 L1 的写入方的提交，不会漏看它们写的行。残留的极低概率死锁（点删一个已被扫描器删掉的键时取间隙锁）由下面的死锁重放吸收（记 WARN）。这些规则由 `execution.LockTracker` 检查：两个后端在每个加锁点上报，测试里违例让事务失败，生产只记 WARN（`lock order violation`）。InnoDB 仍选中事务作为死锁牺牲者（Error 1213）时，MySQL 后端用新事务把 `RunInTx` 的整个闭包重放一次，最多 3 次，每次记一条 WARN；闭包只经 `ExecutionTx` 读写，写到外层的结果变量在闭包开头重置（重放可能走另一条分支），提交后的副作用放在 `RunInTx` 返回之后。
3. **幂等按 state 判定**：重复的完成、失败、触发请求依据 state 的终态丢弃，不扫描 History。
   Activity 心跳只写 state：`RecordActivityHeartbeat` 更新 `ActivityState` 的最后一次详情与时间（MySQL 上加锁读之后一条 UPDATE），不追加事件；Heartbeat 超时从 `LastHeartbeatAt` 起算，重试与重新派发的 Attempt 从这里读到详情，Attempt 超时时详情随 `ActivityTimedOut` 写入 History。
4. **定时以到期列为准，恢复读 state**：到期事项不另建 timer 表，state 表上的到期列就是索引，随 state 在同一个事务里写入：Run 的执行截止时间与 Run 截止时间（`tenuto_runs.deadline_at`、`run_deadline_at`）、Scheduled 的 durable timer（用户 Timer 与重试 Run 的退避，`tenuto_timer_states.deadline`）、Scheduled 与 Started 的 Activity 最早生效的超时（`tenuto_activity_states.timeout_at`）、已 started 的 open WFT 的 start-to-close 截止时间（`workflow_task_timeout_at`，state 写回时由 WFT 投影计算）、blocked 的 Run 重试 WFT 的时刻（`workflow_task_retry_at`，WFT 失败的事务按引擎的退避参数写入，WFT 生命周期事件与终态清空）、sticky 会话有 Worker 的 Run 上待领取 WFT 的 sticky schedule-to-start 期限（不另存列：`open_workflow_task_scheduled_at` 加 5 秒，对标 Temporal 调度 sticky WFT 时生成的 schedule-to-start timer task）。所有到期时间写入前截到毫秒（`execution.DueTime`），持久化的值与进程内的值相同。到期事项的唯一兜底触发方是 leader 的到期扫描（`engine.DueScanner`，与不变式 1 的兜底扫描同一个循环）：每 2 秒按到期列读出 4 秒窗口内到期的事项（`ListDueItems`，每种一条索引范围查询，sticky 回落按 `(open_workflow_task_scheduled_at, sticky_worker_identity)` 索引把期限换算成调度时间的上界，MySQL 上合成一条 UNION ALL，每种至多 1000 条），挂到本进程的 timer gate 上按截止时间触发（同键同截止时间的不重挂，正在排队或执行 handler 的事项不再挂），已过期的立即触发，最多 16 个同时执行（槽位满时记 WARN 与计数 `tenuto.due.fire_saturated`）；到期事项与投递意图的补投是两个独立的循环，互不推后；提交副本只为 4 秒窗口内到期的事项挂加速 timer，sticky 期限例外：定向投递时总是挂上（期限在调度后 5 秒，略超窗口）。触发方至少一次（扫描者、提交副本、leader 切换瞬间的两任 leader），效果只生效一次：每个 handler 在 state 行锁下按持久化的截止时间判定（timer `Scheduled → Fired` 且截止时间已到，Activity 按 attempt、stamp 与该类超时的截止时间，WFT 超时按 open、started 与截止时间，Run 超时按 Running 与截止时间，WFT 退避按 blocked、没有 open WFT 与持久化的重试时刻，到期却因 ConfigError 暂停而不能调度时清掉重试时刻、等 set-policy 恢复或升级重新调度，sticky 回落按会话谓词 `FallbackDue`，见不变式 9），读到的截止时间与锁下不同时直接返回，下一轮按新值重挂。恢复不承担定时：启动恢复与全量补偿（`ListRecoveryRunIDs` 选出有 Scheduled Activity、open 或待调度 WFT 的 Running Run）只给早于投递意图的版本留下的待领取任务补写投递意图（`EnsureRunTask`，已有的行不改，`fire_at` 为 30 秒后），把「有待处理事实、没有调度 WFT、不在 blocked」的 Run 作为审计补调度（只在真的写了投递意图时记 WARN 与计数 `tenuto.recovery.workflow_task_repairs`，正常恒为 0；ConfigError 暂停、重试 Run 的首个 WFT 退避期内不调度也不计数），启动恢复另外给缺少配置声明的截止时间的候选 Run 补写截止时间（升级到声明超时的 Program；与 Temporal 相同，执行超时在 Run 启动时确定，升级不回填空闲的 Run）；启动恢复失败不影响定时。没有到期索引的崩溃窗口（子 Run 补建、终态传播与写回、父关闭策略、子 Run 取消请求补发）由启动恢复与低频全量补偿（`engine.Reconciler`）按游标逐页检查全部 Running Run，每页是固定几条批量读取，只有需要补做的 Run 才逐个处理；这些窗口由 `child_start` 等行承载（不变式 1），延迟上界是快路径宽限 2 秒加扫描间隔 2 秒（例外：父 Run 已终态后才由进行中的快路径建好子 Run，子 Run 提交之后、写 `parent_close_policy` 行之前崩溃时没有行承载，父关闭策略由子 Run 的审计补做，上界是启动恢复或全量补偿间隔，默认 10 分钟）；启动恢复与全量补偿对它们只做审计：找到仍要做的动作时补做，记 WARN 与计数 `tenuto.recovery.child_repairs`（按 `tenuto.repair.kind` 区分 `child_start`、`child_cancel`、`child_close`、`parent_close_policy`），正常恒为 0，只在滚动升级期间来自没有写这些行的 N 副本，或与快路径并发的窗口。Server 应用与内嵌的 `assembly.Engine` 运行同一个到期扫描与全量补偿循环。
5. **Stamp 隔离旧任务**：`ActivityState.Stamp` 是 generation token，编入签名的 task token；reset 与重试时递增，started、heartbeat、完成、失败都校验 stamp，旧 attempt 的任务被丢弃。
6. **Reset 只落在 Workflow Task 边界**：`ResolveResetNodeID` 把 reset 点映射到 Workflow Task 边界事件；`PlanResetPendingWork` 按保留的 History 把分叉点上未结束的 Activity 与 Timer 带进新 Run（未开始的重新派发、已开始的以 `ResetWorkflowError` 失败、Timer 保留原 deadline），与新 Run 在同一个事务里提交。
7. **Activity 不保存 build**：`ActivityState` 只保存队列与 Run 的目标 Worker。首次投递、重试、兜底扫描的补投与 Worker 停止交还都由 `ActivityTaskFromState` 按队列重建任务，任何订阅该队列的 build 都能领取；Worker 开始 Attempt 前，Server 按领取者这个 build 的上报对照 Run 当前 Program 的契约声明，不兼容时不开始、不消耗 Attempt，任务按退避重新投递。实际执行的 Worker 与 build 只记在 `ActivityState.WorkerBuildID` 与 `ActivityStarted`，不参与路由。
8. **Run 关闭处理依赖**：Run 以任何方式关闭（含 continue-as-new、失败重试、reset 终止）后，仍在运行的子 Workflow 按 `ChildWorkflowState` 记录的父关闭策略（Terminate / RequestCancel / Abandon）处理；终态提交之后由引擎执行，没有做完时，由 `parent_close_policy` 与 `child_close` 行经扫描器补做；仍在运行的子 Run 在启动恢复与全量补偿中依据父 Run 的 execution state 做审计补做（记 WARN 与计数 `tenuto.recovery.child_repairs`，正常恒为 0）。已接受、未完成的 Update 由 Run 的终态事件以 `AcceptedUpdateCompletedWorkflow` 失败结束（`UpdateRecordsFromEvents` 的投影），不另写事件。仍未触发的 `TimerState` 与仍未结束（scheduled、started）的 `ActivityState` 在写入终态的同一个事务里转 `run_closed`（`ExecutionTx.CloseScheduledTimers`、`CloseOpenActivities`，MySQL 上各一条 UPDATE），触发、超时与恢复都跳过它们，不写事件，与 Temporal 关闭 Run 时随 mutable state 丢弃 pending timer 与 activity 一致；迟到的完成与心跳按 Activity 已结束处理。Server 不经过 Workflow Task 关闭 Run（Terminate、execution 或 run 超时、History 超限、Reset、父关闭策略终止子 Run）时，已 started 的 Workflow Task 先在同一事务里以 `WorkflowTaskFailed(force_close)` 关闭（存储拒绝在 started 的 Workflow Task 之后直接写终态事件），History 里 `WorkflowTaskStarted` 之后总是它的关闭事件；终态同时清除 open Workflow Task 投影；sticky 会话不随终态改写，Run 不再 Running 之后它不再有效（惰性失效）；终态清空 open WFT 的调度时间，到期索引的 sticky 回落段不再选到它。
9. **sticky 会话只是路由**：sticky 会话（`sticky.Session`：Worker、build、代数、绑定时的执行代数与绑定所依据的 `WorkflowTaskCompleted` 事件 ID）与 execution state 存在同一行，不经 reducer。只有两处改写它：WFT 完成事务（`execution.CommitWorkflowTaskStickySession`，增量 Worker 完成的非终态 WFT 把会话绑定给它，全量完成清除，对标 Temporal `RespondWorkflowTaskCompleted` 的 `SetStickyTaskQueue`；完成事务已持有这一行的锁，MySQL 上并进同一条 UPDATE）与 sticky 回落事务（`execution.FallBackStickySession`，在 state 行锁下判定：已被领取的 WFT 跳过，留给领取它的 Worker；期限未到不写；期限已过清除会话并由引擎改投普通队列；已失效的会话只清除）。回落与领取、WFT 完成都取同一把行锁，回落与迟到的领取只有先拿到行锁的一方生效。会话的有效性按 execution state 的折叠事实惰性判定：Run 运行中、执行代数没变、绑定之后没有 WFT 超时或 Worker 失败（`LastAbandonedEventID`）时 `Bound`，open WFT 在绑定之后调度、尚未领取且未过期限时 `Routable`。会话不参与正确性 fence：`ValidateWorkflowTaskToken` 与 `BeginActivation` 只看执行代数与激活 ID；持有陈旧缓存的 Worker 拿到夹着其他 Worker 已提交 WFT 的增量时，按 Workflow Task 分批重放并与已提交的命令事件比对后再执行最后一批，比对不一致时按不确定性失败，不继续执行。
10. **取消状态随命令提交**：Workflow 的取消命令与它改动的 state 同事务提交：`RequestCancelActivity` 给 `ActivityState` 置 `CancelRequested`（未开始的同事务转 `cancelled` 并写 `ActivityCancelled`），之后的失败与超时不再重试、交还的 Attempt 不再派发；`CancelTimer` 把 `TimerState` 转 `cancelled`，触发与恢复都跳过它；`RequestCancelChildWorkflow` 给 `ChildWorkflowState` 置 `CancelRequested`，子 Run 的取消请求在提交后发出，没有发出时由 `child_cancel` 行经扫描器补发（子 Run 在启动恢复与全量补偿中依据这个标记做审计补发，计数 `tenuto.recovery.child_repairs`）。Run 级的 `CancelRequested` 只表示 History 里有取消请求，不影响 Activity 的开始与执行。
11. **缓冲事件（buffered events）**：事实的去向只由 `execution.AdmitFact` 判定（两个后端在每次追加时调用）：Run 的 Workflow Task 已 started 时，可缓冲的事实（Signal、Update 接受、取消请求、Activity 的开始与结果、Timer 触发、子 Workflow 结果、外部 API 的搜索属性写入）写进 Run 的缓冲区，事件 ID 在写入 History 时分配；WFT 关闭事件插入的同一次追加按到达顺序把它们写入 History（完成在命令事件之后，失败与超时紧随关闭事件），终态事件之前先写入。带结束 Run 命令的决策只在缓冲区里有激活事实（Signal、Update、取消请求、Activity / Timer / 子 Workflow 的结果）时以 `unhandled_events` 作废，只缓冲了 Activity 的开始与可重试 attempt 的失败或超时时照常提交，这些事实在终态事件之前写入 History。去重跨 History 与缓冲区；缓冲事件在准入时计入 History 硬上限；取消请求进缓冲区时立即置位 `CancelRequested`；WFT 的 `CancelTimer` 命令取消了一个已在缓冲区里触发的 Timer 时，flush 丢弃这条 `TimerFired`（`execution.FlushableBufferedEvent`，对标 Temporal），也不为它调度 WFT；`MaxAttempts` 为 1 的 Activity 的 `ActivityStarted` 进缓冲区时 state 先记占位 ID，写入 History 时回写真实 ID。MySQL 上缓冲行一律按主键 `(run_id, seq)` 等值访问（seq 为 0..count-1，count 取自持锁的 state），不做按 run_id 的范围加锁读或删除。提交前与追加 `WorkflowTaskScheduled` 前核对「没有 started WFT 的 Run 缓冲区为空」：测试里违例让事务失败，生产写入 History 并记 WARN。缓冲中的事实不在 History 里：Signal 应答的 `event_id`、停在 Accepted 阶段的 Update 应答 `accepted_event_id` 为 0（等 Completed 的应答从写入 History 的事件补上真实 ID），Query 在这个 WFT 关闭之前看不到它们；事实写进缓冲区时不调度也不重投 WFT（`EnsureWorkflowTaskScheduled` 遇到 open WFT 不写），WFT 关闭的同一事务在 flush 之后按 `ActivationPending` 调度下一个。准入没有开关（N+2 起），只能与上一版本 N+1 混跑、只能回滚到 N+1，见 [Server 与 Worker 升级](docs/operations/upgrades.md#分两版上线的改动)。

## 文档

- [五分钟快速开始](docs/quickstart/index.md) · [Demo](docs/quickstart/demo.md) · [上线检查清单](docs/quickstart/production-checklist.md)
- [系统架构](docs/concepts/architecture.md) · [Event History](docs/concepts/event-history.md) · [Task 与 Worker](docs/concepts/tasks-workers.md)
- [编写 Workflow](docs/develop/workflows.md) · [编写 Activity](docs/develop/activities.md) · [运行 Worker](docs/develop/workers.md) · [代码生成](docs/develop/code-generation.md) · [版本管理](docs/develop/versioning.md) · [测试](docs/develop/testing.md)
- [Signal、Query 与 Update](docs/develop/signals-queries-updates.md) · [Typed Update](docs/develop/updates.md) · [Application Error](docs/develop/application-error.md)
- [部署 Tenuto Server](docs/deploy/server.md) · [生产部署](docs/deploy/production.md) · [生产就绪与验证结果](docs/operations/production-readiness.md) · [多副本故障注入与压测](docs/operations/cluster-testing.md) · [配置参考](docs/reference/configuration.md) · [HTTP API](docs/reference/http-api.md)
- [Console](docs/console/index.md) · [Trace 调试台](docs/console/trace.md)
- [Agent skill](docs/develop/agent-skill.md)

本地浏览文档站：

```bash
pnpm --dir docs install
make dev-docs        # http://localhost:7402/tenuto/
```

## 开发与测试

```bash
make generate        # 统一代码生成：go generate ./...
make check           # 生成后无 diff，再 vet 与全部测试
make test            # go test ./... 与 Console 单元测试
make build-server    # 构建 bin/tenuto-server
make build-docs      # 构建文档站
```

所有 Go 命令在仓库根目录以 `GOWORK=off` 运行。MySQL 测试默认关闭，设置 `TENUTO_TEST_MYSQL=1`（可选 `TENUTO_TEST_MYSQL_DSN`）开启。贡献流程、提交规范与文档同步要求见 [CONTRIBUTING.md](CONTRIBUTING.md)，安全问题按 [SECURITY.md](SECURITY.md) 报告。

## 许可证

[MIT](LICENSE)
