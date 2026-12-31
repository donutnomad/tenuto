---
name: tenuto
description: 当编写或修改 Tenuto 的 Workflow、Activity、Worker（@Workflow / @Activity 注解、tenuto-workflow-gen 生成、sdk/workflow 与 sdk/activity API），启动 Run 或向 Run 发送 Signal / Query / Update，升级已上线的 Workflow 或 Activity（GetVersion、pinned / auto_upgrade、BuildID、契约），以及诊断暂停或失败的 Run（ConfigError、UpgradeError、nondeterministic、UnknownUpdate、activity route unavailable、生成器报错）时使用。
---

# Tenuto

Tenuto 是 Go 实现的持久化 Workflow 引擎（模块 `github.com/donutnomad/tenuto`）。作者写带注解的 Go，生成器把 Workflow 函数翻译成 WLang Program，Worker 用解释器按 Event History 执行。

## 心智模型

- **Run**：一次 Workflow 执行，有 Run ID、状态（`running` / `completed` / `failed` / `cancelled` / `terminated` / `continued_as_new`）和独立的 Event History。同一 Namespace + Workflow ID 同时只有一个活跃 Run。
- **Event History 与重放**：Workflow 代码每产生一个副作用就写一条事件（Activity、Timer、Signal、Marker…）。Worker 重启、缓存逐出、版本切换后从头重放代码，重放产生的命令逐条与 History 对照（命令种类、ActivityID、ActivityType）。同一份 Program + History 必须得到同一串命令，这就是确定性。
- **Workflow Task 与 Activity Task**：Workflow Task 推进编排（解释器执行 Workflow 函数直到全部协程阻塞，提交命令）；Activity Task 执行原生 Go 的副作用函数。Workflow 函数的 Go 代码本身不在运行期被调用，`sdk/workflow` 的函数全是定义期标记。
- **Program 版本**：每个 Workflow 生成的产物 JSON 有内容 hash；每个 Workflow Type 有一个 latest 指针。新 Run 用 latest；运行中的 Run 按自己的 `policy`（`auto_upgrade` 缺省 / `pinned`）决定是否在下一个 Workflow Task 边界换到 latest。
- **Worker BuildID**：Activity Worker 的代码版本，Server 按它分开保存每个 build 的契约，新旧 build 并存靠不同 BuildID。Activity 任务只按队列投递、不带 build，队列上任一 build 都能领取；开始执行前按领取者这个 build 的契约对照 Run 当前 Program 的声明，不兼容时拒绝（`worker_contract_mismatch`），任务约 1s 后重新投递。单个 Activity 调用不能指定 build。
- **契约**：每个 `@Activity` 生成三维契约 `type`、`input` 指纹、`output` 指纹。Workflow 侧随 Program 声明，Worker 侧随注册表上报，Worker 还上报入参出参的 wire 结构。Server 在 Worker 领取 Activity 时按领取者的上报逐维度对照：指纹相同即兼容，不同时按数据流向比较结构（input：Workflow 写、Worker 读；output：Worker 写、Workflow 读；读方可多字段，写方字段读方都要有、类型相同或无损放宽），不兼容的领取被拒绝、任务约 1s 后重新投递；调度不对照契约，Run 不因契约不兼容暂停。Activity 的含义或结构要变时用新 `type`，旧 `type` 保留到没有 Run 再调用它。

## 编写流程

1. **写带注解的 Go**。一个包目录可以有一条或多条 `@Workflow`；Activity 可在同包或独立包。

   ```go
   // 来源：docs/examples/startup-workflow/workflow.go
   package startupflow

   import (
       "context"
       "time"

       workflow "github.com/donutnomad/tenuto/sdk/workflow"
   )

   type GreetInput struct{ Name string `json:"name"` }
   type GreetOutput struct{ Message string `json:"message"` }
   type SayHelloInput struct{ Name string `json:"name"` }
   type SayHelloOutput struct{ Message string `json:"message"` }

   // @Workflow(type="startup-greeting",name="Startup Greeting",policy=auto_upgrade,version=v1)
   func Greet(ctx workflow.Context, in GreetInput) (GreetOutput, error) {
       out, err := CallSayHello(ctx, SayHelloInput{Name: in.Name},
           workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second})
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

   `CallSayHello` 由生成器写出；桥名取自 Activity `type` 的最后一段（`startup.say-hello` → `CallSayHello`），第一次生成前编辑器会报未定义。每个 Activity 调用都要设置 `StartToCloseTimeout` 或 `ScheduleToCloseTimeout`，缺少时生成器报出调用点，Server 也拒绝这条调度命令。

2. **运行生成器**（每次改动 Workflow、Activity 签名或注解之后）。业务模块先引入 SDK 并把生成器登记为 tool，再在 Workflow 包里写一条 `//go:generate`：

   ```bash
   go get github.com/donutnomad/tenuto@latest
   go get -tool github.com/donutnomad/tenuto/compiler/cmd/tenuto-workflow-gen@latest
   ```

   ```go
   //go:generate go tool tenuto-workflow-gen generate .
   ```

   之后从模块根目录执行 `go generate ./...`；也可以直接调用 `go tool tenuto-workflow-gen generate ./path/to/pkg`。生成产物与源码一起提交。完整接入步骤见文档站「接入已有项目」（`docs/quickstart/integrate.md`）。

   在 Tenuto 仓库内使用统一入口 `go generate ./...`（唯一的 `//go:generate` 在 `server/cmd/tenuto-server/main.go`，新包目录加到那条指令的参数里）。`go build` 不执行生成。失败时不写任何 JSON 产物，按报错的 `file:line` 修改源码。

3. **接上 Worker**。一个 Worker 同时执行本包的 Workflow 与 Activity：`Start` 先上报 Activity 路由，再登记随二进制发布的定义，然后开始拉取任务。

   ```go
   // 来源：docs/examples/startup-workflow/worker/main.go
   c, err := client.Dial(client.Options{HostPort: url, Namespace: namespace})
   if err != nil {
       return err
   }
   defer c.Close()

   registry := activity.NewRegistry()
   if err := startupflow.RegisterActivities(registry); err != nil {
       return err
   }
   w, err := worker.New(c, worker.Options{
       Workflows:                    []registration.Definition{startupflow.WorkflowDefinition()},
       Activities:                   registry,
       Identity:                     "startup-worker-1",
       BuildID:                      "startup-v1",
       ActivityWorkerVersionDefault: true,
   })
   if err != nil {
       return err
   }
   w.Start(ctx)
   defer w.Stop()
   if err := w.WaitReady(readyCtx); err != nil {
       return err
   }
   <-ctx.Done()
   ```

   import：`sdk/activity`、`sdk/client`、`sdk/registration`、`sdk/worker`（均在 `github.com/donutnomad/tenuto/` 下）。`w.Run(ctx)` 是 `Start` + `WaitReady` + 阻塞 + `Stop` 的简写。Worker 拉取的 Activity 队列来自 registry（`RegisterActivities` 带注解 `queue`），不写 `ActivityTaskQueues`；显式写时必须包含这些队列，否则 `worker.New` 报错。`tenuto-server` 默认内嵌 Workflow Worker，此时业务进程可以只起 `Role: worker.RoleActivity` 的 Worker 并把 `Workflows` 放进它的选项（见 `references/workers.md`）。

4. **启动并与 Run 交互**（同一个 Client `c`）：

   ```go
   run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: workflowID}, "startup-greeting", map[string]any{"name": "tenuto"}) // Workflow Type；ID 留空由 SDK 生成
   err = c.SignalWorkflow(ctx, workflowID, "", "approve", map[string]any{"ok": true})
   value, err := c.QueryWorkflow(ctx, workflowID, "", "progress") // value.Get(&progress)；拒绝时 *client.QueryFailedError
   var out GreetOutput
   err = run.Get(ctx, &out) // 等 Run 结束；跟随 continue-as-new 与重试；失败时 *client.WorkflowExecutionError
   ```

   Update 用 `c.UpdateWorkflow` → `handle.Get`。载荷里的数字经 HTTP 与 History 原样保留，超过 64 位的整数也是（Client 解进 `any` / map 时 64 位以内的整数是 `int64`）；接口类型在 `client.Options.JSONUnmarshalers` 登记解码函数（见 `references/client-api.md`「数字与接口类型」）。SDK 自动重试连接失败、连接中断与 429/502/503/504（Server 滚动重启时）；Start / Signal 带 SDK 生成的 request ID、Update 带 Update ID，重发不重复生效（带 `RequestID` 的 Reset 同样；`SignalWorkflow` 重发到达时 Run 已结束仍返回成功；Update ID 只在一个 Run 内去重，Continue-As-New 之后落到新 Run 的重发会再执行一次，要求恰好一次的 CAN Workflow 自己带上已处理的 ID，见 `references/messaging.md`），不带 `RequestID` 的 Reset、Schedule Create/Trigger、批量操作启动只在请求确定没送达时重试（`client.Options.Retry` 调整）。完整签名、错误、重试归类、HTTP 请求体与状态码见 `references/client-api.md`。

## 硬规则

确定性：

- 当前时间用 `workflow.Now(ctx)`，等待用 `workflow.Sleep(ctx, d)`，随机用 `workflow.RandomUUID` / `RandomInt` / `SideEffect`：墙钟与随机数每次重放不同。
- IO、环境变量、数据库、HTTP 放进 Activity。Workflow 里可以调用一组列明的确定性标准库函数（`strings` 的 `ToUpper`/`Split`/`TrimSpace` 等、`strconv.Itoa`/`Atoi`/`ParseInt` 等、`fmt.Sprintf`/`Sprint`/`Errorf`、`math.Max`/`Round`/`Sqrt` 等），结果与 Go 相同；清单之外的标准库函数（`sort.*`、`time.Parse`、`math.Pow`、`strconv.Quote`）与其他 Go 模块的函数生成期报 `file:line`。清单与 `fmt` 格式串规则见 `references/go-subset.md`。
- Workflow 可以调用同包与同一 Go 模块其他包的普通函数与方法（含其他文件里的、递归、带 `workflow.Context` 调度 Activity 的；结构体的指针接收者方法直接改动 `rec`，写 `rec.Released(tx)` 即可）：函数体一起翻译进产物，改它就改变内容版本。泛型、可变参数、包级变量、函数当值在生成期报错。
- 决定 Activity 调度顺序、协程启动顺序、Selector case 顺序的数据用 slice。Workflow 里的 `range m` 按 key 升序遍历（确定、可重放），但升序通常不是业务顺序。
- 翻译后的 WLang 与 Go 源码行为一致（结构体是值、slice 共享底层数组且 `make` 的容量与 Go 相同、nil slice 输出 `null` 且可以 `append`、`for` 条件每轮求值、`any` 与 nil 的比较（装着 nil 指针的 `any` 不等于 nil）、指向 struct 的指针按地址比较、map 缺失 key 得到零值且可以 `m[k] += v`、载荷里 `type Status string`、`type Tags []string` 这类具名字段的比较与 `range` / `append`、入口参数可以赋值、浮点除以 0 得 `±Inf`）；做不到一致的写法在生成期报错（如定长数组 `[N]T`，改用 slice）。生成期不报错的差异（GD-1～GD-8：`any` 里 `int` 与 `int64` 及具名类型与底层类型不区分、类型化 slice / map 经 `any` 容器后断言不回自己的类型、其他指针按内容比较、解引用 `*int` 这类指针报 `[E_TYPE]`、`*int` 放进 `any` 后按指向的值处理）见 `references/go-subset.md`。`==` 比较两个 error 按身份，判断种类用 `workflow.IsApplicationError`、`workflow.IsCanceledError`；被调用的函数可以用指针形参写回调用方变量（`fill(&order)`），结构体指针结果可以 `return &out, nil`、`return &Output{...}, nil`、`return nil, err`，`&xs[i]`、`p := &x` 生成期报错。
- 生成器 `-lang=v1|v2`（缺省 v1，冻结）：v2 的值语义与 Go 一致，上一条列的 GD-1～GD-8 差异与生成器改写在 v2 下不存在，生成期拒绝只剩产品规则与能力表项（如定长数组）；v2 Program 要求 Worker 声明 `wflang-semantics:v2`；运行中的 Run 只在同一语义级别内升级（`SetRunPolicy` 也不能跨级别），迁到 v2 靠新启动或 continue-as-new。见 `references/go-subset.md`「语义级别」与 `references/versioning.md`。
- Workflow 接触的数据类型（子 Workflow / Activity / continue-as-new 实参、Signal、Update、Query 载荷，任意嵌套深度，含递归类型与契约包类型）都登记进类型表；channel、函数、嵌入字段等无法编码的类型在生成期按 `file:line` 与类型路径报错，见 `references/go-subset.md` 的「数据类型」。
- 带自定义 JSON / 文本编码的类型与有方法的接口在 Workflow 里是不透明值：原样传递，读内容放进 Activity；`decimal.Decimal` 与 `big.Int` 有一组可直接调用的运算；业务类型的方法用 `@WorkflowType` 声明后可调用（`generate -types`、`app.WithTypes`、`worker.Options.WorkflowTypes`）。见 `references/go-subset.md`「不透明值与内置数值类型」。
- `workflow.Await` 的条件闭包与 Query Handler 只读 Workflow 内存变量：它们在重放时反复求值，Query 产生的命令被丢弃。
- 对已有运行中 Run 的 Workflow，新增、删除、重排 Activity / Timer / Child / `SideEffect` / `RandomUUID` / `RandomInt` / 协程 / Selector case 需要 `GetVersion` 保护或 `pinned`：这些改动改变命令序列。重放按 Workflow Task 逐批比对，把命令挪到另一个 Workflow Task（并行改成先后执行或反过来）同样需要保护。

生成器拒绝的写法（报错带 `file:line` 和替代写法）：

| 写法 | 替代 |
| --- | --- |
| `go` 语句 | `workflow.Go(ctx, func(ctx workflow.Context) { ... })` + `workflow.NewWaitGroup(ctx)` |
| `chan`、`ch <- v`、`<-ch` | `workflow.NewChannel(ctx)` / `NewBufferedChannel(ctx, n)`，`ch.Send(ctx, v)`，`ch.Receive(ctx, &v)` |
| `select` | `workflow.NewSelector(ctx)` 的 `AddReceive` / `AddFuture` / `AddDefault` + `Select(ctx)` |
| `sync`、`sync/atomic` | `workflow.NewWaitGroup(ctx)`、`workflow.Await(ctx, cond)`；协程协作式调度，共享变量直接读写 |
| `time.Now` / `Since` / `Until` | `workflow.Now(ctx)` 与 `time.Time` 的 `Sub` |
| `time.Sleep` / `After` / `NewTimer` / `Tick` / `NewTicker` / `AfterFunc` | `workflow.Sleep(ctx, d)` |
| `math/rand`、`math/rand/v2`、`crypto/rand`、`github.com/google/uuid` | `workflow.RandomInt`、`workflow.RandomUUID`、`workflow.SideEffect` |
| `os`、`os/*`、`net`、`net/*` | Activity |
| `errors.New` 等 `errors` 包函数 | `fmt.Errorf`、`workflow.NewApplicationError`；判断用 `workflow.IsApplicationError` |
| 清单外的标准库函数与类型（`sort.Strings`、`strings.Builder`）、其他 Go 模块的函数 | Activity |
| 同包函数当值 `f := helper` | 闭包 `func(x int) int { return helper(x) }` |
| 其他包的变量 `lib.Limit` | 常量或参数 |
| 其他包的函数当值 `f := lib.Double` | 闭包；把 Activity 步骤当值传递用桥 `FuncX` |
| 其他包的接口、嵌入提升、泛型类型的方法，方法值 | 具体类型的方法并直接调用 |
| 指针接收者方法用在 slice 元素上 `list[i].Mark()` | `item := list[i]`、`item.Mark()`、`list[i] = item` |
| 非结构体类型的指针接收者 `func (c *Count) Up()` | 值接收者并返回新值 |
| 直接调用另一个 `@Workflow` 函数 | `ExecuteXxxChild` |
| `for {}`、`for cond {}`、`goto`、`fn(xs...)`、`float64(v)` / `string(v)` 等转换 | 三段式计数 `for` 或 `range`；`int` / `int64` / `time.Duration` 转换；其余放进 Activity |

`time` 包可用的部分：常量（`time.Second`、`time.RFC3339` 等）、`time.Duration` 整数运算、`time.Time` 值的 `Add` / `Sub` / `Before` / `After` / `Equal` / `Unix` / `UnixMilli` / `Format` / `String`；其他 `time.Time` 方法与 `time.Duration` 的方法生成期报错。

结构与契约：

- Activity 签名是 `func(ctx, 任意个参数) (Out, error)` 或只返回 `error`。一个 struct 参数时它就是输入的 JSON；多个参数、没有参数、一个标量时，参数名就是 JSON 字段名（生成 `<X>Args`），有 Run 在跑时不能改参数名。`Out` 是 struct 或 `map[string]any`，单个值包进 struct 字段。
- Workflow 里只通过桥 `CallX` 或 `workflow.ExecuteActivity` 调度 Activity，桥只能是 `out, err := CallX(...)`、`out, err = CallX(...)`、`return CallX(...)`、`if _, err := CallX(...); err != nil` 的完整右值（只返回 `error` 的是 `err := CallX(...)`、`return CallX(...)`、`return Out{}, CallX(...)`）：直接调用 `@Activity` 实现函数、嵌在表达式里、丢弃全部返回值都被拒绝。
- 调用子 Workflow 优先用生成的强类型桥 `pkg.ExecuteXxxChild(ctx, in, opts...)`（`(Out, error)`，`opts` 是 `workflow.ChildWorkflowOptions`），调用形态与 `CallX` 相同；它等价于 `workflow.ExecuteChildWorkflow(ctx, "<type>", in, opts...).Get(ctx, &out)`，输出字段可以直接比较。子 Workflow 可以在同包、同模块其他包或另一个模块。并发调用把桥放进 `wg.Go` 协程。包里已有同名声明时不生成桥（生成器打 `warning:`）；输出类型在另一个包时父 Workflow 的文件要导入那个包。
- 多个业务包共用一套流程时，流程写成普通包里的函数（不加 `@Workflow`），各业务包的 `@Workflow` 调用它，步骤用函数参数传入。可调用的范围是同一 Go 模块里的普通函数；改共用函数会改变所有调用它的 Workflow 的内容版本。示例：`docs/examples/shared-flow/`。
- 把 Activity 步骤传给流程函数用生成的 `FuncX(ctx, in, opts...)`，返回 `func() (Out, error)`：实参在调用 `FuncX` 时求值，Activity 在调用返回的函数时调度。
- 一个包的生成文件固定是 `wl_gen.go` 与 `wl.gz`（包里全部 `@Workflow`，gzip 压缩的 JSON 数组，`gzip -dc` 查看）。多条 `@Workflow` 时 Worker 用 `Workflows: pkg.WorkflowDefinitions()` 登记，一条时是 `WorkflowDefinition()`。
- Workflow Type 用生成的常量 `pkg.XxxWorkflowType` 或变量 `pkg.XxxWorkflow.Type()`，不手写字符串（Xxx 与 `ExecuteXxxChild` 相同，`shared-flow.create-risk-screen` → `CreateRiskScreenWorkflowType`）。Workflow 代码里只能用常量，引用变量在生成时报错。包里已有同名声明时不生成那一个（生成器打 `warning:`）。
- 有 Update Handler 的 Workflow 在返回与 Continue-As-New 之前（包括以错误返回）等 Handler 结束：`workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) })`。
- `SetUpdateHandler` / `SetQueryHandler` 在主函数第一次阻塞之前注册：主协程第一次阻塞（或返回）时还没有同名 Handler 的 Update 以 `UnknownUpdate` 失败完成。
- Workflow 在主函数返回时结束：仍在等待的 `workflow.Go` 协程、未完成的 Activity / Timer 被放弃（Timer 与 Activity 状态置为 `run_closed`，不写事件、不再触发），执行中的 Update 以 `AcceptedUpdateCompletedWorkflow` 失败结束，仍在运行的子 Workflow 按父关闭策略处理（默认终止，`workflow.ChildWorkflowOptions{ParentClosePolicy: workflow.ParentClosePolicyAbandon}` 让它继续运行）。需要它们的结果就在返回前 `wg.Wait` / `Get` / `Receive`。
- 传给 `workflow.Go`、`wg.Go`、`SetUpdateHandler`、`SetQueryHandler`、Selector 的函数写成内联闭包；协程内使用闭包参数 `ctx`：它携带协程路径，缺省 ActivityID 等原语 ID 由此派生。
- `wl_gen.go`、`wl.gz` 由生成器维护，改源码后重新生成：手改会让内容 hash、契约指纹与代码不一致。
- `@Workflow` 写在包级函数、`@Activity` 写在包级函数或结构体方法的 `//` 行注释里：`@Workflow` 方法、块注释、未知 key 都被拒绝。`@Activity` 方法用 `Register<结构体名>Activities(registry, 实例)` 登记。
- 每个 Activity 调用设置 `StartToCloseTimeout` 或 `ScheduleToCloseTimeout`：attempt 开始后 Worker 立即确认队列租约，attempt 的存活只由这两个超时与 `HeartbeatTimeout` 判定，Worker 消失后靠 StartToClose（或 heartbeat）超时重试。缺少时生成器报出调用点；选项来自变量时由 Server 拒绝调度命令，Workflow Task 以 `bad_schedule_activity_attributes` 失败。
- Activity 至少执行一次（at-least-once），不保证只执行一次：已开始的 attempt 不会因队列重投再执行，但超时重试、Worker 在上报结果前崩溃、Worker 停止时交还 attempt 都会让同一业务操作再执行。每个 Activity 都必须幂等。
- Activity 要可取消就必须 Heartbeat：取消只经 `activity.RecordHeartbeat` 的响应送达，不 Heartbeat 的 Activity 只在返回或超时时结束。Worker 对心跳节流（最小间隔为 `HeartbeatTimeout` 的 80%，未设置时 30s，上限 60s；间隔内只发最新 details，失败/取消/交还结束时补发），可以频繁调用。Heartbeat 不写 History，只更新 Activity 状态（`activity-states` 的 `lastHeartbeat`）；超时的 Attempt 的最后一次详情在 `ActivityTimedOut.lastHeartbeatDetails`，被 Workflow Reset 打断的在新 Run 的 `ActivityFailed.lastHeartbeatDetails`（Console 的 Attempt 详情显示为 Last Heartbeat）。收到 Workflow 的取消后返回 `ctx.Err()` 或取消错误即确认取消（`ActivityCancelled`）。
- `Worker.Stop` 是优雅停止：停 poll，关闭 `activity.GetWorkerStopChannel(ctx)`，等在途任务最多 `GracefulStopTimeout`（缺省 10s），到期才取消 `ctx`。Stop 先让 Server 结束本实例的长轮询（`shutdown-worker`）再断开连接，与 Stop 同时到达的任务不会丢在死连接里：应答已到达的照常处理，没送到的由 Server 立即交还（多副本时其他副本上的长轮询仍由 Worker 直接取消）。长 Activity 监听停止 channel，Heartbeat 保存进度后返回 `activity.ErrWorkerStopping`：attempt 交还 Server，以同一序号重新派发，不消耗重试次数。
- Activity 默认重试，缺省策略与 Temporal 相同、由 Server 补齐：不限次数，`InitialInterval` 1s、`BackoffCoefficient` 2.0、`MaxInterval` 100 × InitialInterval；部分设置的 `workflow.RetryPolicy` 其余字段取缺省值；只执行一次写 `MaxAttempts: 1`。重试在成功、不可重试错误、`MaxAttempts`、`ScheduleToCloseTimeout` 到期（或下一次 Attempt 会落在它之后）时停止；`ScheduleToStartTimeout` 约束每个 Attempt（从首次调度、退避到期或 reset 时起算），到期后直接失败，不重试。所有超时与间隔字段都是 `time.Duration`。
- 调用点的 `ActivityOptions`（`TaskQueue`、超时、重试）只作用于这一次调用，不改变同一 Activity 其他调用点的路由。`ActivityOptions` 没有 `BuildID`。
- `ActivityOptions.ActivityID` 是这次调用在 Run 内的业务 ID（同 Temporal），进 `ActivityScheduled`、`activity.GetInfo(ctx).ActivityID`、Console 与 `reset-activity`；为空时取调用位置（`#a1`、`/0#a2`）。可以运行期计算（`fmt.Sprintf("charge-%d", i)`），但必须确定：重放时 ID 变了是 `non_deterministic_error`。与同一 Run 里仍未关闭的 Activity 重复时 Workflow Task 以 `schedule_activity_duplicate_id` 失败；前一个关闭后可以再用。
- Activity 因超时失败时，`workflow.TimeoutTypeOf(err)` 返回超时种类（`TimeoutTypeStartToClose` 等）；History 的 `ActivityTimedOut.timeoutType` 记录同一个值。
- 幂等键 = 操作名 + 这一次操作的身份：优先输入里的业务 ID；没有时在 Workflow 里 `workflow.RandomUUID` 生成后随输入传入；或用 `activity.GetInfo(ctx)` 的 `WorkflowID` + `ActivityID`（不适用于 continue-as-new 或复用 Workflow ID 的 Workflow）。`Attempt`、时间戳、Activity 里生成的随机值不能进键。见 `references/activities.md#幂等`。
- Query handler 只读：调用 `Await`、`Sleep`、`Future.Get`、channel、Selector、`WaitGroup.Wait` 或 `workflow.Go` 时该次 Query 被拒。
- Workflow Task 的超时由 Server 按领取它的 Worker 的 `WorkflowTaskTimeout` 计时：Worker 领取后崩溃，Server 到期记 `WorkflowTaskTimedOut`（之前的 sticky 绑定随之失效）并重新调度，Run 不会停住；超时与新 Workflow Task 的调度同事务提交，投递失败由兜底扫描按投递意图重投。
- Workflow 代码与 Update handler 里的 panic（越界、nil 解引用、非 comma-ok 类型断言 `v.(T)` 失败、`panic(...)`，含 `_ = items[i]`、`_ = p.Field`；超出执行预算的 `[E_BUDGET]`；生成器接受、运行期才报出的类型错误：载荷解码以外的 `[E_TYPE]` 与 `[E_READONLY_VAR]`；以及解释器 panic）按 Temporal 缺省的 BlockWorkflow 处理：Workflow Task 以 `workflow_panic` 失败，Run 保持 `running`、显示 Blocked 并退避重试，修复代码发布后继续。退避期内到达的 Signal、Update、Activity 结果、Timer 触发与取消请求只写入 History，等退避到期的那次重试一并处理，不加快失败重试（同 Temporal 的 transient Workflow Task）；Terminate 立即生效。只有 Workflow 函数显式返回的 error 与载荷解码失败（reason 含 `decode ...`）让 Run `failed`；Update handler 显式返回的 error 让这个 Update 失败。
- Sticky 与 Temporal 相同：Worker 增量完成 Workflow Task 时，Run 在同一个完成事务里绑定到它（`SetStickyTaskQueue`），绑定不随时间失效；之后调度的 Workflow Task 投给它，从调度时刻起 5s 内未被领取才改投普通队列并清除绑定（这个期限是持久到期事项，与 Temporal 的 sticky schedule-to-start timer task 相同，投递它的副本退出也按时回落；回落与迟到的领取只有一方生效）；Workflow Task 超时或失败、reset、Run 结束后绑定失效；由完整 History 完成（没有 Execution Cache、ABI 不一致或没走增量）时完成事务清除绑定（`ClearStickyTaskQueue`）。sticky 只决定路由，不参与完成的校验；落后的 Worker 缓存按 Workflow Task 分批追赶，结果与 cold restore 相同。
- 单个载荷（Workflow 输入与结果、Signal / Update 参数、Activity 输入、结果与心跳详情、子 Workflow / Continue-As-New 输入、Marker）上限 `WORKFLOW_PAYLOAD_SIZE_LIMIT_BYTES`（默认 2 MiB，最大 3 MiB）：入口请求超限 400；命令超限（单条命令的载荷含 Update 结果，或一次 Workflow Task 的命令合计超过 3.5 MiB，或 Server 以 413 拒绝提交）时 Workflow Task 以 `payload_size_limit_exceeded` 失败（Run Blocked，与 Temporal 的 terminate 不同，可恢复）；Activity 结果或心跳超限时 Attempt 以不可重试的 `PayloadSizeLimitExceeded` 失败。大数据放外部存储、传引用。Task Token 不含载荷，Activity 调用只发 token 与 Worker 身份（见 `references/operations.md`）。
- Worker 收到 Server 不可重试的 4xx 时不立即退回投递：`begin` 按连续拒绝次数退避（1s 起，最长 1 分钟）后退回；Activity 结果被拒绝改报不可重试的 `ActivityResultRejected`；Workflow Task 提交被 413 拒绝时改报 `payload_size_limit_exceeded`，其他上报被拒绝时投递留到可见性超时。`begin` 应答丢失后的重发带同一个 `request_id`，Server 返回原来的开始结果，Activity 照常执行。
- 无故障时投递不丢：长轮询期限到期、调用方取消、多个 matching owner 竞速时，TaskQ 已签发的租约总被读回，没人要的立即放回队列；matching owner 宕机时入队换到其他 owner 的分区；启动恢复在后台运行，不占 `WORKFLOW_STARTUP_TIMEOUT`。
- `blocked`（get-run / list 的派生字段）只描述 `running` 的 Run 的 Workflow Task 连续失败；Run 结束后清空，`blocked_only` 列表不返回已结束的 Run。Console 的失败 Run 显示 Failure 卡片，Pending 页签取自 `activity-states`；Server 连不上时提示 `Cannot connect to Tenuto Server at <地址>.`，与 Server 返回的错误分开显示（见 `references/operations.md`）。
- Workflow Task 执行期间（started 之后、关闭之前）到达的 Signal、Update、Activity 结果等事实先进 Run 的缓冲区，WFT 关闭时按到达顺序写入 History（同 Temporal buffered events），History 里 `WorkflowTaskStarted` 之后紧跟它的关闭事件；这期间 Signal 应答 `event_id`、停在 Accepted 阶段的 Update 应答 `accepted_event_id` 为 0（等 Completed 的带真实 ID），Query 只读 History、在这个 WFT 关闭前看不到它们。缓冲的事实不让非终态命令作废：命令照常提交，下一个 Workflow Task 处理这些事实；只有一批含 Complete / Fail / Cancel / ContinueAsNew 且缓冲区里有需要 Workflow 处理的事实（Signal、Update、取消请求、Activity / Timer / 子 Workflow 结果；可重试 attempt 的失败不算）时以 `unhandled_events` 重做；之后 Run 正在关闭（同 Temporal `workflowCloseAttempted`），重做的 Workflow Task started 期间新的 Signal / Update 得到 503 `workflow is closing`（SDK 自动重试，按 Workflow ID 重发落到接续 Run），重做的结束命令一定能提交。结束命令在一批命令的末尾（同 Temporal）；Update Handler 先于主流程运行（同 Temporal `SDKPriorityUpdateHandling`，见 `references/messaging.md`）。History 写入超过硬上限时 Run 以 `WorkflowFailed(HistoryLimitExceeded)` 关闭，不停在 running。Server 不经过 Workflow Task 关闭 Run（Terminate、超时、History 超限、Reset、父关闭策略）时，已 started 的 Workflow Task 先以 `WorkflowTaskFailed(force_close)` 关闭再写终态（同 Temporal）。`workflow.Now` 取本次 Workflow Task 的 started 时间，live 与重放一致（见 `references/time-and-randomness.md`、`references/operations.md`）。
- 跨副本等待：Update 等 `Completed` 与 `run.Get`（`wait-closed` 长轮询）在受理请求的副本上等待；其他副本提交的完成或 Run 结束最多晚 100ms 被看到（有等待者时每副本每 100ms 一条批量读取，没有等待者时不读库）。副本重启时等待中的调用返回连接错误，对同一个句柄再调用一次（见 `references/messaging.md#跨副本等待`）。
- 数据库访问量：TaskQ 分区的行都已投递或确认时 poll 与可见性扫描不读库；内嵌 Workflow Worker 的 Workflow Task 长轮询持续 `TASKQ_POLL_TIMEOUT`（默认 30s）。每个 Workflow 的语句数按入口分组看 `TestStatementBudgetPerWorkflow`（`TENUTO_TEST_MYSQL=1`，见 `references/operations.md`），事务外读 Run 与 execution state 的次数看 `TestRepositoryReadsPerWorkflow`（内存后端）。Server 给 `WORKFLOW_DB_DSN` 与 `TASKQ_DB_DSN` 设置 `parseTime=true`、`loc=UTC`、`interpolateParams=true`、`clientFoundRows=false`（注入句柄带 `clientFoundRows=true` 时启动失败），字符集用 `utf8mb4`。
- v1.2.8 有几项修复改变重放结果（排队 Update、`cancel()` 与 Selector、取消与结果同批、Update 返回值的 `omitempty`、只有大小写不同的 JSON 键），升级前让命中的 Run 结束、新旧 Workflow Worker 不混跑（见 `references/operations.md`），并先执行迁移 0009（`tenuto-server migrate`）。`SKIP` 的 Schedule 同一时刻最多一条由它启动的运行中执行链（手动触发、到期触发、多副本与保留期回收都成立）。批量操作的过滤条件没有 Workflow Type 字段，`start-batch` 遇到不认识的字段返回 400。
- Server 日志（含 Server 自己打开的 gorm 句柄的 SQL 错误 `ERROR`、超过 200 ms 的慢查询 `WARN`；`record not found` 与普通 SQL 不记，v1.2.7 起）都写入 `telemetry.Providers.Logger`；嵌入其他服务时用 `app.WithTelemetry` 传入桥接到进程 `LoggerProvider` 的 `*slog.Logger`（只设 `LoggerProvider` 不转发日志），`app.WithDatabase` / `app.WithTaskQDatabase` 注入的句柄保留调用方的 gorm Logger（见 `references/operations.md`）。
- 定时以数据库到期列为准：Run 截止时间、Timer、Activity 超时、Workflow Task 超时与失败退避随 state 同事务写进到期列（截到毫秒）；leader（lock `workflow:due-scanner-v2`）每 2s 读出 4s 内到期的事项挂到本进程按截止时间触发，提交副本只为 4s 内到期的事项挂加速 timer，重复触发由 state 行锁判定只生效一次；同时最多 16 个触发，槽位满时计 `tenuto.due.fire_saturated`；ConfigError 暂停的 Run 退避到期时清掉重试时刻，恢复后重新调度。提交副本下线、Server 重启或启动恢复失败都不影响定时；leader 切换期间最多晚租约 10s 加一个间隔。全量补偿（`WORKFLOW_RECONCILE_FULL_SCAN_INTERVAL`，默认 10m，lock `workflow:reconciler`）逐页批量检查全部 Running Run（每页固定几条查询），补建崩溃后缺失的子 Run，补做终态传播、终态写回、父关闭策略与子 Run 取消请求；周期补偿与 `WORKFLOW_RECONCILE_INTERVAL` 已删除。
- 投递意图表（`tenuto_run_tasks`）另有四种子 Workflow 与关闭后动作的行（`child_start`、`child_cancel`、`child_close`、`parent_close_policy`）：同事务写、快路径做动作并删行、没有做完的由兜底扫描做，动作按目标 Run 的 state 判重；崩溃窗口由这些行承载（约 4s），启动恢复与全量补偿只做审计（补做时记 WARN 并计数 `tenuto.recovery.child_repairs`，正常恒为 0）；N+1 起写入，只能与 N 混跑、只能回滚到 N，见升级文档。
- 任务投递走投递意图（`tenuto_run_tasks`）：让任务待领取的事务同事务写一行，提交副本立即投递，领取任务的事务删除它；同一个 leader（lock `workflow:due-scanner-v2`）每 2s 扫描到期的行：提交副本投递前退出、入队失败（单次入队期限 2s，超时按失败处理，投递意图推后一个快路径宽限后由它重投）、Activity 重试退避超过 4s 的由它投递。投递在队列里丢失时 Run 不会停住：已入队却超过等待时长（30s 起按投递次数翻倍，最长 1 小时）仍没被领取的 open Workflow Task 与 Scheduled Activity attempt 由兜底扫描再投一份（日志 `task dispatched but not claimed; redelivering`）。已关闭 WFT 的陈旧投递由 Server 领取时确认丢弃，不交给 Worker。
- 配置了 Workflow RetryPolicy 的 Run 不再重试时，终态 `WorkflowFailed` 的 `retryState` 写明原因（`MaximumAttemptsReached`、`NonRetryableFailure`、`Timeout`）；没有 RetryPolicy 时为空。重试 Run 在退避期内收到的 Signal 只写入 History、等退避到期一并处理；SignalWithStart、取消请求与 Update 让重试 Run 立即开始（同 Temporal 默认行为）。
- Activity 的 `ctx` 截止在 `StartToCloseTimeout` 与 `ScheduleToCloseTimeout` 剩余时间中先到的一个；截止之后才返回的 Attempt 不上报，Server 判超时，Workflow 稳定收到超时错误（`TimeoutTypeOf`）；心跳得知 Attempt 已失效时 Worker 取消 `ctx`、释放槽位（见 `references/activities.md`）。
- 新旧 Activity build 并存时 BuildID 必须不同：相同 BuildID 的登记互相覆盖，引擎分不出新旧契约。
- 旧 build 下线前先排空只有它满足契约的 Activity（`pinned` 在旧 Program 上的 Run）：下线之后这些任务留在队列里被新 build 反复拒绝，直到旧 build 回来或 `ScheduleToStartTimeout` 到期。契约不变、或只做兼容改动（入参新增字段）的发布没有这个限制。
- 取消按 Temporal 语义交给 Workflow 代码：根 Context 被取消，已取消 ctx 上的 Activity / `Sleep` / 子 Workflow 返回取消错误，代码继续运行。补偿发在 `workflow.NewDisconnectedContext(ctx)` 上；返回取消错误 → `cancelled`，返回 nil → `completed`。局部取消用 `workflow.WithCancel`。
- 内置认证缺省关闭：`WORKFLOW_HTTP_AUTH_TOKEN`（或 `_FILE`，逗号分隔多个用于轮换，每个至少 16 字节）让 `/runtime/*` 与 `/admin/*` 要求 `Authorization: Bearer`，缺失或不对时 401；`WORKFLOW_HTTP_TLS_CLIENT_CA_FILE` 在握手阶段要求客户端证书（需同时配服务端证书），探针改用明文的 `WORKFLOW_HEALTH_ADDR`。`/health/*` 不校验，pprof 监听不校验。SDK 用 `client.Options.AuthToken` / `TLS`（Worker 沿用 Client），401 返回 `client.ErrUnauthenticated` 且不重试；Console 用服务端变量 `TENUTO_SERVER_AUTH_TOKEN`、`TENUTO_SERVER_TLS_*`，自身没有登录，对外开放时放在 SSO 之后，token 缺失或不对时页面提示 `Tenuto Server rejected the Console's credentials (HTTP 401).`；`tenuto-workflow-gen -url` 用环境变量 `TENUTO_AUTH_TOKEN`。认证不授权：通过认证的调用方可以读写全部 Namespace、登记 Program、冒充 Worker、调用 `/admin/partitions`（分区数只增不减，上限 1024），按调用方分权在网关按 `docs/deploy/security.md` 的路径分组做。所有 POST 必须带 `Content-Type: application/json`，否则 415；Run List 的 `limit` 最大 1000。WLang 限制单个字符串 16 MiB、数组 10 万元素、map 10 万键，超出时 Run 以 `[E_BUDGET]` 失败、副本照常运行；上限针对单个值，只登记受信流水线构建的 Program。构建 Server 用 `go.mod` 指定的 `toolchain go1.27.4`（修复 `net/http` 的 GO-2026-6859 等标准库公告），`GOTOOLCHAIN=local` 的环境自备 1.27.4 或更高。
- Console 的 `pnpm build` / `dev` 先执行 `make wasm`（需要 Go 与 make），页面与 replay WASM 整体部署；`TENUTO_CONSOLE_BASE_PATH` 设路径前缀，`TENUTO_CONSOLE_OUTPUT=export` 导出静态文件，静态导出时由反向代理转发 API、持有 token 并映射动态路由；`replaywasm.Main` 可以编译自己的 replay WASM，经站点上的 `replay.json` 换用（见 `references/operations.md`、`docs/console/index.md`）。
- 启动时 Workflow Type（`@Workflow(type=...)`）与 Workflow ID 是两个参数。同一 Namespace + Workflow ID 同时只有一个活跃 Run，再次 `StartWorkflow` 返回 `current run conflict`；同一定义并行多个实例就给每个实例不同的 Workflow ID，或留空让 SDK 生成。

## 我要做 X

| 需求 | API | 参考 |
| --- | --- | --- |
| 声明 Workflow / Activity、运行生成、读懂产物与桥（`CallX`、`ExecuteXxxChild`） | `@Workflow`、`@Activity`、`tenuto-workflow-gen generate` | `references/codegen.md` |
| 确认某段 Go 能否写进 Workflow | — | `references/go-subset.md` |
| 调度 Activity、队列如何决定、超时、重试、心跳、取消、Worker 停止、异步完成、幂等 | `CallX`、`workflow.ExecuteActivity`、`workflow.ActivityOptions`、`workflow.WithActivityOptions`、`workflow.TimeoutTypeOf`、`activity.GetInfo`、`activity.RecordHeartbeat`、`activity.GetWorkerStopChannel`、`activity.ErrWorkerStopping`、`activity.ErrPending` | `references/activities.md` |
| 把租户、操作人等值从调用方 `ctx` 带进每个 Activity 的 `ctx` | `client.Options.ContextPropagators`、`client.ContextPropagator` | `references/client-api.md#把-ctx-里的值带进-activity` |
| 类型化错误与分支 | `apperror.New*`、`workflow.NewApplicationError*`、`workflow.IsApplicationError` | `references/errors.md` |
| 并行、等待最先完成的一个 | `workflow.Go`、`NewWaitGroup`、`NewChannel`、`NewSelector`、`Await` | `references/concurrency.md` |
| 接收外部事件、暴露状态、带结果的命令，结束之前等 Update 处理完 | `workflow.WaitSignal`、`SetQueryHandler`、`SetUpdateHandler`、`AllHandlersFinished` | `references/messaging.md` |
| MQ 消费者把消息转成 Signal，重投的消息只记一次 | `client.SignalWorkflowWithOptions` / `SignalWithStartWorkflowWithOptions` 的 `RequestID`（同一个 Run 内去重） | `references/messaging.md#signal` |
| 从 Workflow 向另一个 Workflow 发 Signal、执行 Update-With-Start 并持久等结果（共享资源实体） | `workflow.SignalExternalWorkflow`、`workflow.UpdateWithStartWorkflow`、`Selector.AddExternalFuture` | `references/messaging.md#从-workflow-调用另一个-workflow` |
| 等待、当前时间、随机值、一次性求值 | `workflow.Sleep`、`Now`、`RandomUUID`、`RandomInt`、`SideEffect`、`MutableSideEffect` | `references/time-and-randomness.md` |
| 拆子流程、强类型子 Workflow 桥、父关闭策略、控制 History 长度 | `ExecuteXxxChild`、`workflow.ExecuteChildWorkflow`、`ChildWorkflowOptions`、`ContinueAsNew`、`GetInfo` | `references/child-and-continue-as-new.md` |
| 取消（交给 Workflow 代码）、取消后补偿、局部取消、终止、业务时限 | `CancelWorkflow`、`workflow.WithCancel`、`workflow.NewDisconnectedContext`、`workflow.IsCanceledError`、`WaitForCancellation`、`TerminateWorkflow`、Timer + `Await` | `references/cancellation-timeouts.md` |
| 测试 Workflow：快进计时器与超时、Activity 换成替身 | `tenutotest.Run`、`env.OnActivity`、`env.OnActivityType`、`env.RunWorkflow` | `references/testing.md` |
| 修改已上线的 Workflow / Activity | `workflow.GetVersion`、`policy`、`version`、BuildID | `references/versioning.md` |
| 发布前找出会停住、结束或暂停的运行中 Run（新代码或新版 Tenuto） | `tenuto-replay`、`worker.NewReplayer` | `references/versioning.md#发布前验证` |
| 配置与部署 Worker、优雅停止、启动 Server、MySQL schema 迁移（`tenuto-server migrate`）与改表流程 | `worker.New`、`worker.Options`、`Worker.Run` / `Stop`、`activity.NewRegistry` | `references/workers.md` |
| 从调用端启动、等待结果、查询、Signal、Update、管理 Run | `client.Dial`、`client.Client`、`WorkflowRun.Get`、`/runtime/workflow/*` | `references/client-api.md` |
| 周期启动、列出一个 Schedule 的全部 Run | `CreateSchedule` 等、`TemporalScheduledById` | `references/schedules.md` |
| 按业务字段检索 Run、翻页 | `UpsertSearchAttributes`、`ListWorkflow`（`NextPageToken` 翻页）、保留键 | `references/search-attributes.md` |
| Reset（含重置点上未结束的 Activity / Timer 怎样带进新 Run、`ResetWorkflowError`）、批量操作（异步、可取消）、恢复暂停的 Run | `ResetWorkflowExecution`、`StartBatchOperation`、`StopBatchOperation`、`UpdateWorkflowExecutionOptions`（HTTP `set-policy`，文中简记 `SetRunPolicy`） | `references/operations.md` |
| 上线前确认保证、生产必需配置、已测场景与实测数字、已知限制 | — | `references/operations.md#生产就绪` |
| 多副本故障注入（kill -9 / SIGSTOP、数据库断连与卡死、副本间分区后核对结果与 History）、长时间浸泡、滚动升级演练、压测与 CPU profile；matching 广播地址与监听地址不同 | `cmd/tenuto-cluster failover` / `soak` / `upgrade` / `bench` / `r4` / `r5`、`BenchmarkHarness`、`WORKFLOW_PPROF_ADDR`、`TASKQ_MATCHING_ADVERTISE_ADDR` | `references/operations.md#多副本故障注入与压测` |

## 升级决策

缺省策略是 `auto_upgrade`。发布顺序的基准：新 Activity Worker（新 BuildID）先上线，新 Program 后上线；一个进程同时带 Activity 与 `Workflows` 时 `Start` 内部已按「上报路由 → 登记定义 → poll」执行。内容在开始 Workflow Task 的事务里按 Run 此刻的策略选择，`SetRunPolicy` 返回后所有 Server 副本都按新策略选版；固定目标 Worker 的 Run 在冲突无法判定时本次不换版本。细节与出处见 `references/versioning.md`。

| 改动 | 写什么 | 发布顺序 | `pinned` Run | `auto_upgrade` Run |
| --- | --- | --- | --- | --- |
| Activity 内部实现（结构、语义不变） | 只改实现 | 滚动发布 Worker | 无影响 | 无影响 |
| Activity 输入加字段 | 加字段，`type` 不变（指纹已变）；实现把零值当「未提供」 | 新 build 上线 → 新 Program；旧 build 可以随时下线 | 留在旧 Program，新旧 build 都能执行（入参兼容，新字段是零值） | 下一个 Workflow Task 边界切到新 Program，由新 build 执行 |
| Activity 输出加字段 | 加字段，`type` 不变；Workflow 把零值当「未提供」 | 新 build 与旧 build 并存 → 新 Program → 旧 Program 上的 `pinned` Run 跑完后下线旧 build | 留在旧 Program，任务由旧 build 执行（旧 Workflow 不认识新字段，新 build 领到时被拒绝）；只剩新 build 时任务留在队列里等旧 build，改成 `auto_upgrade` 后由新 build 领取 | 下一个 Workflow Task 边界切到新 Program，由新 build 执行 |
| Activity 语义变了、结构没变 | 新 `type`（如 `fulfillment.quote-taxed`），旧 `type` 的实现原样保留，两个实现注册在同一个 Worker；Workflow 改调新 `type`，在途 Run 的 History 里已记过旧 `type` 的位置用 `GetVersion` 分支 | Worker（含两个 type）→ 新 Program → 不再有 Run 调用旧 `type` 后删除旧实现 | 继续调旧 `type`，新旧 build 都能执行 | 下一个 Workflow Task 边界切到新 Program，之后调度新 `type` |
| Activity 破坏性变更（字段改名、改类型、删除），有 Run 会跨越这次改动 | 新 `type`（如 `order.charge-v2`）+ Workflow 里 `GetVersion` 分支；新旧实现注册在同一个 Worker | Worker（含两个 type）→ 新 Program | 继续调旧 `type` | 重放时 `GetVersion` 读回旧版本走旧 `type`；新执行走新 `type` |
| 改包名、Go 类型名、函数名（Workflow id、Activity type、JSON 字段名与类型不变） | 直接改，重新生成 | 发布新 Program；Activity 契约不变，新旧 build 互相承接 | 留在启动时的 Program | 下一个 Workflow Task 边界切换，新类型表解码旧 JSON 载荷，重放通过 |
| 改 JSON 字段名、删字段、改字段类型（Signal、Update、Workflow 输入、Activity / 子 Workflow 结果、SideEffect 的类型） | 分三步：新版本保留旧字段并新增新字段、代码两边都读 → 发送方改写新字段 → 记录过旧载荷的 Run 结束后删旧字段（`references/versioning.md`「换版前的载荷检查」） | Activity 类型改动同时按契约顺序发布 | 留在启动时的 Program | 换版前检查 History 里已有的载荷（含 Selector 回调里 `Get` 的 future、常量折叠出的名字）：新类型读不回（字段缺失、类型不兼容）时不换版，Run 以 `ConfigError`（`auto upgrade to ... refused: payloads recorded in history ...`）暂停；名字或类型无法静态确定的解码处在这类载荷的类型变了时同样暂停（`... the payload check cannot prove ...`）；只加字段照常换版 |
| 兼容的 Workflow 改动（命令序列对所有存量 History 不变） | 直接改，重新生成 | 发布新 Program | 留在启动时的 Program | 下一个 Workflow Task 边界切换，重放通过 |
| 不兼容的 Workflow 改动（命令序列改变） | `GetVersion(ctx, changeID, workflow.DefaultVersion, 1)` 保留旧分支，或把 Workflow 声明为 `policy=pinned` | 用旧 History 做重放验证 → Worker → 新 Program → 存量 Run 完成后提高 `minSupported` 删旧分支 | 留在旧 Program；旧 Program 用到的 Activity 仍要有 Worker | 有 `GetVersion`：重放通过。没有：Workflow Task 以 `non_deterministic_error` 失败，Run 记 `UpgradeError`，内容保持切换前的版本并按退避重试，发布兼容内容或改成 `pinned` 后恢复 |

## 故障排查

| 现象 | 原因 | 处理 |
| --- | --- | --- |
| Run 仍是 `running`，`config_error` 以 `workflow task cannot be prepared: ` 开头（例如 `workflow config not found: ...`、`invalid branch token`） | Server 准备这个 Run 的 Workflow Task 时遇到每次都会重现的失败（Run 采用的 Program 版本或定义读不到、Run 数据损坏），暂停 Run 而不是反复重投 | 修复原因（重新登记那一版 Program，或修复数据）后 set-policy 恢复；`auto_upgrade` 恢复时换到 latest |
| Run 仍是 `running`，`config_error` 为 `auto upgrade to <version> refused: payloads recorded in history cannot be read by the candidate program: signal "approve": order.Approval -> order2.Approval: order_id: field is missing in the new type (removed or renamed); ...` | `auto_upgrade` 的 Run 换版前发现 History 里已有的载荷在 latest 的类型下读不回（字段删除、改名、改类型），没有换版 | set-policy `pinned` 在当前内容上跑完；或发布保留旧字段的版本后 set-policy `auto_upgrade` |
| `upgrade_error` 为 `auto upgrade to <version> failed at workflow task N: non_deterministic_error: ...; retrying with backoff`，Console 黄色横幅 | `auto_upgrade` 的 Run 用新 Program 重放旧 History 失配 | 发布兼容内容（补 `GetVersion` 分支），下一次重试自动接手；或 set-policy `pinned` 留在旧内容 |
| Workflow Task 失败，原因含 `nondeterministic workflow: history event is ..., replay command is ...` / `missing replay command` / `extra replay command`（带 `in Workflow Task N`） | 代码产生的命令与 History 不同：改了命令序列、把命令挪到另一个 Workflow Task、用了不确定的数据源、`GetVersion` 返回值落在 `[min, max]` 之外 | 恢复旧命令序列或补 `GetVersion` 分支后重新发布；Run 在下一次 Workflow Task 自动继续。回滚旧代码时 History 里的版本大于旧 `maxSupported` 同样报此错 |
| Update 的 `handle.Get` 返回 `*apperror.Error`，`Type() == "UnknownUpdate"`，message `no update handler registered for "<name>"` | 名称不一致，或 Handler 在主函数第一次阻塞之后才注册 | 对齐名称；把 `SetUpdateHandler` 移到函数开头 |
| Update 停在 Accepted | Handler 已开始执行，停在 `Await`、Activity 或 Timer 上 | 用 Query `__stack_trace` 看 Run 当前等待的 Activity 或 Timer（`waiting`、`steps`）；推进它等待的事件 |
| Update 的 `handle.Get` 返回 `*apperror.Error`，`Type() == "AcceptedUpdateCompletedWorkflow"`（Workflow 代码里 `workflow.ErrorTypeAcceptedUpdateCompletedWorkflow`） | Handler 完成前 Run 已关闭（主函数返回、失败、取消、终止、continue-as-new） | 让主函数在 Handler 完成前保持运行（`Await` 到没有进行中的 Handler）；`UpdateWithStartWorkflow` 的调用方可以再调用一次，Handler 会在新 Run 上再执行，必须幂等 |
| Run 显示 Blocked，Workflow Task 失败原因 `activity_route_unavailable`，`activity route unavailable: ... is not registered in activity route catalog` / `has no active route` | 定义与调用处都没有声明队列，该 Activity `type` 在这个 Namespace 没有在线 Worker | 启动注册了该 `type` 的 Activity Worker（核对 Namespace、registry 登记的队列或 `ActivityTaskQueues`、Worker 已 `Start`（路由随 `Start` 上报））；Run 按退避自动继续 |
| Activity 长时间 Scheduled，Run 不暂停，Server 日志反复出现 `activity claim refused: worker contract is incompatible`，`err` 为 `activity "..." contract mismatch on worker "..." ...: input expected "wire:..." actual "wire:..."` | 队列上在线的 build 契约都与 Run 当前 Program 的声明不兼容（常见于 `pinned` Run 需要的旧 build 已下线） | 让契约兼容的 build 重新上线，它领取下一次投递，Run 自动继续；或 set-policy `auto_upgrade` 切到最新 Program 后由新 build 领取（前提是新 Program 能重放已有 History）；或给 Activity 设置 `ScheduleToStartTimeout` 限定等待 |
| Run 显示 Blocked，Workflow Task 失败原因 `bad_schedule_activity_attributes`，`activity "..." (type ...) sets neither StartToCloseTimeout nor ScheduleToCloseTimeout` | 调度 Activity 时没有设置关闭超时（选项来自变量，生成期检查不到） | 给该调用的 `ActivityOptions` 设置 `StartToCloseTimeout` 或 `ScheduleToCloseTimeout`，重新生成并发布；Run 按退避自动继续 |
| Run 显示 Blocked，Workflow Task 失败原因 `schedule_activity_duplicate_id`，`activity "..." (type ...): an activity with this ActivityID is still open in this run` | `ActivityOptions.ActivityID` 与同一 Run 里仍未关闭的 Activity 重复（含同一批里两次调度同一 ID） | 让并发的调用用不同的 ID（如带上循环下标），或等前一个 Activity 结束后再用同一 ID；重新生成并发布，Run 按退避自动继续 |
| Activity 长时间 Scheduled | Worker 没有消费该 Task Queue，或心跳登记已过 TTL（声明了队列的调度不看在线 Worker，Server 日志 `activity task queue has no known active worker` 提示队列上没有 Worker） | 核对 Worker 拉取的队列（registry 登记的队列或 `ActivityTaskQueues`）与注解 `queue` / `ActivityOptions.TaskQueue`，查看 Worker 列表 |
| Run 显示 Blocked，`activity_route_unavailable`，`declares no task queue and workers serve it on unrelated task queues` | 定义与调用处都没有声明队列，几个服务在互不相关的队列上提供同一类型 | 在 `@Activity(queue)` 或 `ActivityOptions.TaskQueue` 声明队列后重新生成发布，或停掉其中一个服务；Run 按退避自动继续，见 `references/activities.md` 的「队列如何决定」 |
| `worker.New` 返回 `activity "..." is registered on task queue "...", which ActivityTaskQueues [...] does not include` | 显式设置的 `ActivityTaskQueues` 漏了 registry 登记的队列 | 删掉 `ActivityTaskQueues` 让 Worker 用登记的队列，或把缺的队列加进去 |
| `CreateSchedule`/`UpdateSchedule` 返回 `invalid overlap_policy`；`TriggerSchedule` 返回 409 `previous scheduled run is still running` | Overlap Policy 只接受 `SKIP`、`ALLOW_ALL`；`SKIP` 下上一次触发的执行链仍在运行 | 改用大写取值；等执行链结束，或改用 `ALLOW_ALL`，见 `references/schedules.md` |
| Server 停机恢复后 Schedule 一次补启了很多 Run，或该补的到期点没有触发，`MissedCatchupWindow` / `BufferDropped` 增长 | 错过的到期点逐个按 `CatchupWindow`（缺省 365 天）判定，窗口内的按 Overlap Policy 补触发，待补超过 1000 个时保留最早的 1000 个、丢弃之后到达的 | 按业务容忍的延迟设置 `CatchupWindow`（最小 10 秒），见 `references/schedules.md` |
| Schedule 到期点没有 Run，`StartFailed` 增长，Server 日志 `schedule driver: start workflow failed, dropping this fire time` | 启动失败的到期点被丢弃：配置错误（`config_error=true`，如 Workflow 没有登记、输入不合法）立即丢弃，其他错误重试，期限取 min(`CatchupWindow`, 1 小时)，超过 1 小时丢弃，超过更短的 `CatchupWindow` 计入 `MissedCatchupWindow`（同 Temporal） | 按日志的 `err` 登记 Program、修正输入或排查数据库；丢弃的到期点不补跑，修好后从 1 小时内的到期点继续，见 `references/schedules.md` |
| `StartWorkflow` 返回 `current run conflict` | 该 Workflow ID 已有活跃 Run | 换一个 Workflow ID 启动并行实例；或等它结束、取消或终止 |
| Query 被拒：`workflow has not completed its first workflow task yet; query handlers are not registered` | Run 刚启动 | 稍后重试 |
| Activity 一直重试、Run 不结束 | 缺省重试策略不限次数，没有设置 `ScheduleToCloseTimeout` 或 `MaxAttempts` | 给调用设置 `ScheduleToCloseTimeout` 或 `RetryPolicy{MaxAttempts: n}`，永久失败返回 `apperror.NewNonRetryable` |
| 生成器：`<pkg>.<Func> is not supported: WLang binds no such standard-library function` / `call of <pkg>.<Func> is not supported: the package is not bound by the host` | 调用了清单外的标准库函数或其他 Go 模块的函数 | 换用清单内的函数，或放进 Activity |
| Workflow Task 以 `workflow_panic` 失败、Run Blocked，原因 `[E_BUDGET] ... MaxStringBytes exceeded` / `MaxArrayLength exceeded` / `MaxObjectKeys exceeded` / `MaxSteps exceeded` | Workflow 代码超出执行预算：单个字符串 16 MiB、数组 10 万元素、map 10 万键、每个 Workflow Task 100 万条语句 | 把构造大数据的计算放进 Activity，单个 Workflow Task 里的长循环拆到多个 Workflow Task（循环内等待 Activity、Timer 或 Signal）；修复发布后 Run 从失败处继续；预算表见 `references/go-subset.md` |
| 生成器：`fmt.Sprintf verb %d does not accept string operand` / `format must be a constant string` / `%q is not supported` | `fmt` 格式串与操作数不符合规则 | 按 `references/go-subset.md` 的 fmt 规则改写 |
| 生成器：`workflow 里不能用 ...；用 ...` | 用了被拒绝的原生语法或包 | 按报错给出的替代写法改 |
| 生成器：`其他包的变量 X 在 Workflow 里读不到` / `其他包的函数 X 不能作为值使用` / `不能这样使用其他包 P 的方法 M` / `不能这样调用方法 P.T.M` / `包未导出的类型` | 调用函数或方法时超出支持范围 | 按报错改成常量或参数、闭包、具体类型的方法、先取到变量再调用、导出类型 |
| Run 一直停在 `running`，反复 `[E_SYMBOL] symbol "lib.Limit" not found` | 产物引用了 Workflow 程序里不存在的其他包变量或函数值 | 用当前版本的生成器重新生成，按报出的 `file:line` 改代码 |
| 生成器：`本包函数 X 不能作为值使用` / `generic function X is not supported` / `package-level variable X is not supported` | 同包函数的写法超出支持范围 | 写闭包、去掉泛型与可变参数、改成常量或参数 |
| 生成器：`unsupported ...: conversion from float64 to int is not supported` / `field access on a computed value is not supported` / `fallthrough is not supported` / `range over string is not supported` 等 | 翻译器无法保持与 Go 相同行为的写法 | 按 `references/go-subset.md` 的「生成期拒绝的语法」改写，诊断带 `file:line:col` |
| 生成器：`Y.Z (Z): embedded field Z is outside json/plain-v1` / `... (chan int): channels cannot cross workflow boundaries` | Workflow 接触的类型里有嵌入字段、channel、函数等无法编码的类型 | 改成具名字段 `Z Z`，其余见 `references/go-subset.md` 的「数据类型」 |
| 生成器：`X 直接调用了 @Activity 实现 ...；activity 只能通过生成的桥 CallX 调度` / `... 只能用作 out, err := ...` / `... 的返回值被丢弃` | 桥调用形态不对 | 改成四种支持的语句形态之一 |
| 生成器 stderr：`warning: ... 包里已经声明了 ExecuteXxxChild ...，不生成子 Workflow 桥` | 包里自己的函数与子 Workflow 桥同名 | 继续用自己的函数，或把它改名后用生成的桥 |
| 生成器：`子 Workflow X 的类型 dto.Out 来自 <path>，workflow 文件必须 import 该包`（Activity 桥是 `activity X ...`） | 调用子 Workflow 桥或 Activity 桥的文件没有导入输出类型所在的包 | 在父 Workflow 的文件里导入那个包 |
| 生成器：`常量 X 的类型 ... 来自其他包，单文件生成算不出它的值` | 只给源码的生成里，常量的类型是其他包的具名类型 | 直接写 SDK 常量（`workflow.ParentClosePolicyAbandon`）或写成字面量 |
| 生成器：`CallX(ctx, in) 没有设置 StartToCloseTimeout 或 ScheduleToCloseTimeout` | Activity 调用没有关闭超时，`ctx` 上也没有 | 传 `workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second}`，或用 `workflow.WithActivityOptions` 设置到 `ctx` 上（Update Handler 内另设） |
| 生成器：`@Activity type="..." 的输出类型 ... 不是 JSON object` | Activity 的输出写不出 JSON object（标量、slice、`big.Int`、decimal、只有 text 编码的类型） | 包进 struct 字段，没有输出时只返回 `error` |
| 生成器：`参数名是 JSON 字段名，给每个参数命名` / `参数 X 是指针类型` / `参数 X 是可变参数` | 多参数 Activity 的参数写法超出支持范围 | 按报错给参数命名、改成值类型或切片 |
| 生成器：`Workflow W 的输入类型 ... 不是 JSON object` | Workflow 入参是标量、切片或 `any` | 包进 struct 字段，或用 `map[string]any` |
| 生成器：`@Workflow policy="auto" 未知，支持 auto_upgrade、pinned`、`未知 key`、`缺少 type`、`注解必须写成 // 行注释`、`@Workflow 注解只能有一个` | 注解写法错误 | 按 `references/codegen.md` 的 key 表修正 |
| 生成器：`activity ... 的 marker ... 是变量引用 ... 而不是函数符号` | Activity 函数名在 Workflow 函数体内被同名局部变量遮蔽，或包没通过类型检查 | 改局部变量名；先让包编译通过 |
| Reset 返回 400：`reset requires reset_type (first_workflow_task or last_workflow_task) or reset_event_id` | 没有给重置点 | 二选一提供，见 `references/operations.md` |
| Run 显示 Blocked，Workflow Task 失败原因 `bad_start_timer_attributes` / `bad_start_child_workflow_attributes` / `bad_schedule_activity_attributes` / `bad_record_marker_attributes`，`... has N characters, the limit is M` | Workflow 代码发出的 Timer ID、子 Workflow ID / Type、Activity ID / Type、Task Queue、marker 名与 ID 超过长度上限 | 缩短这个标识，重新生成并发布；Run 按退避自动继续。上限见 `references/operations.md` |
| Run 显示 Blocked，Workflow Task 失败原因 `bad_command_type`，`"<Command>" is not supported by this server` | 新版本 Worker 发出的命令落到不认识它的旧 Server 副本 | 把全部 Server 副本升级到 Worker 要求的版本；Run 按退避自动继续 |
| Runtime API 返回 503 `service temporarily unavailable`（SDK 重试用尽后是 `client.ErrUnavailable`），Server 日志 WARN `runtime http request failed: dependency temporarily unavailable`，`err` 是 `Error 1040: Too many connections` 等 | MySQL 连接数打满、锁等待超时、死锁、连接中断或 matching 分区换主；连接数打满通常是 `副本数 × 2 × WORKFLOW_DB_MAX_OPEN_CONNS` 超过了 MySQL `max_connections` | 调低 `WORKFLOW_DB_MAX_OPEN_CONNS` 或调高 `max_connections`；Reset、Schedule Create / Trigger、批量操作启动得到的是 502，先读状态确认再重发，见 `references/operations.md` |
| Server 日志 WARN `task queue ack failed`，`err` 是 `max retries exceeded` 或 `stale ack token` | TaskQ 分区换主期间 Worker 的 `ack` 没送到；结局已落库，`ack` 应答 200 | 无需处理：任务 60s 后重投，`begin` 判定 `attempt_already_started` 后丢弃；持续出现时查 matching 的分区租约 |
| 开启 `WORKFLOW_RETENTION` 后 `tenuto_runs` 持续增长，`tenuto.retention.gc.backlog.oldest_age` 上升，GC leader 记 WARN `retention gc: deletion backlog is growing` | 删除持续失败（看 `tenuto.retention.gc.failures` 与 `retention gc: tree deletion failed` 的 `err`），或单棵 tree 的删除慢到一轮扫描处理不完到期任务 | 按日志里的错误处理数据库问题；一轮扫描处理所有到期任务，`WORKFLOW_GC_BATCH` 只决定每批大小 |

更多错误原文与处理见 `references/codegen.md`（生成器）与 `references/operations.md`（运行期）。

## 可运行示例

| 目录 | 演示内容 |
| --- | --- |
| `examples/shop/` | 独立 Go 模块的业务 demo：order / payment / warehouse 三个服务进程 + Server，remote 契约包、Saga 补偿、幂等重试、Signal + 持久 Timer、Query、Blocked 恢复；`run-demo.sh` 用内存后端一键运行 |
| `docs/examples/startup-workflow/` | 最短路径：一个 Workflow、一个 Activity、`worker/main.go` 双 Worker 启动与自动登记 |
| `docs/examples/saga-workflow/` | 显式逆序补偿、`ActivityOptions` 重试、`IsApplicationError` 分支、`ApplicationErrorDetail`、Workflow / Activity / DTO 分文件 |
| `docs/examples/versioned-workflow/` | `GetVersion` 分支（v1 → v2）、跨包 Activity、`@RemoteActivity` 契约、用旧 History 重放新 Program 的测试、`curl` 注册与启动流程 |
| `docs/examples/multiprocess/` | Server + 两个 Activity 进程经 HTTP 协作，remote 契约包共享，v1 → v2 → v3 发布与不兼容升级的观察（`run-demo.sh` 需要本机 MySQL） |
| `docs/examples/messaging/` | Update Handler、Query Handler 与 `sdk/client` 调用端的最小片段 |
| `docs/examples/shared-flow/` | 审批流程写成普通包，多个业务包的 Workflow 共用：一个包多条 `@Workflow`、`FuncX` 传步骤、Update、Signal、超时、业务失败回退；内存后端的端到端测试 |
| `docs/examples/shared-entity/` | 共享资源实体：两个 waiter 经 `workflow.UpdateWithStartWorkflow` 等同一个实体，releaser 经 `workflow.SignalExternalWorkflow` 让实体给出结果；实体结束前 `Await` 到没有进行中的 Handler，waiter 遇到 `ErrorTypeAcceptedUpdateCompletedWorkflow` 时重试；内存后端的端到端测试 |
| `docs/examples/upgrade-demo/` | 升级演练；内容以该目录自带的说明为准 |
