---
title: 注解与代码生成
description: "@Workflow / @Activity 注解、tenuto-workflow-gen 命令、生成产物、Activity 桥与子 Workflow 桥"
status: Stable
---

# 注解与代码生成

<FeatureStatus status="Stable" />

`tenuto-workflow-gen` 读取包目录里的 `@Workflow` 与 `@Activity` 注解，写出 typed 调用桥（Activity 的 `CallX` 与 `FuncX`、子 Workflow 的 `ExecuteXxxChild`）、批量注册函数和可登记的 JSON 产物。Workflow 定义随二进制发布，Worker 启动时自动登记。

## 注解语法

```go
// @Workflow(type="lifecycle-demo",name="Lifecycle Demo",policy=auto_upgrade,version=v2)
func Lifecycle(ctx workflow.Context, in Input) (Output, error)

// @Activity(type="lifecycle.charge",queue="lifecycle")
func Charge(ctx context.Context, in ChargeInput) (ChargeOutput, error)

// @RemoteActivity(type="payments.settle",queue="payments")
type SettleRemote func(context.Context, SettleInput) (SettleOutput, error)
```

- 注解写在声明文档注释的 `//` 行内，形如 `@Kind(key=value,key="value")`，逗号分隔，值可带双引号。
- `@Workflow` 的 key：`type`（必填）、`name`、`policy`、`version`。
- `@Activity` 与 `@RemoteActivity` 的 key：`type`（必填）、`queue`。
- 未知 key、重复 key、缺少必填项、未闭合的引号、写在 `/* */` 里的注解都报 `file:line` 错误。

### @Activity 与 @RemoteActivity

| 形态 | 写法 | 生成内容 |
| --- | --- | --- |
| 本地实现 | `@Activity` 标在普通函数上 | 桥 `CallX` 与 `FuncX`、签名断言、进入 `RegisterActivities` |
| 结构体方法 | `@Activity` 标在方法上（接收者 `T` 或 `*T`） | 桥 `CallX` 与 `FuncX`、签名断言、登记函数 `Register<结构体名>Activities` |
| 远程契约 | `@RemoteActivity` 标在命名函数类型上 | 桥 `CallX`、`FuncX` 与标记函数 `<类型名>Activity`（如 `SettleRemoteActivity`），实现由拥有该 Activity 的 Worker 注册 |

约束（均由生成器检查）：

- 第一个参数是 `context.Context`，后面可以有任意个参数；返回 `(Out, error)` 或只返回 `error`，见[多个参数与只返回 error](#多个参数与只返回-error)。`Out` 是 struct 或 `map[string]any`。
- 实现是包级普通函数，或本包非泛型类型的方法。
- `@RemoteActivity` 只能标在 `type X func(...)` 上；命名函数类型上写 `@Activity` 报错。
- 一个声明只带一条 `@Activity` 或 `@RemoteActivity`；同一批契约里 `type` 唯一，生成的桥名唯一。
- `@Activity` 写了 `queue` 时，产物声明这个队列，生成的 `RegisterActivities` 用 `activity.RegisterActivityOnQueue` 一起登记，Worker 据此决定拉取的队列。省略时两边都不带队列：Server 按 Worker 的登记选路，Worker 在 `ActivityTaskQueues`（不写时是 `default`）上提供它。

### 结构体方法

Activity 需要数据库、客户端等依赖时，把依赖放进结构体，注解写在方法上：

```go
type Warehouse struct{ db *sql.DB }

// @Activity(type="warehouse.reserve",queue="warehouse")
func (w *Warehouse) Reserve(ctx context.Context, in ReserveInput) (ReserveOutput, error) { ... }
```

Workflow 里的写法与普通函数相同：`CallReserve(ctx, in, options)`、`FuncReserve(ctx, in, options)`。Worker 用生成的登记函数传入实例，这个结构体上全部 `@Activity` 方法一次登记：

```go
func RegisterWarehouseActivities(registry *activity.Registry, receiver *Warehouse) error
```

- 任何一个 `@Activity` 方法的接收者是指针时，参数是指针；全部是值接收者时，参数是值。
- `RegisterActivities(registry)` 只登记普通函数；包里只有方法时不生成它。
- 桥名取自 `type`，产物里也只记 `type`：方法与结构体改名不改变它。把普通函数改成方法会改变 Workflow 的内容版本，部署时按[版本控制](/develop/versioning)处理。
- Workflow 里没有接收者实例：调用 `w.Reserve(...)`、写 `workflow.ExecuteActivity(ctx, w.Reserve, ...)` 都在生成期报错并写出该用的桥。
- 需要 Future（先发起几个 Activity 再一起等待）时直接写 `type`，字面量与常量都可以：`workflow.ExecuteActivity(ctx, "warehouse.reserve", in, options)`。方法所在的包是本包，或被 Workflow 与它调用的函数所在的包导入时，注解里的队列与输入输出契约自动带上，与 `CallReserve` 相同。
- 同一结构体要用几个实例分别提供不同的 Activity 时，用 `@RemoteActivity` 声明契约，再用 `activity.RegisterActivityOnQueue(registry, queue, type, w.Reserve)` 逐个登记。

示例：`docs/examples/shared-flow/addressbooks`。

### 多个参数与只返回 error

```go
// @Activity(type="orders.complete-update",queue="orders")
func (u *UseCase) CompleteUpdate(ctx context.Context, cmd UpdateCmd, approved bool) error
```

生成器写出参数结构体，桥按原来的参数顺序接收，只返回 `error`：

```go
type CompleteUpdateArgs struct {
    Cmd      UpdateCmd `json:"cmd"`
    Approved bool      `json:"approved"`
}

func CallCompleteUpdate(ctx workflow.Context, cmd UpdateCmd, approved bool, opts ...workflow.ActivityOptions) error
func FuncCompleteUpdate(ctx workflow.Context, cmd UpdateCmd, approved bool, opts ...workflow.ActivityOptions) func() error
```

```go
// Workflow 里
if err := CallCompleteUpdate(ctx, cmd, true, options); err != nil {
    return Output{}, err
}
```

| 参数（`ctx` 之后） | 输入的 JSON |
| --- | --- |
| 一个 struct 或 `map[string]any` | 它自己，不生成参数结构体 |
| 没有参数 | `{}` |
| 一个其他类型（`id string`、`ids []string`），或两个以上参数 | 参数结构体 `<X>Args`：一个参数一个字段，字段名是参数名 |

- `<X>` 是桥名去掉 `Call`。登记函数把参数结构体拆开再调用实现，实现的签名不用改。
- **参数名是 History 里的字段名。** 还有 Run 在跑时改参数名，与改结构体的 `json` tag 一样：新 Worker 领不到旧 Run 的这个 Activity（Server 日志记 `contract mismatch`），任务留在队列里等旧 Worker；处理方法见[改包名、类型名与函数名](/develop/versioning#改包名、类型名与函数名)。参数的 Go 类型名、参数的顺序可以改。
- 给只有一个结构体参数的 Activity 再加一个参数，输入从结构体本身变成 `{"in": {...}, ...}`，也是不兼容的变化：换一个新的 `type`，旧的登记保留到旧 Run 结束。
- 把输入结构体拆成多个参数时，字段的 JSON 名要与参数名相同才兼容；没有 `json` tag 的字段 `Cmd` 与参数 `cmd` 不同。
- 只返回 `error` 时输出是 `{}`，与返回空结构体 `(Done, error)` 的旧写法兼容。
- 下列写法报 `file:line`：参数没有名字或名为 `_`、可变参数、指针参数、首字母大写后重名或只有大小写不同的参数、包里已经声明了 `<X>Args`。
- 参数类型不能是 `[]byte`、`error`、匿名的有方法的接口、`uint`、键不是 `string` 的 map、channel、函数与 `time.Time`：生成时报 `file:line` 并写出该改成什么。自带 JSON 或文本编码的类型（`*big.Int`、`decimal.Decimal`）与具名的有方法的接口可以作参数；单个这样的参数也包进 `<X>Args`。作结果的规则见[整个作为输入与结果](/develop/go-subset#整个作为输入与结果)。

### 桥名的派生

桥名由 Activity 的 `type` 决定，与 Go 函数名无关：

1. 按 `.` 切分 `type`，去掉末尾的版本段（`v1`、`V2`、`2`、`v1beta1` 这类形态），至少保留一段。
2. 取剩下的最后一段，以 `.`、`_`、`-`、`/` 为分隔把每个词首字母大写后拼接，前面加 `Call`。

| `type` | 桥名 |
| --- | --- |
| `startup.say-hello` | `CallSayHello` |
| `payments.charge` | `CallCharge` |
| `payments.charge.v1` | `CallCharge`（末尾版本段不参与命名） |
| `order.charge-v2` | `CallChargeV2`（`-v2` 属于最后一段本身） |

- 同一批契约里两个 `type` 派生出同一个桥名时生成失败，报 `生成的桥名 CallCharge 与 <另一处 file:line> 冲突`。例如 `payments.charge` 与 `refunds.charge`，或 `payments.charge` 与 `payments.charge.v2`。改其中一个 `type` 的最后一段（如 `refunds.refund-charge`、`payments.charge-v2`）。
- 最后一段含其他字符、或派生结果不以字母开头时报 `@Activity type="..." 无法派生 Go 标识符`。

## 运行生成

### 在业务模块中

```bash
go get github.com/donutnomad/tenuto@latest
go get -tool github.com/donutnomad/tenuto/compiler/cmd/tenuto-workflow-gen@latest
```

在 Workflow 包里写一条指令，从模块根目录执行 `go generate ./...`：

```go
//go:generate go tool tenuto-workflow-gen generate .
```

手写代码引用其他生成器（mock、gorm 等）的产物时，先运行那些生成器，再运行 `tenuto-workflow-gen`：手写代码里的类型错误会让生成失败。

生成器版本随 `require github.com/donutnomad/tenuto` 固定，与 SDK 一起升级。下文的命令在业务模块里把 `go run ./compiler/cmd/tenuto-workflow-gen` 换成 `go tool tenuto-workflow-gen`。完整流程见[接入已有项目](/quickstart/integrate)。

### 声明类型

Workflow 要调用自带编码的业务类型的方法时，先在单独的声明包里标注 `// @WorkflowType(methods="...", funcs="...")`：

```bash
go tool tenuto-workflow-gen generate ./workflowtypes                      # 写出 Types()
go tool tenuto-workflow-gen generate -types ./workflowtypes ./flows       # 生成调用它们的 Workflow
```

`-types` 可以重复；声明包可以在另一个模块里，生成器在那个模块里运行它，不向它的目录写文件。`-watch` 同时监听声明包。规则见[调用自己类型的方法](/develop/go-subset#调用自己类型的方法)。

### 在 Tenuto 仓库中

仓库只有一处 `//go:generate` 入口，位于 `server/cmd/tenuto-server/main.go`。从仓库根目录执行：

```bash
# 统一生成：gogen + 全部 Workflow 包
go generate ./...

# 生成后构建示例二进制（Makefile 目标，内部先执行统一生成）
make build-example
```

`go build` 不执行 `go:generate`，构建流程需要先运行生成。

直接调用生成器：

```bash
# 只生成，不联网
go run ./compiler/cmd/tenuto-workflow-gen generate ./docs/examples/startup-workflow

# 监听手写源码的内容哈希，保存后重新生成
go run ./compiler/cmd/tenuto-workflow-gen generate -watch ./path/to/pkg

# 生成后登记到 Server，latest 保持不变
go run ./compiler/cmd/tenuto-workflow-gen generate \
  -url http://localhost:7400 -namespace orders ./path/to/pkg

# 生成后注册并激活 latest
go run ./compiler/cmd/tenuto-workflow-gen generate \
  -url http://localhost:7400 -namespace orders -publish ./path/to/pkg
```

| 参数 | 作用 |
| --- | --- |
| `<pkgdir>...` | 一个或多个包目录，每个目录至少包含一条 `@Workflow` 或 `@Activity` |
| `-gzip` | 没有作用：产物总是压缩的。保留它让已有的生成命令继续可用 |
| `-watch` | 监听入口文件、同包 DTO、被引用契约包、共用函数包、被调用的子 Workflow 包与直接、间接引用的 `@Workflow` 包；每次生成后按新的依赖更新监听目录，生成因共用函数包里的错误失败时，改好那个包就重新生成；生成进行中的保存在本次结束后再触发一次生成；生成失败时保留上次成功产物 |
| `-url` | 生成成功后把每份产物提交到该 Server（请求体只有 `namespace` 与 `workflow`）；省略时不联网 |
| `-lang` | Program 的语义级别：`v1`（缺省，冻结）或 `v2`（值语义与 Go 一致，生成器不再改写比较与类型；要求 Worker 声明 `wflang-semantics:v2`）；也接受 `wflang/v1`、`wflang/v2` 写法；其他值退出码 2。差异见[Workflow 可用的 Go 语法](/develop/go-subset) |
| `-namespace` | 提交使用的 Namespace，默认 `default` |
| `-publish` | 配合 `-url`：调用 `POST /runtime/workflow/register`（注册并激活 latest）；省略时调用 `POST /runtime/workflow/artifacts`（只登记） |

Server 开启 `WORKFLOW_HTTP_AUTH_TOKEN` 时，用环境变量 `TENUTO_AUTH_TOKEN` 传 token（不提供命令行参数，参数会出现在进程列表里）：`TENUTO_AUTH_TOKEN=... tenuto-workflow-gen generate -url ...`。

每个包生成完打印 `output: <dir> (content version <version>)`。包里有多条 `@Workflow` 时每条打印一行，目录后面写出它的 Workflow Type。`<version>` 是这条 Workflow 规范化 JSON 的内容版本，与服务端登记后在 `list-configs`、Console 里显示的版本相同，排版不影响它。

包里有类型错误时生成失败：按 `file:line:col` 列出错误，退出码 1，产物保持不变。检查范围是包里的手写文件。未定义的名字在 Workflow 函数与它调用的函数里报错；其他函数可以引用还没生成的代码（`WorkflowDefinition()`、别的生成器的产物），它们由 `go build` 检查。导入的包自己的类型错误同样由 `go build` 检查。

## 生成产物

| 文件 | 内容 |
| --- | --- |
| `wl_gen.go` | 每个契约包的 `CallX` 与 `FuncX` 桥、签名断言；有本地实现时包含 `RegisterActivities`；`@Workflow` 包另有子 Workflow 桥 `ExecuteXxxChild`、[Workflow 定义变量](#workflow-定义变量) `XxxWorkflow` 与常量 `XxxWorkflowType`，并把产物 embed 进二进制，导出 `WorkflowDefinition()`，多条 `@Workflow` 时导出 `WorkflowDefinitions()` |
| `wl.gz` | 包里全部 `@Workflow` 的定义：gzip 压缩的 JSON 数组，按函数名排序。每个元素是 Runtime 接受的 WorkflowConfig：`program`（WLang 程序）、`activities`（程序里的 Activity 符号，结构体方法是 `type` → `type`、`task_queue`、输入输出 wire 指纹）、`policy`、`version` |

文件名是固定的，每个包至多这两个生成文件。只含 `@Activity` 的包目录只生成 `wl_gen.go`。只含 `@Workflow` 的包的 `wl_gen.go` 里只有子 Workflow 桥与 Workflow 定义。产物内容相同时不重写文件；产物不含源码目录的绝对路径，同一份源码在不同 checkout 得到相同的内容 hash。

查看产物的内容：

```bash
gzip -dc orders/wl.gz | jq '.[] | {type, activities}'
```

`wl_gen.go` 按组排列，每组前有一行分隔，写明桥的名字和真正的实现：

```go
// ======================== PrepareAdd: (*Service).PrepareAdd ========================

var _ activity.Caller[AddInput, approvalflow.PrepareOutput] = CallPrepareAdd
var _ func(*Service, context.Context, AddInput) (approvalflow.PrepareOutput, error) = (*Service).PrepareAdd

func CallPrepareAdd(ctx workflow.Context, in AddInput, opts ...workflow.ActivityOptions) (approvalflow.PrepareOutput, error) { ... }

func FuncPrepareAdd(ctx workflow.Context, in AddInput, opts ...workflow.ActivityOptions) func() (approvalflow.PrepareOutput, error) { ... }
```

各个 Activity 之后依次是子 Workflow 桥、登记函数、Workflow 定义变量、Workflow 定义，这几组的标题是函数名或变量名，例如 `RegisterActivities`。

以前的生成器写出的 `zz_<pkg>_contract_gen.go`、`zz_<pkg>_artifacts_gen.go`、`workflow.json`、`workflow.<函数名>.json` 与它们的 `.gz`，在重新生成时由这两个文件取代并删除（产物以旧生成文件里 `//go:embed` 记录的为准）。内容版本不变，运行中的 Run 不受影响。生成器与 SDK 用同一个 Tenuto 版本：v1.2.8 及更早的 SDK 读不了 `wl.gz`。

### 一个包多个 Workflow

| 包里的 `@Workflow` | 导出 |
| --- | --- |
| 一条 | `WorkflowDefinition() registration.Definition` |
| 多条 | `WorkflowDefinitions() []registration.Definition` |

```go
worker.Options{Workflows: riskscreens.WorkflowDefinitions()}
// 与其他包的定义合并
worker.Options{Workflows: append(riskscreens.WorkflowDefinitions(), addressbooks.WorkflowDefinition())}
```

- 每个 Workflow 有自己的内容版本，只取决于它用到的代码。
- 任何一条生成失败时，整个包保留上次的产物。
- 同包两条 `@Workflow` 的 `type` 相同、一个直接调用另一个时报错；启动另一个 Workflow 用 [`ExecuteXxxChild`](#子-workflow-桥)。
- Server 按目录登记（[`WORKFLOW_ARTIFACTS`](/reference/configuration)）识别 `wl.gz` 与以前的文件名；v1.2.8 的 Server 按目录登记只识别 `workflow.json`，先升级 Server 再放新产物。Worker 启动登记适用于任何版本的 Server。

生成的桥形如：

```go
func CallSayHello(ctx workflow.Context, in SayHelloInput, opts ...workflow.ActivityOptions) (SayHelloOutput, error) {
    var out SayHelloOutput
    err := workflow.ExecuteActivity(ctx, SayHello, in, opts...).Get(ctx, &out)
    return out, err
}

var _ activity.Caller[SayHelloInput, SayHelloOutput] = CallSayHello
var _ activity.Handler[SayHelloInput, SayHelloOutput] = SayHello

func RegisterActivities(registry *activity.Registry) error
```

`activity.Handler` 与 `activity.Caller` 断言让实现签名和桥签名的漂移在 Go 编译期暴露。

### Workflow 定义变量

每条 `@Workflow` 有一个 Workflow Type 常量和一个 `registration.Workflow` 变量，值都是注解里的 `type`。启动 Workflow、创建 Schedule 时用它们代替手写的字符串，改名或写错会在编译时发现：

```go
// 生成在 riskscreens/wl_gen.go
const CreateRiskScreenWorkflowType = "shared-flow.create-risk-screen"

var CreateRiskScreenWorkflow = registration.NewWorkflow(CreateRiskScreenWorkflowType)

// 启动方
run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "order-1"},
    riskscreens.CreateRiskScreenWorkflow.Type(), in)

// Schedule
client.ScheduleOptions{WorkflowType: riskscreens.CreateRiskScreenWorkflowType}
```

- 名字的前半段取自 `type` 的末段，与 `ExecuteXxxChild` 的 Xxx 相同：`shared-flow.create-risk-screen` → `CreateRiskScreenWorkflow` 与 `CreateRiskScreenWorkflowType`。
- 包里已经声明了其中一个名字时只不生成那一个，生成器打印 `warning:` 并写出位置；要用它就给自己的声明改名，或删掉手写的常量。
- 包里两条 `@Workflow` 的 `type` 末段相同时（`invoice.sync` 与 `customer.sync`，或 `order.v1` 与 `order.v2`）都没有变量和常量，生成器打印 `warning:`：改 `type` 让末段不同，或直接写字符串。
- 常量在 Workflow 代码里也能用，例如 `workflow.ContinueAsNew(ctx, CreateRiskScreenWorkflowType, in)`。变量只用在普通 Go 代码里，Workflow 代码引用它在生成时报错；启动子 Workflow 用 [`ExecuteXxxChild`](#子-workflow-桥)。
- Workflow 代码可以用其他包的常量，结果与生成顺序无关：翻译一个包之前，生成器先更新它在同一个模块内直接与间接引用的 `@Workflow` 包的 `wl_gen.go`。改了一个包的 `type` 之后，用到它的常量的 Workflow 包也要重新生成；执行 `go generate ./...` 一次即可。另一个 Go 模块里的包由那个模块自己生成。
- 登记仍用 `WorkflowDefinition()` / `WorkflowDefinitions()`。

## 桥调用规则

生成器在翻译前把 Workflow 函数体及其调用的函数里的桥调用重写成 `workflow.ExecuteActivity(...).Get(...)`。支持的形态：

```go
out, err := inventory.CallReserve(ctx, in, workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second})
out, err = inventory.CallReserve(ctx, in, workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second})
return inventory.CallReserve(ctx, in, workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second})
if _, err := inventory.CallReserve(ctx, in, workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second}); err != nil { ... }
```

只返回 `error` 的桥：

```go
err := inventory.CallRelease(ctx, orderID, reason, options)
err = inventory.CallRelease(ctx, orderID, reason, options)
if err := inventory.CallRelease(ctx, orderID, reason, options); err != nil { ... }
return inventory.CallRelease(ctx, orderID, reason, options)
return Output{}, inventory.CallRelease(ctx, orderID, reason, options)
```

- 带选项的调用把 `workflow.ActivityOptions{...}` 作为最后一个参数传入。
- 输入可以是结构体字面量、结构体变量、Workflow 入口形参或 `map[string]any`；结构体按 `json` tag 展开。
- 同包调用写 `CallX(ctx, in, opts)`，跨包调用写 `pkg.CallX(ctx, in, opts)`，Workflow 文件需要 import 契约包。`opts` 是 `workflow.ActivityOptions`，至少设置 `StartToCloseTimeout` 或 `ScheduleToCloseTimeout`：两者都缺少时生成器报出调用点 `file:line`。
- 嵌在其他表达式里的桥调用、丢弃 `error` 的桥调用、直接调用 `@Activity` 实现函数都报 `file:line` 错误，失败时不写任何 JSON 产物。
- `sdk/workflow` 可以用命名别名导入（`wf "github.com/donutnomad/tenuto/sdk/workflow"`），生成器把别名改写成 Worker 绑定的包名 `workflow`；这时同一文件里不能再有名为 `workflow` 的标识符，否则生成期报 `file:line`。点导入（`.`）和空白导入（`_`）在桥重写时被拒绝。

## 绑定参数的桥 FuncX

每个 Activity 契约在 `CallX` 之外还有 `FuncX`：同一次调用绑定好参数，返回一个无参函数，用来把步骤传给流程函数。

```go
func FuncCharge(ctx workflow.Context, in ChargeInput, opts ...workflow.ActivityOptions) func() (ChargeOutput, error)
```

```go
return approvalflow.Run(ctx, in.Order,
    FuncPrepare(ctx, in, options),
    FuncApprove(ctx, in, options),
    FuncReject(ctx, in, options))
```

- 实参在调用 `FuncX` 时求值，Activity 在调用返回的函数时调度。
- 参数与 `CallX` 相同；Activity 只返回 `error` 时，`FuncX` 返回 `func() error`。
- `FuncX(...)` 可以写在 Workflow 函数及它调用的函数里的任意表达式位置；跨包写 `pkg.FuncX(...)`。
- 超时要求与 `CallX` 相同：`StartToCloseTimeout` 或 `ScheduleToCloseTimeout` 至少一个。
- 下列写法报 `file:line`：不带调用、把 `FuncX` 本身当值使用，`opts...` 展开，写在 `CallX` / `ExecuteXxxChild` 的实参里（先赋给变量）。
- 包里已经声明了 `FuncX` 这个名字时不生成它，生成器打出 `warning:`，代码调用的是自己的声明。

## 子 Workflow 桥

每个签名为 `func(workflow.Context, In) (Out, error)` 的 `@Workflow` 在自己包的 `wl_gen.go` 里得到一个子 Workflow 桥：

```go
// @Workflow(type="custodian.transfer")
func Transfer(ctx workflow.Context, in TransferInput) (TransferOutput, error)

// 生成：
var _ func(workflow.Context, TransferInput) (TransferOutput, error) = Transfer

func ExecuteTransferChild(ctx workflow.Context, in TransferInput, opts ...workflow.ChildWorkflowOptions) (TransferOutput, error) {
    var out TransferOutput
    err := workflow.ExecuteChildWorkflow(ctx, "custodian.transfer", in, opts...).Get(ctx, &out)
    return out, err
}
```

- 桥名是 `Execute` + Workflow Type 派生的名字 + `Child`，派生规则与 Activity 桥名相同（去掉末尾版本段，取最后一段转成驼峰）：`custodian.transfer` → `ExecuteTransferChild`，`custodian.risk-screen` → `ExecuteRiskScreenChild`，`orders.v2` → `ExecuteOrdersChild`。前缀与 Activity 桥的 `Call` 不同，同包的两类桥不冲突。
- 没有输入、只返回 `error`、只返回数据的 Workflow，以及 Workflow Type 派生不出 Go 标识符的，不生成桥，用 `workflow.ExecuteChildWorkflow` 调用。
- 签名断言让 Workflow 函数签名与桥的漂移在 Go 编译期暴露。
- 输入输出类型来自其他包（`dto.Out`）时，桥文件按那个包的真实包名导入它：目录名与包名不同（`go-dto/` 里的 `package dto`、以 `/v2` 结尾的模块根）也一样。
- 包里已经声明了同名的包级标识符（例如 v1.1.0 之前自己写的 `ExecuteTransferChild` helper）时不生成这个桥，生成器在 stderr 打出 `warning: ... 不生成子 Workflow 桥 ...`，其余产物照常生成。调用这个名字的代码调用的是自己的函数，按普通 Go 处理；要用生成的桥就把自己的声明改名。
- 桥文件里的导入名不冲突：类型引用的包与 `context`、`embed` 或 SDK 的 `activity`、`workflow`、`registration` 同名（例如自己名为 `activity` 的 DTO 包），或与本包的包级声明同名时，后者改用 `stdcontext`、`stdembed`、`tenutoactivity`、`tenutoworkflow`、`tenutoregistration`；两个类型包同名时后一个加数字后缀。

父 Workflow 调用桥的写法与 Activity 桥相同（`out, err := ...`、`out, err = ...`、`return ...`、`if _, err := ...; err != nil`，协程闭包里同样可用），第三个参数起是可选的 `workflow.ChildWorkflowOptions`。生成器在翻译前把调用改写成 `workflow.ExecuteChildWorkflow(ctx, "<type>", in, opts...).Get(ctx, &out)`：

- Workflow Type 取自被调用包的 `@Workflow(type=...)`，`out` 的类型是它的输出类型，Program 的类型表包含这个类型，输出按它解码，字段可以直接比较与分支。
- 输出类型来自另一个包（契约包或只放类型的 DTO 包）时，父 Workflow 的文件要导入那个包，改写用这个文件里的导入名（别名或真实包名）；没有导入时报出类型的写法与包路径。
- 改写结果与手写的这行 `ExecuteChildWorkflow` 相同：Program、命令、Child ID 与 History 都一样，子 Workflow 桥不进入产物的 `activities`。Program 格式与解释器没有变化，不需要新的 Server 或 Worker 能力，新旧 Server、Worker 混跑时与手写 `ExecuteChildWorkflow` 的行为相同。
- 被调用的包按以下方式找到，只读取以 `alias.ExecuteXxxChild` 形式被引用的包（`alias` 是别名，或被导入包的真实包名，目录名可以与包名不同）：
  - 同一个包：Workflow 递归调用自己的桥。
  - 同一模块的其他包：按模块内路径找到目录，生成父 Workflow 时一并写出那个包的桥文件（首次生成不依赖已有产物）。
  - 另一个 Go 模块：按 `go` 命令解析出的目录（`go.mod` 的 `require` 与 `replace`）读取它的 `@Workflow`，不写那个模块的文件；它的桥由那个模块自己生成并随源码发布。被调用模块需要用带子 Workflow 桥的生成器（v1.1.0 起）生成过。
- 子 Workflow 的定义（`WorkflowDefinition()` / `WorkflowDefinitions()`）要登记在同一 Namespace 的某个 Worker 上，见 [Child Workflow](/develop/child-workflows)。

## Workflow 代码的生成期诊断

生成器把 Workflow 函数和它调用的函数（[同包函数](/develop/go-subset#同包函数)、[其他包的函数与方法](/develop/go-subset#其他包的函数)）一起检查，下列写法报 `file:line` 并给出替代写法，失败时不写任何产物：

| 写法 | 诊断内容 |
| --- | --- |
| `time.Now`、`math/rand`、`os`、`net`、`sync`、`errors`、`github.com/google/uuid` | 对应的 `workflow.*` 替代或放进 Activity |
| [可调用的标准库函数](/develop/go-subset#标准库函数)以外的标准库函数，如 `strings.Title`、`sort.Strings` | `<pkg>.<Func> is not supported`，并列出该包可调用的函数 |
| 标准库类型的值与方法，如 `strings.Builder`、`time.Duration` 的 `String()` | `type ... is not supported` / `method call ... is not supported` |
| 其他 Go 模块的函数 | `call of <pkg>.<Func> is not supported: the package is not bound by the host` |
| `fmt` 的非常量格式串、`%T`、`%q`、动词与操作数不匹配、个数不一致、带方法的类型或复合类型作操作数 | 指出格式串或操作数 |
| 泛型、可变参数函数，包级变量 | 指向函数声明或变量使用处 |
| 在 slice 元素上调用指针接收者方法、多返回值的调用直接作方法实参 | `不能这样调用方法 <包名>.<类型>.M：<原因与写法>` |
| 同包函数或方法当成值使用 | `本包函数 X 不能作为值使用` |
| 其他包的变量、当值使用的函数、翻译不了的方法写法 | `不能这样使用其他包 <包路径> 的方法 M：<原因与写法>` / `其他包的变量 lib.Limit 在 Workflow 里读不到` / `其他包的函数 lib.Double 不能作为值使用` |
| 共用函数里的未导出类型或字段 | `共用函数里用到了 <包名> 包未导出的类型 X` |
| 直接调用 `@Workflow` 函数 | 提示用 `ExecuteXxxChild` 启动子 Workflow |
| 用到 `@Activity` 方法（调用、当值、作 `ExecuteActivity` 的参数） | `方法 Warehouse.Reserve 是 @Activity，Workflow 里没有它的接收者；用生成的桥 CallReserve 调度` |

## 启动自动登记

Worker 配置引用生成的定义，`Start` 在开始 poll 之前同步登记：

```go
w, err := worker.New(c, worker.Options{
    Workflows:  []registration.Definition{startupflow.WorkflowDefinition()},
    Activities: registry, // startupflow.RegisterActivities 登记的 Activity
})
if err != nil {
    return err
}
w.Start(ctx)
if err := w.WaitReady(ctx); err != nil {
    return err
}
```

`c` 是 `client.Dial` 创建的 Client，定义登记到它的 Namespace。

| 登记输入 | latest |
| --- | --- |
| 新内容首次出现 | 指向新内容 |
| 同 hash 重复启动且已有 latest | 保持不变 |
| 内容已登记、latest 尚未建立 | 补激活该内容 |
| 配置非法 | 保持不变，登记失败，`WaitReady` 返回错误 |

登记只改变 latest。运行中的 Run 按自身 `policy` 决定是否采用新内容，见 [Workflow 版本管理](/develop/versioning)。

## 契约对照

产物的 `activities` 里的 `input` / `output` 是 wire 指纹（`wire:<hash>`），由 JSON 字段名、类型和可选性计算，与 Go 包名和类型名无关。Worker 侧 `activity.ContractOf[In, Out](type)` 使用同一算法，Worker 启动时随路由上报自己的契约，同时带上入参出参的 wire 结构；声明侧的结构由 Server 按指纹在 Program 的类型表里找到。Server 在 Worker 领取 Activity 时对照两侧契约：指纹相同即兼容，不同时按数据流向比较结构（入参新增字段兼容，删字段、改名、改类型不兼容），不兼容时拒绝这次领取（Server 日志 `activity claim refused`，原因 `activity "..." contract mismatch on worker "..." ...`），任务约 1s 后重新投递，Run 不暂停，见 [Workflow 版本管理](/develop/versioning)。Worker 注册、定义登记与调度阶段不做这项对照。

wire 指纹支持的类型：字符串、布尔、定宽整数与 `int`、浮点、指针、slice、定长数组、字符串 key 的 map、结构体、空接口，以及由它们组成的具名类型与递归类型（递归位置记为指向外层类型的回指，与类型名无关）。自带 JSON 或文本编码的类型与具名的有方法的接口记为 `json` 标量。以下类型返回错误：`uint`、`[]byte`、匿名嵌入字段、`time.Time`、自带编码的 `error` 类型、`omitempty` 之外的 json tag 选项、非字符串 key 的 map（包括自带编码的键类型）。

完整示例见仓库 `docs/examples/startup-workflow`、`docs/examples/child-workflow`（子 Workflow 桥）、`docs/examples/saga-workflow`、`docs/examples/shared-flow`（多个业务包共用一个流程函数）、`docs/examples/versioned-workflow`、`docs/examples/multiprocess`。
