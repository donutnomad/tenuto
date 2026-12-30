# 注解与代码生成

代码位置：`compiler/sdkgen/annotation.go`（注解）、`compiler/sdkgen/contracts.go`（契约与桥）、`compiler/cmd/tenuto-workflow-gen/main.go`（命令）。

## 注解语法

注解写在声明文档注释的 `//` 行里，形如 `@Kind(key=value,key="value")`：逗号分隔，值可带双引号也可不带。

```go
// @Workflow(type="lifecycle-demo",name="Lifecycle Demo",policy=auto_upgrade,version=v2)
func Lifecycle(ctx workflow.Context, in Input) (Output, error)

// @Activity(type="lifecycle.charge",queue="lifecycle")
func Charge(ctx context.Context, in ChargeInput) (ChargeOutput, error)

// @RemoteActivity(type="payments.settle",queue="payments")
type SettleRemote func(context.Context, SettleInput) (SettleOutput, error)
```

### @Workflow

| key | 必填 | 含义 |
| --- | --- | --- |
| `type` | 是 | Workflow Type；启动 Run、Child、Continue-As-New、Schedule 都用它 |
| `name` | 否 | 展示名，缺省等于 `type` |
| `policy` | 否 | `auto_upgrade`（缺省）或 `pinned`；其他值（包括 `auto`）报错 |
| `version` | 否 | 作者声明的发布标签，写入产物 JSON 并参与内容 hash |

Workflow 函数规则：

- 包级普通函数，第一个参数 `workflow.Context`；输入是一个 struct DTO（或其指针）、`map[string]any`、自带 JSON 编码的类型、具名接口或省略，形参名任意（不必叫 `input`）；标量、切片、`any` 入参生成时报 `Workflow W 的输入类型 ... 不是 JSON object`；返回 `(Out, error)`、`(*Out, error)`、`error` 或只返回数据。
- 输出类型是 struct、struct 指针或 `map[string]any`；Run 的 Output 存成 JSON object。
- 一个包目录可以有多条 `@Workflow`，见下文「一个包多个 Workflow」。
- 签名为 `func(workflow.Context, In) (Out, error)` 时生成子 Workflow 桥 `ExecuteXxxChild`（见下文「子 Workflow 桥」）。
- `sdk/workflow` 可以用命名别名导入（`wf "github.com/donutnomad/tenuto/sdk/workflow"`），生成器把别名改写成 Worker 绑定的包名 `workflow`；用别名时同一文件里不能再有名为 `workflow` 的标识符（生成期报 `file:line`）。点导入与空白导入被拒绝。

### @Activity

| key | 必填 | 含义 |
| --- | --- | --- |
| `type` | 是 | Activity Type：路由、注册、重放对照共用的身份 |
| `queue` | 否 | Activity Task Queue；写了时产物声明它，生成的 `RegisterActivities` 连同它一起登记；省略时由 Server 按 Worker 的登记选路（Worker 的 `ActivityTaskQueues`，不写时是 `default`） |

两种形态，key 相同（`type`、`queue`）：

| 形态 | 写法 | 生成内容 |
| --- | --- | --- |
| 本地实现 | `@Activity` 标在包级函数上 | 桥 `CallX` 与 `FuncX`、`activity.Caller` 与 `activity.Handler` 签名断言、进入 `RegisterActivities` |
| 结构体方法 | `@Activity` 标在方法上（接收者 `T` 或 `*T`，非泛型） | 桥 `CallX` 与 `FuncX`、登记函数 `Register<结构体名>Activities(registry, receiver)` |
| 远程契约 | `@RemoteActivity` 标在 `type X func(context.Context, In) (Out, error)` 上 | 桥 `CallX`、`FuncX` 与标记函数 `<类型名>Activity`（如 `SettleRemoteActivity`）；实现由拥有它的 Worker 用 `activity.RegisterActivityOnQueue` 登记 |

约束：

- 签名：第一个参数 `context.Context`，后面任意个参数；返回 `(Out, error)` 或只返回 `error`。`Out` 是 struct 或 `map[string]any`。
- 实现是包级函数，或本包非泛型类型的方法；命名函数类型用 `@RemoteActivity`，写 `@Activity` 报错。
- 一个声明只带一条 `@Activity` 或 `@RemoteActivity`；同一批契约里 `type` 唯一、桥名唯一。

结构体方法（依赖放进结构体，示例 `docs/examples/shared-flow/addressbooks`）：

```go
// @Activity(type="warehouse.reserve",queue="warehouse")
func (w *Warehouse) Reserve(ctx context.Context, in ReserveInput) (ReserveOutput, error) { ... }

// Workflow：out, err := CallReserve(ctx, in, options)，与普通函数相同
// Worker：err := inventory.RegisterWarehouseActivities(registry, &inventory.Warehouse{...})
```

- `RegisterActivities` 只登记普通函数；包里只有方法时不生成。
- 桥名取自 `type`，产物只记 `type`，方法、结构体改名不改变它；普通函数改成方法会改变内容版本。
- Workflow 里写 `w.Reserve(...)` 或 `workflow.ExecuteActivity(ctx, w.Reserve, ...)` 在生成期报错。需要 Future 时直接写 type（字面量或常量）：`workflow.ExecuteActivity(ctx, "warehouse.reserve", in, options)`；方法所在的包是本包或被导入时，队列与契约自动取自注解。

### 多个参数与只返回 error

```go
// @Activity(type="orders.complete-update",queue="orders")
func (u *UseCase) CompleteUpdate(ctx context.Context, cmd UpdateCmd, approved bool) error

// 生成
type CompleteUpdateArgs struct {
    Cmd      UpdateCmd `json:"cmd"`
    Approved bool      `json:"approved"`
}
func CallCompleteUpdate(ctx workflow.Context, cmd UpdateCmd, approved bool, opts ...workflow.ActivityOptions) error
func FuncCompleteUpdate(ctx workflow.Context, cmd UpdateCmd, approved bool, opts ...workflow.ActivityOptions) func() error

// Workflow
if err := CallCompleteUpdate(ctx, cmd, true, options); err != nil { return Output{}, err }
```

- 输入 JSON：一个 struct 或 `map[string]any` 参数是它自己（不生成 `Args`）；没有参数是 `{}`；一个其他类型或两个以上参数是 `<X>Args`，每个参数一个字段，字段名是参数名。`<X>` 是桥名去掉 `Call`。
- 参数名是 History 里的字段名：有 Run 在跑时改名等于改 `json` tag（`contract mismatch`），见 `versioning.md`。单结构体参数再加参数也会改变 JSON：换新的 `type`，旧登记保留到旧 Run 结束。
- 把输入结构体拆成参数时，字段的 JSON 名要与参数名相同才兼容（没有 tag 的 `Cmd` 与 `cmd` 不同）。`(Done, error)` 的 `Done` 是空结构体时，改成只返回 `error` 兼容。
- `ExecuteActivity(ctx, "type", ...)` 直接调度多参数 Activity 时，输入写 `<X>Args{...}`；只返回 `error` 的用 `Get(ctx, nil)`。
- 生成期报错：参数没有名字或名为 `_`、可变参数、指针参数、首字母大写后重名或只有大小写不同、包里已声明 `<X>Args`；参数类型是 `[]byte`、`error`、匿名的有方法的接口、`uint`、非 `string` 键的 map、channel、函数或 `time.Time`。自带 JSON / 文本编码的类型与具名接口可以作参数（单个也包进 `<X>Args`）。作结果的规则见 `go-subset.md`「不透明值与内置数值类型」。
- `@RemoteActivity` 相同（参数要写名字）；实现方登记接收同样 JSON 字段的结构体，没有输出时返回 `struct{}`。

### 桥名

桥名从 `type` 派生，与 Go 函数名无关：按 `.` 切分 `type`，去掉末尾的版本段（`v1`、`V2`、`2`、`v1beta1`，至少保留一段），取剩下的最后一段，按 `_` `-` `/` 分词转成导出式驼峰，加前缀 `Call`。

| `type` | 桥 |
| --- | --- |
| `startup.say-hello` | `CallSayHello` |
| `payments.settle` | `CallSettle` |
| `payments.charge.v1` | `CallCharge` |
| `lifecycle.charge-v2` | `CallChargeV2` |

两个 `type` 派生出同一个桥名时生成失败（`生成的桥名 CallCharge 与 <file:line> 冲突`），例如 `payments.charge` 与 `refunds.charge`、`payments.charge` 与 `payments.charge.v2`；改其中一个 `type` 的末段（`payments.charge-v2`）。

## 运行生成

业务模块先登记 tool：`go get -tool github.com/donutnomad/tenuto/compiler/cmd/tenuto-workflow-gen@latest`（版本随 `require github.com/donutnomad/tenuto` 固定）。Workflow 包里写 `//go:generate go tool tenuto-workflow-gen generate .`，从模块根目录执行 `go generate ./...`；`go build` 不执行生成，产物与源码一起提交。手写代码引用其他生成器（mock、gorm 等）的产物时，先运行那些生成器，再运行 `tenuto-workflow-gen`：手写代码里的类型错误会让生成失败。

```bash
# 只生成，不联网；可以一次传多个包目录
go tool tenuto-workflow-gen generate ./path/to/pkg

# 保存后自动重新生成（监听手写源码的内容哈希；失败保留上次成功产物）
go tool tenuto-workflow-gen generate -watch ./path/to/pkg

# 生成后只登记，latest 不变（POST /runtime/workflow/artifacts）
go tool tenuto-workflow-gen generate \
  -url http://localhost:7400 -namespace orders ./path/to/pkg

# 生成后注册并激活 latest（POST /runtime/workflow/register），用于显式发布与回滚
go tool tenuto-workflow-gen generate \
  -url http://localhost:7400 -namespace orders -publish ./path/to/pkg
```

| 参数 | 作用 |
| --- | --- |
| `<pkgdir>...` | 包目录，位于某个 Go 模块内，至少含一条 `@Workflow` 或 `@Activity` |
| `-lang` | `v1`（缺省，冻结）或 `v2`（值语义与 Go 一致；Program 要求 Worker 声明 `wflang-semantics:v2`）；也接受 `wflang/v1`、`wflang/v2` 写法；其他值退出码 2 |
| `-gzip` | 没有作用，产物总是压缩的；保留给已有的生成命令 |
| `-types <dir>` | 声明包目录（`@WorkflowType`），可重复；Workflow 调用声明类型的方法时必需。声明包本身用 `generate <dir>` 写出 `Types()`。见 `go-subset.md`「调用自己类型的方法」 |
| `-watch` | 监听入口文件、同包 DTO、被引用的契约包、共用函数包、被调用的子 Workflow 包与直接、间接引用的 `@Workflow` 包；每次生成后（包括失败）更新监听目录；生成进行中的保存在本次结束后再触发一次生成 |
| `-url` | 生成成功后把每份产物提交到该 Server（只发 `namespace` 与 `workflow`）；省略时不联网 |
| `-namespace` | 提交使用的 Namespace，缺省 `default` |
| `-publish` | 配合 `-url`：注册并激活 latest；省略时只登记 |

Server 开启 `WORKFLOW_HTTP_AUTH_TOKEN` 时用环境变量 `TENUTO_AUTH_TOKEN` 传 token。

生成完打印 `output: <dir> (content version <version>)`，`<version>` 与服务端登记后报告的版本相同；多条 `@Workflow` 时每条一行，目录后写出 Workflow Type。

在 Tenuto 仓库内：

```bash
go generate ./...     # 唯一入口：server/cmd/tenuto-server/main.go 的 //go:generate
make build-example    # 先生成再构建示例二进制
```

仓库内新增 Workflow 包时，把包目录追加到 `server/cmd/tenuto-server/main.go` 里 `tenuto-workflow-gen generate` 那条指令的参数列表。Workflow 包引用的契约包（只含 `@Activity` 的包）在生成该 Workflow 包时一并写出桥文件；契约包与 Workflow 包位于同一个 Go 模块。

`go build` 不执行生成：改了 Workflow、Activity 签名、DTO 或注解之后先生成再构建，否则二进制里 embed 的是上一次的定义。

## 生成产物

| 文件 | 内容 |
| --- | --- |
| `wl_gen.go` | 每个契约包的 `CallX` 与 `FuncX` 桥、签名断言；有本地实现时含 `RegisterActivities(registry *activity.Registry) error`；`@Workflow` 包另有子 Workflow 桥 `ExecuteXxxChild`、常量 `const XxxWorkflowType = "<type>"`（启动方、Schedule 与 Workflow 代码都能用；用到其他包的常量时与生成顺序无关，改了 `type` 后 `go generate ./...` 一次即可）与定义变量 `var XxxWorkflow = registration.NewWorkflow(XxxWorkflowType)`（只用在普通 Go 代码），并 embed 产物，导出 `WorkflowDefinition() registration.Definition`，多条时 `WorkflowDefinitions() []registration.Definition` |
| `wl.gz` | 包里全部 `@Workflow` 的定义：gzip 压缩的 JSON 数组，按函数名排序。每个元素是 Runtime 接受的 WorkflowConfig：`program`（WLang 程序）、`activities`（符号，结构体方法是 `type` → `type`、`task_queue`、输入输出 wire 指纹）、`policy`、`version`。查看：`gzip -dc wl.gz \| jq '.[].activities'` |

每个包至多这两个生成文件；只含 `@Activity` 的包目录只有 `wl_gen.go`，只含 `@Workflow` 的包的 `wl_gen.go` 里只有子 Workflow 桥与 Workflow 定义。每组前有一行 `// ======================== PrepareAdd: (*Service).PrepareAdd ========================`，写明桥名 X 与真正的实现，下面先是签名断言，再是 `CallX`、`FuncX`；其余各组（子 Workflow 桥、登记函数、Workflow 定义变量、Workflow 定义）的标题是函数名或变量名。以前的 `zz_<pkg>_*_gen.go`、`workflow.json`、`workflow.<函数名>.json`（含 `.gz`）在重新生成时被取代并删除，内容版本不变；生成器与 SDK 用同一个 Tenuto 版本。内容相同时不重写文件；同一份源码在不同 checkout 得到相同的内容 hash。全部产物提交进版本库，全部由生成器维护。

### 一个包多个 Workflow

- 一条：`WorkflowDefinition()`。多条：Worker 写 `Workflows: riskscreens.WorkflowDefinitions()`，与其他定义合并用 `append`。产物都在同一个 `wl.gz`。
- 每个 Workflow 的内容版本只取决于它用到的代码；任何一条生成失败时整个包保留上次产物。
- 拒绝：`type` 重复、`@Workflow` 之间直接调用（用 `ExecuteXxxChild`）。
- Server 目录登记（`WORKFLOW_ARTIFACTS`）识别 `wl.gz` 与以前的文件名；v1.2.8 的 Server 目录登记只认 `workflow.json`。Worker 启动登记不需要升级 Server。

生成的桥（来源：`docs/examples/startup-workflow/wl_gen.go`）：

```go
var _ activity.Caller[SayHelloInput, SayHelloOutput] = CallSayHello
var _ activity.Handler[SayHelloInput, SayHelloOutput] = SayHello

func CallSayHello(ctx workflow.Context, in SayHelloInput, opts ...workflow.ActivityOptions) (SayHelloOutput, error) {
    var out SayHelloOutput
    err := workflow.ExecuteActivity(ctx, SayHello, in, opts...).Get(ctx, &out)
    return out, err
}

func RegisterActivities(registry *activity.Registry) error {
    if err := activity.RegisterActivityOnQueue(registry, "startup", "startup.say-hello", SayHello); err != nil {
        return err
    }
    return nil
}
```

## 桥调用规则

生成器在翻译前把 Workflow 函数及其调用的函数里的桥调用重写成 `workflow.ExecuteActivity(...).Get(...)`。支持的形态：

```go
out, err := inventory.CallReserve(ctx, in, workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second})
out, err = inventory.CallReserve(ctx, in, workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second})
return inventory.CallReserve(ctx, in, workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second})
if _, err := inventory.CallReserve(ctx, in, workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second}); err != nil { ... }
paid, err := CallCharge(ctx, in, workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second})

// 只返回 error 的 Activity
err := inventory.CallRelease(ctx, orderID, reason, options)
if err := inventory.CallRelease(ctx, orderID, reason, options); err != nil { ... }
return inventory.CallRelease(ctx, orderID, reason, options)
return Output{}, inventory.CallRelease(ctx, orderID, reason, options)
```

- 输入可以是 struct 字面量、struct 变量、Workflow 入口形参或 `map[string]any`。
- 同包写 `CallX(ctx, in, opts)`，跨包写 `pkg.CallX(ctx, in, opts)`，Workflow 文件 import 契约包。`opts` 是 `workflow.ActivityOptions`，至少设置 `StartToCloseTimeout` 或 `ScheduleToCloseTimeout`，否则生成器报错。
- `out` 可以是 `_`，`err` 必须接收。

## 绑定参数的桥 FuncX

```go
func FuncCharge(ctx workflow.Context, in ChargeInput, opts ...workflow.ActivityOptions) func() (ChargeOutput, error)
```

- 实参在调用 `FuncX` 时求值，Activity 在调用返回的函数时调度。用来把步骤传给流程函数。
- 写在 Workflow 函数及其调用的函数里的任意表达式位置，超时要求与 `CallX` 相同。
- 参数与 `CallX` 相同；Activity 只返回 `error` 时返回 `func() error`。
- 生成期报错：`FuncX` 本身当值使用、`opts...` 展开、写在 `CallX` / `ExecuteXxxChild` 实参里。
- 包里已声明同名标识符时不生成（打 `warning:`）。

## 子 Workflow 桥

每个签名为 `func(workflow.Context, In) (Out, error)` 的 `@Workflow` 在自己包的 `wl_gen.go` 里得到（来源：`docs/examples/child-workflow/transfer/wl_gen.go`）：

```go
var _ func(workflow.Context, TransferInput) (TransferOutput, error) = Transfer

func ExecuteTransferChild(ctx workflow.Context, in TransferInput, opts ...workflow.ChildWorkflowOptions) (TransferOutput, error) {
    var out TransferOutput
    err := workflow.ExecuteChildWorkflow(ctx, "custodian.transfer", in, opts...).Get(ctx, &out)
    return out, err
}
```

- 桥名 = `Execute` + Workflow Type 按 Activity 桥名规则派生的名字 + `Child`：`custodian.transfer` → `ExecuteTransferChild`，`custodian.risk-screen` → `ExecuteRiskScreenChild`。
- 没有输入、只返回 `error` 或只返回数据的 Workflow、Type 派生不出标识符的 Workflow 不生成桥；用 `workflow.ExecuteChildWorkflow`。
- 输入输出类型来自其他包时，桥文件按那个包的真实包名导入（目录名可以与包名不同，如 `go-dto/` 里的 `package dto`、`/v2` 模块根）。类型包或本包声明与 `context` / `embed` / `activity` / `workflow` / `registration` 同名时，桥文件给这些导入换名（`stdcontext`、`stdembed`、`tenutoactivity`、`tenutoworkflow`、`tenutoregistration`），两个类型包同名时后一个加数字后缀。
- 包里已有同名的包级声明（自己写的 `ExecuteXxxChild` helper）时不生成这个桥，生成器在 stderr 打 `warning: ... 不生成子 Workflow 桥 ...`；调用这个名字的代码用的是自己的函数，要用桥就把自己的声明改名。
- 父 Workflow 的调用形态与 `CallX` 相同（`out, err := ...`、`out, err = ...`、`return ...`、`if _, err := ...; err != nil`，协程闭包里也可以），生成器改写成 `workflow.ExecuteChildWorkflow(ctx, "<type>", in, opts...).Get(ctx, &out)`：Program、命令与 History 与手写这行相同，不进入 `activities`，不需要新 Server 或 Worker 能力。
- 被调用包的定位：同包（递归）；同模块其他包（生成父 Workflow 时一并写出它的桥文件）；另一个 Go 模块（按 `go` 命令解析 `require` / `replace` 得到目录，只读它的 `@Workflow`，不写那个模块的文件，那个模块自己生成并发布桥）。只读取以 `alias.ExecuteXxxChild` 形式引用的包（`alias` 是导入别名或被导入包的真实包名）。输出类型在另一个包（契约包或只放类型的 DTO 包）时，父 Workflow 的文件要导入它，改写用这个文件里的导入名；没有导入时报出类型写法与包路径。
- 示例：`docs/examples/child-workflow`（`payout` 并发调用两次 `riskscreen`，再调用 `transfer`，按 `out.Status` 分支）。

## 契约与 wire 指纹

产物的 `activities` 里 `input` / `output` 是 `wire:<hash>`，由 JSON 字段名、字段类型、`omitempty`、嵌套结构计算，与 Go 包名和类型名无关。Worker 侧 `activity.ContractOf[In, Out](type)` 用同一算法。两侧 DTO 可以各自定义，wire 结构相同则指纹相同。增加一个字段（即使 `omitempty`）指纹就变。

wire 支持的类型：字符串、布尔、定宽整数与 `int`、浮点、指针、slice、定长数组、字符串 key 的 map、struct、空接口，以及由它们组成的具名类型与递归类型。

自带 JSON / 文本编码的类型与具名的有方法的接口记为 `json` 标量。返回错误的类型：`uint`、`[]byte`、匿名嵌入字段、`time.Time`、自带编码的 `error` 类型、`omitempty` 之外的 json tag 选项、非字符串 key 的 map。时间用 RFC 3339 字符串或 Unix 整数字段传递。

## 生成器错误

全部带 `file:line`，失败时不写任何 JSON 产物。

| 错误原文（节选） | 处理 |
| --- | --- |
| `注解必须写成 // 行注释` | 把 `/* */` 里的注解改成 `//` |
| `@Workflow 未知 key "..."` / `@Activity 未知 key "..."` / `key "..." 重复` | 只用上表的 key |
| `@Workflow 缺少 type` / `@Activity 缺少 type` | 补必填项 |
| `@Workflow policy="..." 未知，支持 auto_upgrade、pinned` | 改成两者之一 |
| `@Workflow type="..." 重复声明` | 每条 `@Workflow` 用不同的 `type` |
| `@Workflow 函数名 A 与 ... 生成同一个产物文件` | 改函数名 |
| `X 是 @Workflow，不能直接调用` / `不能直接调用 @Workflow 函数` | 用 `ExecuteXxxChild` |
| `其他包的变量` / `其他包的函数 ... 不能作为值使用` / `不能这样使用其他包` / `包未导出的类型` | 见 `go-subset.md` 的「其他包的函数」 |
| `@Workflow 函数不能是方法` | 改成包级函数 |
| `方法 T.M 是 @Activity，Workflow 里没有它的接收者` | 用报错里写出的桥 `CallX` |
| `@Activity 方法的接收者必须是本包的非泛型类型` | 去掉类型参数，或用 `@RemoteActivity` 声明契约后手动登记 |
| `要为方法 T.M 生成的函数 ... 同名` / `登记函数都叫 ...` | 给自己的声明或类型改名 |
| `@RemoteActivity 只能标注命名函数类型` / `命名函数类型 X 是远端契约，用 @RemoteActivity 标注`  | 实现函数用 `@Activity`，命名函数类型用 `@RemoteActivity` |
| `activity 契约第一个参数必须是 context.Context` / `必须返回 error 或 (out, error)` / `最后一个返回值必须是 error` | 改成 `func(ctx, 参数...) (Out, error)` 或 `func(ctx, 参数...) error` |
| `@Activity type="..." 的输出类型 X 不是 JSON object；Activity 的输入输出必须是 struct 或 map[string]any` | 输出包进 struct 字段 |
| `有没有名字或名为 _ 的参数` / `参数名 X 首字母不能大写` / `参数名 X 与 Y 只差大小写` | 参数名是 JSON 字段名：给每个参数一个以字母开头、互不相同的名字 |
| `参数 X 是可变参数` / `参数 X 是指针类型 *T` | 改成切片 `[]T` / 改成值类型 |
| `参数 X 的类型 T 不支持：...` | 按报错改类型：`[]byte` → base64 `string`，`error` → `err.Error()`，`uint` → `uint64`，`time.Time` → `int64` 或 `string` |
| `warning: Workflow type a.x、b.x 的定义变量都叫 XWorkflow，它与常量 XWorkflowType 都不生成` | 改 `type` 让末段不同，或在启动方直接写字符串 |
| `warning: 包里已经声明了 XWorkflowType（...），不生成 Workflow Type 常量 XWorkflowType` | 删掉手写的常量，用生成的 |
| `要为 @Activity type="..." 生成的结构体 XArgs 与 ... 的声明同名` | 给自己的声明改名 |
| `Workflow W 的输入类型 X 不是 JSON object；Workflow 的输入必须是 struct（或其指针）或 map[string]any` | 包进 struct 字段 |
| `@Activity type="..." 重复声明` / `生成的桥名 ... 与 ... 冲突` | 改 `type` |
| `X 直接调用了 @Activity 实现 ...；activity 只能通过生成的桥 CallX 调度` | 改成 `CallX(ctx, in, workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second})` |
| `CallX(ctx, in) 没有设置 StartToCloseTimeout 或 ScheduleToCloseTimeout` | 给调用传 `workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second}`（或设置 `ScheduleToCloseTimeout`），或在开头用 `workflow.WithActivityOptions` 设置到 `ctx` 上；Update Handler 的 `ctx` 要在 Handler 内另设 |
| `Update Handler 里的 workflow.AllHandlersFinished(ctx) 恒为 false` | 移到主流程返回之前 |
| `Workflow W 的 workflow.Context 形参叫 c；把它改名为 ctx` | 形参改名为 `ctx` |
| `X 只能用作 out, err := ...、out, err = ... 或 return ... 的完整右值` | 先赋给变量，再在表达式里用变量 |
| `X 的返回值被丢弃` / `X 的输出与错误都被丢弃；必须接收 err` / `X 的错误被丢弃；必须接收 err` | 至少接收 `err` |
| `X 只返回 error，必须赋值给一个变量 (err)` | 写 `err := CallX(...)` |
| `X 至少需要 N 个参数 (ctx, a, b)` | 写齐全部参数，选项放在最后 |
| `activity X 的 marker Y 在翻译产物里是变量引用` | Workflow 函数体内有同名局部变量、参数或函数值遮蔽了 Activity 符号，改名；或包没通过类型检查，先让它编译 |
| `workflow.go:12:9: cannot use ... as ... value`、`undefined: X`、`declared and not used: x` 等 Go 类型错误 | 包没有通过类型检查：先让手写代码编译通过再生成。其他函数里引用还没生成的 `WorkflowDefinition()` 不报错 |
| `workflow 里不能用 ...；用 ...` | 见 `go-subset.md` |
| `本包函数 X 不能作为值使用` / `方法 M 不能作为值使用` | 写闭包调用它 |
| `<pkg>.<Func> is not supported` / `call of <pkg>.<Func> is not supported` / `type strings.Builder is not supported` | 换用 `go-subset.md` 清单里的标准库函数，或放进 Activity |
| `generic function` / `variadic function` / `package-level variable ... is not supported` | 见 `go-subset.md` 的「同包函数」 |
| `workflow.SetUpdateHandler handler must be an inline function` 等 | 见 `messaging.md` |
| `workflow.IsApplicationError 只支持完整 if 条件` | 见 `errors.md` |
| `... (chan int): channels cannot cross workflow boundaries` / `embedded field X is outside json/plain-v1` 等 | 见 `go-subset.md` 的「数据类型」 |
| `常量 X 由 iota 或省略的表达式定义` | 给常量写出显式的值 |
| `<dir>: 既没有 @Workflow 也没有 @Activity 注解` | 目录传错，或注解语法没被识别 |
