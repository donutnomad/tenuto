---
title: Workflow 可用的 Go 语法
description: 翻译器接受的 Go 语法、运行期可用的符号与明确的限制
status: Stable
---

# Workflow 可用的 Go 语法

<FeatureStatus status="Stable" />

Workflow 函数体由翻译器 go2wlang 转成 WLang，再由 Worker 里的解释器执行。因此有两层边界：翻译器接受哪些语法，解释器在运行期能解析哪些符号。本页只约束带 `@Workflow` 注解的函数体；Activity 是原生 Go，不受这些限制。

## 语义级别（`-lang`）

生成器按 `-lang=v1|v2` 选择 Program 的语义级别，缺省 `v1`。两个级别对同一份 Go 源码给出不同的值语义：

| 项 | v1（冻结） | v2 |
| --- | --- | --- |
| `any` 容器里的 `int` 与 `int64`、具名类型与底层类型 | 不区分 | 区分，与 Go 一致 |
| 类型化 slice / map / 指针经 `any` 容器后断言 | 断言不回自己的类型 | 与 Go 一致 |
| `any` 与 nil 比较、指针比较 | 生成器改写为 `workflow.Equal`/`IsNil`/`SamePointer`/`TypeAssert*` | 直接翻译，由解释器按 Go 语义执行 |
| 带 init 的 `switch`、具名类型 | 生成器套 `if true`、擦除具名类型 | 不改写，descriptor 保留全部被引用的具名类型 |
| `map[string]int` 与 `map[Status]int` 的 descriptor ID | 相同（保持，避免改变已部署 Program 的指纹） | 不同（ID 包含 key 类型） |
| 生成期拒绝 | 下文各节的完整名单 | 产品规则（标准库清单、函数形态、SDK 调用形态、数据类型）与 wlang 能力表标为拒绝的项（如定长数组 `[N]T`） |

v2 下「比较」一节的改写与「与 Go 的差异」的编号表（GD-1～GD-8）为空：这些差异是 v1 的行为，v1 冻结保留。编号表之后另列的几项按各自的「级别」列。下文的拒绝名单、比较改写与差异表按 v1 书写；v2 Program 的 Go 签名里 `int` 就是 `int`（v1 映射为 `int64`）。

v2 的 slice 与 map 在 nil 上与 Go 一致：`xs == nil`、`nil == xs`、`m == nil` 按 Go 判定（`[]int{}`、`make([]int, 0)` 不等于 nil）；赋值、变量声明、`return`、实参、复合字面量元素与字段（含按位置的 struct 字面量 `Pair{nil, 2}`）、括号包裹的 `(nil)` 里的 `nil` 得到目标类型的 nil slice / nil map：`len` 为 0、可以 `append`、读 nil map 得到零值。nil 经 `any` 容器保持类型：装着 nil slice 的 `any` 不等于 nil。v1 保持原行为（该写法在 v1 下多数在运行期报 `[E_TYPE]`）。

`-lang=v2` 生成的 Program 要求执行它的 Worker 声明 `wflang-semantics:v2` 能力（当前版本的 Worker 默认声明）；v1 Program 不增加这条要求，滚动升级期间旧 Worker 继续领取 v1 任务。

## 运行期可用的符号

解释器绑定以下内容：

- `sdk/workflow` 包的函数与类型（`workflow.ExecuteActivity`、`workflow.Sleep`、`workflow.ActivityOptions` 等）。
- 本次 Program 引用的 Activity 符号（`@Activity` 实现函数与 remote 标记函数）。
- Workflow 文件及契约包里的结构体类型。
- `time.Time` 值（来自 `workflow.Now(ctx)`）的方法：`Add`、`Sub`、`Before`、`After`、`Equal`、`Unix`、`UnixMilli`、`Format`、`String`。其他 `time.Time` 方法（`Year`、`Weekday` 等）与 `time.Duration` 的方法（`Seconds`、`Milliseconds` 等；`time.Duration` 在 Workflow 里是 int64 纳秒）在生成期报 `file:line`。
- 下表列出的确定性标准库函数（见[标准库函数](#标准库函数)）。
- Workflow 函数调用的同包函数与方法（见[同包函数](#同包函数)）、同一 Go 模块其他包的函数与方法（见[其他包的函数](#其他包的函数)）：它们的函数体与 Workflow 函数一起翻译进同一个程序。

生成器在生成期把下列写法折叠成字面量：

- `time` 包常量：`time.Nanosecond` 到 `time.Hour`，以及 `time.RFC3339`、`time.DateTime`、`time.DateOnly` 等布局常量。
- `time.Duration` 类型与它的整数运算，例如 `30 * time.Second`、`time.Duration(n) * time.Minute`。`time.Duration` 在 WLang 里是 `int64` 纳秒。
- 常量：包级与函数内的 `const`（包括 `iota` 和同包其他文件里的常量）、常量运算 `1 << 10`，按 Go 推定的类型折叠，`var x int32 = 5` 得到 `int32`。取 SDK 常量的常量（`const notFound = workflow.ErrorTypeExternalWorkflowNotFound`）同样可用。只给源码、不给包目录的生成（`sdkgen.GenerateFromSource` 不设 `Dir`）里，类型是其他包具名类型、值又不是直接取 SDK 常量的常量（`const p workflow.ParentClosePolicy = "abandon"`）算不出值，生成期报 `file:line`，改成直接写 SDK 常量。
- `workflow.DefaultVersion`。

```go
const maxRounds = 3

deadline := workflow.Now(ctx).Add(2 * time.Hour)
for round := 1; round <= maxRounds; round++ {
    if err := workflow.Sleep(ctx, time.Duration(round)*10*time.Second); err != nil {
        return err
    }
    if workflow.Now(ctx).After(deadline) {
        break
    }
}
```

下列包和函数在生成期报错，错误信息带文件行号与替代写法：

| 写法 | 替代 |
| --- | --- |
| `time.Now`、`time.Since`、`time.Until` | `workflow.Now(ctx)` 与 `time.Time` 的 `Sub` |
| `time.Sleep`、`time.After`、`time.NewTimer`、`time.Tick`、`time.NewTicker`、`time.AfterFunc` | `workflow.Sleep(ctx, d)` |
| `time` 包的其他函数（`time.Parse`、`time.Unix` 等） | 放进 Activity |
| `math/rand`、`math/rand/v2`、`crypto/rand` | `workflow.RandomInt`、`workflow.RandomUUID`、`workflow.SideEffect` |
| `github.com/google/uuid` | `workflow.RandomUUID(ctx)` |
| `sync`、`sync/atomic` | `workflow.NewWaitGroup(ctx)`、`workflow.Await(ctx, cond)`；协程是协作式调度，共享变量直接读写 |
| `os`、`os/*`、`net`、`net/*` | 放进 Activity，或用 `workflow.SideEffect` 记录一次结果 |
| `errors` 包 | 构造错误用 `fmt.Errorf` 或 `workflow.NewApplicationError`，判断错误用 `workflow.IsApplicationError`、`workflow.IsCanceledError` |
| [标准库函数](#标准库函数)表以外的标准库函数（`sort.Strings`、`strings.Title`、`math.Pow` 等）与类型（`strings.Builder`） | 报错列出该包可调用的函数；其余计算放进 Activity |
| 其他 Go 模块的函数 | 放进 Activity |
| 其他包的变量、当值使用的函数与方法、经接口或嵌入字段调用的方法 | 见[其他包的函数](#其他包的函数) |
| 把同包函数或方法当成值（`f := helper`） | 写闭包 `func(x int) int { return helper(x) }`；`workflow.ExecuteActivity` 的 Activity 参数不受此限 |

## 标准库函数

Workflow 代码可以调用下面这些标准库函数，结果与原生 Go 相同（`go2wlang/differential_test.go` 对每个函数在原生 Go 与解释器里各跑一遍并比较结果）：

| 包 | 可调用的函数 |
| --- | --- |
| `strings` | `Contains`、`Count`、`EqualFold`、`Fields`、`HasPrefix`、`HasSuffix`、`Index`、`Join`、`LastIndex`、`Repeat`、`Replace`、`ReplaceAll`、`Split`、`ToLower`、`ToUpper`、`Trim`、`TrimLeft`、`TrimPrefix`、`TrimRight`、`TrimSpace`、`TrimSuffix` |
| `strconv` | `Atoi`、`FormatBool`、`FormatFloat`、`FormatInt`、`Itoa`、`ParseBool`、`ParseFloat`、`ParseInt` |
| `fmt` | `Sprintf`、`Sprint`、`Sprintln`、`Errorf` |
| `math` | `Abs`、`Ceil`、`Floor`、`Inf`、`IsInf`、`IsNaN`、`Max`、`Min`、`Mod`、`NaN`、`Round`、`Sqrt`、`Trunc`；常量（`math.MaxInt64`、`math.Pi` 等）在生成期折叠 |

```go
qty, err := strconv.Atoi(raw)
if err != nil {
    return fmt.Errorf("bad qty %s: %w", raw, err) // 文本：bad qty x: strconv.Atoi: parsing "x": invalid syntax
}
id := fmt.Sprintf("order-%05d", qty)
sku := strings.ToUpper(strings.TrimSpace(in.SKU))
```

- 多返回值与 Go 相同：`strconv.Atoi` 返回 `(int, error)`，错误值的 `Error()` 文本与 Go 一致，可以用 `%w` 包装后作为 Workflow 的失败返回。
- `strings.Split`、`strings.Fields` 返回 `[]string`，可以下标、`range`、`append`。
- `fmt` 的格式串必须是常量。支持的动词：`%v %d %b %o %x %X %s %t %e %E %f %F %g %G`，`fmt.Errorf` 另有 `%w`；标志 `+ - 空格 0`，`#` 只用于 `%x %X %o %b`；宽度与精度写数字（`%05.2f`）。操作数只能是布尔、整数、浮点、字符串（含无方法的具名类型，如 `type Status string`）与 `error`。生成器按 Go 的规则核对每个动词与操作数：`%T`、`%q`、`%*d`、`%[1]d`、动词与操作数不匹配、个数不一致、带 `String()` 等方法的类型（包括 `time.Duration`）、结构体、slice、map、`any` 都报 `file:line`。
- 这些函数在 Worker 进程里以 Go 实现执行，行为由构建 Worker 的 Go 工具链决定。会随 Go 版本或 CPU 架构变化的函数不在表里：`strconv.Quote` 与 `%q` 的转义取决于 Go 版本内置的 Unicode 表，`math.Pow` 等非精确舍入的浮点函数在 arm64 上可能被编译成 FMA 指令。`strings.ToUpper`、`ToLower`、`EqualFold` 同样依赖 Unicode 表，只有新 Unicode 版本新增的大小写字符会在升级 Go 后得到不同结果；参与分支判断的数据含这类字符时，升级 Go 版本按[版本控制](/develop/versioning)处理。

## 同包函数

Workflow 函数可以调用同一个包里的普通函数和方法（值接收者与指针接收者），包括其他文件里的函数。生成器从 Workflow 函数出发找出所有被调用的同包函数（包括它们再调用的），把函数体和 Workflow 函数一起翻译进同一个程序。

```go
func (l Line) Total() int { return l.Qty * l.Cents }

func (o *Order) paid(txHash string) { o.State, o.TxHash = "paid", txHash }

func reserve(ctx workflow.Context, sku string) (string, error) {
    out, err := CallReserve(ctx, ReserveInput{SKU: sku}, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
    return out.ID, err
}

func PlaceOrder(ctx workflow.Context, in OrderInput) (OrderOutput, error) {
    id, err := reserve(ctx, normalize(in.SKU))
    ...
}
```

- 支持：多返回值与命名返回值、`defer`、递归与互相调用（调用深度上限 128）、把 `workflow.Context` 作为参数并在函数里调度 Activity、timer、子 Workflow、调用桥 `CallX`、调用上表的标准库函数、读取包级常量。
- 指针接收者的方法直接修改调用它的变量：`order.paid(txHash)` 之后 `order.State` 就是新值，接收者是结构体类型。写法细节见[方法](#方法)。
- 参数按 Go 语义传值：结构体参数是副本，slice 与 map 共享。参数是普通局部变量，可以赋值（`in.Region = "us"`、`st.Iter++`），Workflow 入口参数也一样。函数只看得见自己的参数、局部变量、常量与可调用的函数。
- 生成期拒绝，报函数声明或调用点的 `file:line`：泛型函数、可变参数函数、嵌入字段提升的方法、经本包接口类型调用的方法、读写包级变量、把函数或方法当成值。
- 被调用函数的函数体属于产物：只改一个同包函数也会改变 Workflow 的内容版本，部署时按[版本控制](/develop/versioning)处理。
- 生成器对这些函数做与 Workflow 函数相同的检查与改写（`time.Now`、原生并发、桥调用形态等）。直接调用 `@Activity` 实现函数会报错，要经桥 `CallX` 调度。
- 直接调用 `@Workflow` 函数会报错，用子 Workflow 桥 [`ExecuteXxxChild`](/develop/code-generation#子-workflow-桥) 启动。

## 其他包的函数

Workflow 函数、同包函数可以调用同一 Go 模块里其他包的普通函数和方法，它们可以继续调用别的函数和方法（包括所在包未导出的）。多个业务包共用的流程写成一个普通包里的函数，各步骤用函数参数传入：

```go
package approvalflow

func Run(ctx workflow.Context, order Order, prepare func() (PrepareOutput, error),
    approve, reject func() (StepOutput, error)) (Output, error) { ... }
```

```go
package riskscreens

// @Workflow(type="create-risk-screen")
func CreateRiskScreen(ctx workflow.Context, in CreateInput) (approvalflow.Output, error) {
    options := approvalflow.Options()
    return approvalflow.Run(ctx, in.Order,
        FuncPrepareCreate(ctx, in, options),
        FuncApproveCreate(ctx, in, options),
        FuncRejectCreate(ctx, in, options))
}
```

`FuncPrepareCreate` 是生成器写出的[绑定参数的桥](/develop/code-generation#绑定参数的桥-funcx)。完整示例见 `docs/examples/shared-flow`。

### 方法

方法适合放状态转换这类跟着类型走的逻辑，写在 Workflow 包或其他包里都可以，语义与 Go 相同。指针接收者的方法直接修改 `rec`：

```go
package contract

func (r *Record) Released(txHash, target string) {
    r.State, r.TxHash, r.Target = "released", txHash, target
}
```

```go
if review.Approved {
    rec.Released(moved.TxHash, target)
} else {
    rec.Tainted(moved.TxHash, target)
}
```

- 指针接收者用于结构体类型，可以在字段（`rec.Money.Add(1)`）、指针变量、闭包、循环和 `defer` 里调用，也可以带 `workflow.Context` 并在方法里等待；等待期间其他协程看到的是同一个 `rec`。
- 值接收者的方法拿到副本，改动通过返回值带出：`rec = rec.WithNote("x")`。结构体与 `type Status string` 这类具名基础类型都可以带值接收者方法，指针上调用时自动解引用。
- 方法体遵守 Workflow 的语法范围：`*r = Record{...}` 写成逐个字段赋值，`r.Tags = append(r.Tags, x)` 先 `append` 到局部变量再赋给字段。

共用函数与方法的函数体进入每个调用它的 Workflow 的产物：改一个共用函数，所有调用它的 Workflow 的内容版本都改变。它们遵守与同包函数相同的规则（泛型、可变参数函数同样拒绝）。下列写法报原文件的 `file:line`，前两行对本包的方法同样适用：

| 写法 | 替代 |
| --- | --- |
| 在 slice 元素上调用指针接收者方法 `list[i].Mark()` | 先取到变量，调用后写回：`item := list[i]`、`item.Mark()`、`list[i] = item` |
| 非结构体类型的指针接收者 `func (c *Count) Up()` | 值接收者，返回改过的值：`c = c.Up()` |
| 经其他包的接口类型调用方法 | 具体类型的方法 |
| 嵌入字段提升的方法 `wallet.Twice()` | 嵌入字段改成有名字的字段 `Money lib.Money`，写 `wallet.Money.Twice()` |
| 泛型类型的方法 | 非泛型类型的方法 |
| 方法值 `f := rec.Released`、方法表达式 `lib.Record.Released` | 直接调用 `rec.Released(...)`；需要函数值时写闭包 |
| 把多返回值的调用直接作为方法实参 `m.Add(lib.Pair())` | 先接到变量，再逐个传入 |
| 读写其他包的变量 `lib.Limit` | 常量或参数 |
| 把其他包的函数当值 `f := lib.Double` | 闭包 `func(x int) int { return lib.Double(x) }`；`workflow.ExecuteActivity` 的 Activity 参数不受此限 |
| 共用函数与方法里使用未导出的类型或字段 | 导出它 |
| 其他 Go 模块的函数（包括子目录里带自己 `go.mod` 的包） | Activity |
| 直接调用其他包的 `@Activity` 实现（函数或方法） | 桥 `pkg.CallX` |
| 直接调用其他包的 `@Workflow` 函数 | 子 Workflow 桥 `pkg.ExecuteXxxChild` |

## 支持的语句

翻译产物与 Go 源码行为一致：下面的写法在 WLang 里得到和 Go 相同的结果，做不到一致的写法在生成期报错（见[生成期拒绝的语法](#生成期拒绝的语法)）。

- 变量：`var x = expr`、`var x T`、`x := expr`、`x = expr`、`a, b := call()`、`a, b = call()`、`_ = expr`。`a, b = call()` 与 `v, ok = m[k]` 更新已有变量。
- 求值次序：一条语句里的函数调用按源码从左到右执行，变量、字段与元素在最后一个调用之后读取，与 Go 编译器的结果相同。`return out, fut.Get(ctx, &out)` 返回写入后的 `out`，`a, b := total, add(5)`、`f(n, inc())`、`[]int{n, inc()}`、`if out.N < bump(&out)` 读到调用改写后的值。`&&`、`||` 右侧、`case` 与 `for` 条件里的调用在求值到它们时执行。装进 `any` 的 bool、结构体字面量与 map 元素例外，轮到它时取值：`[]any{n == 1, inc()}` 比较的是调用之前的 `n`。直接写 `workflow.ExecuteActivity(ctx, …)`、`workflow.ExecuteChildWorkflow(ctx, …)` 等 SDK 调用时，实参都在最后一个调用之后读取：选项里的调用会改写输入用到的变量时，先把输入存进变量。Go 语言规范没有规定变量读取与调用的先后，想让读者一眼看懂就把调用放到单独一行。
- 多值赋值：`a, b := x, y`、`a, b = b, a`、`i, xs[i] = 1, 9`，先求值左侧下标与全部右值，再依次赋值。
- 复合赋值：`+=`、`-=`、`*=`、`/=`、`%=`；`i++`、`i--`。map 元素同样可以：key 不存在时从元素类型的零值开始（`totals[k] += v`、`counts[k]++`）。下标只求值一次，右侧的函数调用在读取左侧的值之前执行（`xs[next()] += f()`），与 Go 相同。
- `return`，包括多返回值和命名返回值。
- `if` / `else` / `else if` / `if init; cond`，`init` 声明的变量只在该 `if` 内可见。
- 表达式 `switch`（tag 只求值一次）、条件 `switch`、类型 `switch`；`case` 里的 `break` 退出 `switch`。
- 三段式循环 `for i := from; cond; post`：每轮重新求值 `cond`，`post` 可以是任意简单语句（`i++`、`i += 2`、`i = i * 2`），循环体对 `i` 的写入带入下一轮，闭包捕获每轮自己的 `i`。循环体里的 `i := i * 10` 声明新变量，循环计数器不变。
- `for i := range xs`（`i` 是下标）、`for i, item := range xs`、`for _, item := range xs`、`for range xs`。迭代次数在循环开始时固定，元素在每轮开始时读取。
- `for i := range n`：`n` 可以是任意整数类型，`i` 与 `n` 同类型。
- `for k, v := range m`：按 key 升序遍历，见[确定性：Map 与迭代顺序](/develop/determinism#map-与迭代顺序)。
- `break`、`continue`，包括带标签的形式。
- `panic(expr)`、`defer` 调用（参数在 `defer` 处求值，按后进先出执行，可修改命名返回值），包括 `defer delete(m, k)`、`defer copy(dst, src)` 与 `defer panic(v)`。
- 裸块 `{ ... }` 有自己的作用域，块内 `x := 2` 不影响外层的 `x`。闭包（含 `defer` 的闭包）引用写下它时可见的变量，同一个块之后声明的同名变量是另一个变量。
- 局部变量、形参与本包函数可以与内建函数、`true` / `false` / `nil`、预声明类型同名（`len := 3`、`func copy(...)`）。包级类型与预声明类型同名在生成期报错。
- 内联函数字面量（闭包），可以赋值给变量再调用；`var f func(int) int` 先声明、再赋值闭包，用于递归闭包与按条件选择闭包。函数变量的零值是 nil，调用 nil 函数与 Go 一样 panic（`workflow_panic`）。

## 支持的表达式

- 字面量：字符串、整数、浮点、布尔、`nil`。
- 运算：`+ - * / %`、比较、`&&`、`||`、`!`、一元 `-`。整数按位宽溢出回绕，整数除法与 `%` 向零截断，整数除以 0 panic；浮点除以 0 得到 `+Inf`、`-Inf` 或 `NaN`，与 Go 相同。
- `==`、`!=` 与 `switch` 的比较结果与 Go 相同，见下文「比较」。
- 字段访问 `user.Name`、slice 索引 `xs[i]`（下标与切片边界可以是任意整数类型，负数或越界与 Go 一样 panic）、切片 `xs[a:b]`（`b` 可以超过长度、不超过容量，与 Go 相同）、map 读取 `m[k]` 与 `v, ok := m[k]`。key 不存在（含 nil map）时得到元素类型的零值：结构体得到各字段为零值的结构体，slice、map 得到 nil，之后可以 `append`、`range`、读取，例如按 key 分组的 `list := groups[k]; list = append(list, v); groups[k] = list`。嵌套读取 `m[a][b]` 在外层 key 不存在时同样得到零值。
- 复合字面量：`[]T{...}`、`map[string]T{...}`、`pkg.Type{Field: v}`、当前包 `Type{Field: v}`、具名 slice/map 类型 `Tags{"a"}`（`type Tags []string`），以及省略元素类型的 `[]Point{ {X: 1} }`、`map[string]Amounts{"x": {1, 2}}`。
- 内建函数：`len`、`cap`、`copy`（目标可以是 `b[2:]`、`o.Data`、`m[k]` 这类 slice 表达式）、`delete`、`append`（语句 `xs = append(xs, v...)`，包括 `xs = append(xs, ys...)`）。`append` 参数里的函数调用先执行，再读取 `xs`。
- `byte`、`rune` 与基础类型的别名（`type ID = int`）在任何类型位置都等同于所指的类型。
- `error` 可以作 slice 元素与 map 的值（`[]error`、`map[string]error`），元素可以是 nil。
- map 的值可以是 slice、map 或函数：`handlers := map[string]func(int) int{...}`、`handlers[k](v)`。
- `make`：`make(map[K]V)` 得到空 map；`make([]T, n)`、`make([]T, n, c)` 得到 n 个零值、容量为 c 的 slice，可以写在任意表达式位置。`cap`、超出长度的切片 `xs[:k]`（`k` 不超过 `c`）、`append` 复用剩余容量与共享底层数组都与 Go 相同；`n < 0` 或 `c < n` 与 Go 一样 panic。
- `time.Duration` 可以作 slice 元素与 map 的键、值：`for _, d := range []time.Duration{time.Second, time.Minute} { workflow.Sleep(ctx, d) }`。
- 类型转换：不改变数值表示的转换，`int` 与 `int64` 互转、`time.Duration(n)`（`n` 为整数）、具名基础类型与其底层类型互转（`string(status)`、`Status("paid")`、`float64(amount)`、`int(prio)`）。
- 取址实参：`&x`、`&x.F` 直接作为调用实参，用于 `Get(ctx, &out)`，也可以传给被调用的函数与函数字面量的指针形参（`func fill(o *Order)`、`fill(&order)`）：形参指向调用方的变量，`o.Total = 3`、`o.Ship.Fee++` 写回 `order`，形参存进字段、map 或闭包之后仍指向它。`&x` 指向基础类型、slice、map 变量时形参可以读（`*p`），给 `*p` 赋值在生成期报错。
- 返回地址：`&x`、`&x.F`（`x` 是局部变量或参数）与 `&T{...}` 可以直接写作 `return` 的结果，指向的类型是结构体，结果类型是 `*Output` 这类结构体指针：`return &out, nil`、`return &Output{...}, nil`、`return nil, err`。Workflow 函数、同包函数、共用函数与函数字面量都适用。
- 类型断言 `x.(T)`、`v, ok := x.(T)`、type switch，以及赋值、`return`、表达式语句里的 `x.(T).Field`（生成器先把断言赋给临时变量）。载荷里的嵌套数组与嵌套对象用 `x.([]any)`、`x.(map[string]any)` 与 `case []any`、`case map[string]any` 读取，结果与 Go 相同：动态类型不对时非 comma-ok 形式 panic（Workflow Task 以 `workflow_panic` 失败），comma-ok 形式得到 nil 与 `false`。保存在 `any` 变量或参数里的类型化 slice、map（`var x any = []Order{...}`）保留动态类型，`x.([]any)` 不成立、`x.([]Order)` 成立，与 Go 相同。差异见下文「与 Go 的差异」GD-4：类型化的 slice、map 存进 `map[string]any`、`[]any` 之后再取出来断言。

## 生成期拒绝的语法

以下写法返回带源码位置的诊断：

- 省略 init 或 condition 的 `for`（`for {}`、`for cond {}`）。
- 类型检查得不到类型的比较、`switch`、map 读取（包有编译错误或导入无法解析）：`类型检查没有得到 x 的类型`。生成器按类型决定这些写法是否改写，修正编译错误后重新生成。
- `go` 语句、`select`、原生 `chan`、`ch <- v`、`<-ch`，见下一节。
- `goto`、`fallthrough`。
- `range` 遍历 string、channel 或函数。
- 可变参数展开 `fn(xs...)`（桥调用里的 `opts...` 由生成器处理）。
- `&xs[i]` 等复杂取址表达式、`return` 之外的 `&T{...}`（包括作实参），先存入局部变量再传 `&local`；`new(T)`（`T` 为本包结构体）。
- 调用实参与 `return` 结果之外的 `&x`、`&x.F`，例如 `p := &a`、`Out{P: &a}`、`[]*T{&a}`：Workflow 程序没有指针别名，经 `p` 的读写不会作用到 `a`；直接使用值。
- `return` 里指向非结构体的指针（`int` 变量的 `&n`、`&[]int{1}`）、结果类型是非空接口时返回地址、返回命名结果变量的地址（先存进另一个局部变量再 `return &local, nil`）、包级变量的地址。
- 匿名参数的函数字面量、可变参数函数字面量 `func(xs ...int)`。
- Channel 的 `Receive` 目标是接口类型（`var v any; ch.Receive(ctx, &v)`）：Channel 传递的值不带 Go 类型，目标写成发送方的具体类型。
- Activity、Signal、子 Workflow Future 的 `Get` 目标是基础类型（含具名基础类型）、slice、元素是基础类型的 map 或指向非 struct 的指针（`var n int`、`var tags []string`、`map[string]int`、`*int`）：这些结果按对象解码，目标写成结构体或 `map[string]any`，单个值包进结构体字段。自带 JSON 编码的类型与具名接口可以直接作目标。
- 改变数值表示的类型转换：`float64(n)`（`n` 为整数）、`int(f)`（`f` 为浮点）、`string(n)`（`n` 为整数或 rune）、`[]byte(s)`、`int32(v)`。
- string 的下标 `s[i]` 与切片 `s[a:b]`、完整切片表达式 `xs[a:b:c]`。
- 移位与位运算 `<<`、`>>`、`&`、`|`、`^`、`&^`（常量运算除外）。
- 计算值上的字段访问与赋值：`xs[i].Field`、`f().Field`、`xs[i].Field = v`，先赋给局部变量。
- 表达式里的 `append`，例如 `ys := append(xs, v)`、`f(append(xs, v))`；只支持语句 `xs = append(xs, ...)`。
- 内建函数 `recover`、`min`、`max`、`clear`、`print`。
- 带标签、带初始化语句、tag 是 `any` 的 `switch`（`L: switch v := f(); x { ... }`）：把初始化语句移到 `switch` 之前。
- 条件表达式、闭包或带函数调用的操作数里的 `x.(T).Field`：先写 `v := x.(T)`，再用 `v.Field`。
- 读写包级变量、点导入。
- 名为 `Context` 的数据类型（任何包）：Workflow 程序把它当作 context，换一个类型名。
- 具名的函数类型（`type Step func() error`）作参数、返回值、容器元素或没有初始值的变量：直接写 `func() error`。`uintptr`、`complex64`、`complex128` 类型的变量：换成整数或浮点类型。
- 函数类型的位置上直接写 `nil`（实参、返回值、`append` 的元素、slice 元素赋值）：先声明 `var skip func() error`，再传 `skip`。Channel 的 `Receive` 接收到没有初始值的函数变量：声明时先给它一个函数。
- 运行时造不出的类型：值是 `time.Time`、Future 或 SDK 选项类型的 map（`map[string]time.Time`、`map[string]workflow.SignalFuture`），键是 `bool`、浮点或 `any` 的 map 字面量。值改用 `UnixMilli()` 的 `int64`、slice 或自己的结构体。
- 指向 slice、map、`time.Time` 或 `any` 的指针变量（`var p *[]int`），`new(time.Time)`；v1 里指向基础类型的指针变量（`var p *int`，v2 可以用）：改用值，或指向自己结构体的指针。
- `workflow.WaitGroup`、`workflow.Selector`、`workflow.SideEffectFuture` 作函数或闭包的参数、返回值，或放进 slice、map、指针：让闭包直接捕获外层的变量。`var wg workflow.WaitGroup` 之后再赋值也一样，写成 `wg := workflow.NewWaitGroup(ctx)`。
- 闭包捕获三段式 `for` 里被原地修改的结构体循环变量（`for p := (Page{}); ...; p.N++ { fs = append(fs, func() int { return p.N }) }`）：在循环体开头复制一份 `current := p`，闭包里用 `current`。就地调用的闭包与 `SideEffect` 的闭包、整数等基础类型的循环变量、`range` 的变量可以直接捕获。
- 不能跨 Workflow 边界的数据类型，见下一节。

生成的最后一步核对程序里的变量、符号与类型，运行时解析不了的在生成期报 `file:line`。

## 数据类型

Workflow 代码接触到的每个数据类型都登记进 Program 的类型表（产物里的 `program.types`），嵌套深度不限：入口签名、局部变量、复合字面量（包括只出现在 `ExecuteChildWorkflow`、`ExecuteActivity`、`ContinueAsNew` 实参或 Query 结果里的字面量）、闭包与被调用函数的参数和结果、Signal 与 Activity 结果的接收变量、Update Handler 的参数和结果，以及从这些类型经字段、指针、slice、map 元素和具名类型的底层类型能到达的全部类型。

- 当前包与其他非 SDK 包（契约包、DTO 包）声明的 struct、具名基础类型、具名 slice / map 都可以用；定长数组见下文「数据类型」。具名基础类型（`type Status string`、`type Priority int`）与具名 slice / map（`type Tags []string`、`type Stock map[string]int`）在 Program 里按底层类型表示：Workflow 输入、Update 参数、Signal、Activity 与子 Workflow 结果解进结构体后，具名字段与常量、字面量的 `==`、`!=`、`switch`、有序比较与算术，以及 `range`、`append`、下标、map 读写、`var t Tags` 的零值与这些类型上的方法，都与 Go 相同。
- 递归与互相递归的类型可以用，递归要经过指针、slice 或 map，与 Go 相同：

```go
type Node struct {
    Name     string           `json:"name"`
    Children []Node           `json:"children"`
    Parent   *Node            `json:"parent"`
    Index    map[string]*Node `json:"index"`
}
```

- 字段类型 `any` 可以持有任意值，其中的 struct 值按它自己的类型编码。
- 同一源码两次生成的类型表逐字节相同，产物内容版本不变。

以下类型在生成期报错，诊断带 `file:line` 与类型内的路径（`[]` 是元素，`[key]` 是 map 键）：

| 类型 | 诊断（节选） |
| --- | --- |
| channel | `ChildInput.Items[].Meta (chan int): channels cannot cross workflow boundaries` |
| 函数 | `functions cannot cross workflow boundaries` |
| 匿名的有方法的接口 | `interfaces with methods cannot cross workflow boundaries` |
| 匿名 struct 类型 | `anonymous struct types are not supported; declare a named type` |
| 嵌入字段（`type In struct { Common; Amount int }`） | `embedded field Common is outside json/plain-v1`，改写成具名字段 |
| 未导出字段 | `unexported field x is outside json/plain-v1` |
| 泛型类型实例化（`Pair[int]`） | `generic type instantiations are not supported; declare a non-generic type` |
| 非字符串底层的 map 键 | `json/plain-v1 map keys must be string` |
| `json.Number` | `json.Number is a JSON number held as a string`，声明成 `int64`、`float64` 或 `string` |
| `complex64`、`uintptr` 等 | `type ... is outside json/plain-v1` |

## 不透明值与内置数值类型

实现了 `MarshalJSON`、`UnmarshalJSON`、`MarshalText` 或 `UnmarshalText` 的具名类型（`*big.Int`、decimal、自定义 ID 与枚举、`json.RawMessage` 式的类型）以及具名的有方法的接口（方法参数不带 `Context`）在 Workflow 里是**不透明值**：它以 JSON 原文经过 Workflow，全部数字原样保留，由 Activity 与 Client 一侧按 Go 类型解码。`time.Time`、`error`、SDK 的接口与 `any` 按各自的规则处理。嵌入字段提升来的编码方法同样算数：`type Date struct{ time.Time }` 是不透明类型。

```go
type Order struct {
    Amount *big.Int        `json:"amount"`
    Price  decimal.Decimal `json:"price"`
    Method PaymentMethod   `json:"method"` // 有方法的接口
}
```

可以做的事：赋值；放进结构体字段、slice、map 值与 `any`；作为实参传给函数；传给 Activity、子 Workflow、Continue-As-New、Signal、Update、Query；经 `SideEffect`、`MutableSideEffect`、Channel 与应用错误 details 传递；与 `nil` 比较。

生成期按 `file:line` 拒绝，改在 Activity 里做：

- 读字段、调用方法（下表的内置数值类型与[声明过的类型](#调用自己类型的方法)除外）、类型断言回它自己；
- 复合字面量、常量、类型转换、两个值之间的比较；
- 作 map 键；
- 在 Workflow 里建出 `error` 类型的值（见下文）。

### 整个作为输入与结果

Workflow 与 Activity 的输入、结果在线上是 JSON 对象。自带 `MarshalJSON` / `UnmarshalJSON` 的类型与具名接口可以整个作为 `@Activity` 与 `RegisterActivity` 的结果、Workflow 的输入与结果、子 Workflow 的结果与 Continue-As-New 的输入；接口由接收方用 `JSONUnmarshalers` 解码。写出的值要是 JSON 对象，`null` 与 nil 指针结果相同。写出其他值时：

| 位置 | 表现 |
| --- | --- |
| Activity 结果 | Activity 以不可重试的 `ActivityOutputNotObject` 失败 |
| Workflow 结果 | Run 失败，错误写明类型 |
| 子 Workflow、Continue-As-New、Activity 的输入 | Workflow Task 失败，错误写明目标 |
| Client 启动输入 | Client 返回错误，不发送 |

`*big.Int`、`decimal.Decimal`、`time.Time` 与只有 `MarshalText` 的类型写不出 JSON 对象，作结果时生成期报错（`RegisterActivity` 在登记时报错），包进结构体字段使用。

### error 类型的值

`error` 在 Workflow 里不是数据。结构体 `error` 类型的字面量、变量（`var e MyErr`、`var p *MyErr`）与非空 `make` 生成期按 `file:line` 报错：在 Activity 里返回它，Workflow 里用 `workflow.NewApplicationError`。这个类型同时出现在某个结构体字段里时，它登记在类型表里，这些写法照常可用。自带编码的 `error` 类型的字面量一律报错。

没有赋值的值按下面的规则编码：

| 位置 | 结果 |
| --- | --- |
| `decimal.Decimal`、`big.Int` | 声明的零值 `"0"`、`0` |
| nil 指针 | `null` |
| slice 或 map 里的 nil 接口 | `null` |
| 其他类型的结构体字段 | 省略该字段 |
| 其他类型的 slice、map 元素，以及直接发送到 Channel、作 `SideEffect` 结果的值 | 运行时报错，错误写明位置（`never set`）：先赋值，或放进结构体字段 |

### decimal 与 big.Int 的运算

`github.com/shopspring/decimal.Decimal` 与 `math/big.Int` 有一组可以在 Workflow 里直接调用的运算：

| 类型 | 方法 | 函数与变量 |
| --- | --- | --- |
| `decimal.Decimal` | `Add` `Sub` `Mul` `Neg` `Cmp` `Compare` `Equal` `GreaterThan` `GreaterThanOrEqual` `LessThan` `LessThanOrEqual` `Sign` `IsZero` `IsPositive` `IsNegative` `String` | `NewFromInt` `NewFromString` `RequireFromString` `Zero` |
| `big.Int` | `Add` `Sub` `Mul` `Neg` `Cmp` `Sign` `String` | `NewInt` |

`big.Int` 的 `Add`、`Sub`、`Mul`、`Neg` 会改接收者，接收者写成 `new(big.Int)`：`sum = new(big.Int).Add(sum, x)`。清单之外的方法与函数（`Div`、`NewFromFloat`）生成期报错，放进 Activity。

单个数值最多 10,000 位有效数字，指数在 ±10,000 以内。超出上限与 nil 操作数让 Workflow Task 以 `workflow_panic` 失败：Run 保持 `running`，修正代码后继续。

写法不对的值（例如 `"abc"` 当作 decimal、`"12"` 当作 big.Int）在解码时就报错，不论 Workflow 是否对它做运算：Activity、子 Workflow、外部 Update 的结果与 `ApplicationErrorDetail` 成为返回的 `err`，目标变量保持原值；Workflow 输入与 Signal 让 Run 失败；Update 参数让这个 Update 以 `DataConversionError` 失败。位数与指数上限不在解码时核对，超限的值可以原样传递。

用到不透明值的 Workflow 生成 `wlang/program/v3` Program，要求 Worker 声明能力 `wlang-program-schema:wlang/program/v3`；其余 Workflow 仍是 v2。发布顺序见[升级](/operations/upgrades)。

## 调用自己类型的方法

自带 JSON 或文本编码的业务类型（金额、币种对、自定义 ID）缺省是不透明值。把它**声明**出来之后，Workflow 可以直接调用列出的方法与函数；它们是你写的 Go 代码，在执行 Workflow 的进程里运行。没有自带编码的结构体不需要声明：Workflow 本来就能读它的字段、调用它的方法。

### 1. 声明包

在 Server 的仓库里建一个只放声明的包，用 `@WorkflowType` 标注类型别名（或这个包里定义的类型）：

```go
package workflowtypes

import "example.com/shop/money"

// @WorkflowType(methods="Add,Sub,Equal", funcs="FromCents")
type Amount = money.Amount
```

`go tool tenuto-workflow-gen generate ./workflowtypes` 为它写出 `wl_gen.go`，里面只有一个函数：

```go
func Types() []workflowtype.Type {
	return []workflowtype.Type{
		workflowtype.New[Amount](
			workflowtype.Methods{"Add": Amount.Add, "Equal": Amount.Equal, "Sub": Amount.Sub},
			workflowtype.Funcs{"FromCents": money.FromCents},
		),
	}
}
```

同一个包不能同时有 `@Workflow` 或 `@Activity`。

### 2. Server 与 Worker 登记

```go
err := app.Run(ctx, cfg, app.WithTypes(workflowtypes.Types()...))
```

自己运行的 Workflow Worker 用 `worker.Options{WorkflowTypes: workflowtypes.Types()}` 登记同一组声明。

### 3. 生成 Workflow

```bash
go tool tenuto-workflow-gen generate -types ../server/workflowtypes ./flows
```

`-types` 指向声明包目录，可以重复。生成器在声明包自己的模块里编译并运行 `Types()`，取得类型与签名；业务模块里同名类型的方法签名与它不一致时生成失败，并列出两边的签名。

```go
func Checkout(ctx workflow.Context, in CheckoutInput) (CheckoutResult, error) {
	total := in.Price.Add(money.FromCents(30))
	...
}
```

### 规则

| 项目 | 要求 |
| --- | --- |
| 类型 | 导出、非泛型、非接口的具名类型，有自己的编码与解码方法（`MarshalJSON`/`UnmarshalJSON` 或 Text 一对），零值能编码再解回。`time.Time`、`decimal.Decimal`、`big.Int` 是内置的，不用声明 |
| 方法与函数 | 方法是值接收者；不能是可变参数，至少有一个结果 |
| 参数与结果 | `bool`、`string`、整数及以它们为底层的具名类型，声明过的类型与它的指针，`decimal.Decimal`、`*big.Int`，最后一个 `error`。浮点数不支持 |
| 没列出的方法 | 生成时报错，列出可用的名字。同一模块里没列出的**普通函数**照旧按[其他包的函数](#其他包的函数)翻译 |

进入 Workflow 的每一份这种类型的 JSON 都先用类型自己的解码方法核对：Activity 结果不合格时 `Get` 返回错误，Workflow 输入不合格时 Run 失败。

方法和函数的结果必须只由参数决定：Workflow 会重放，读时钟、读全局变量、发请求的方法要放在 Activity 里。下面几点由声明方负责：

- 声明的类型没有内置数值类型那样的位数上限。包装 decimal 的类型在自己的解码里限制长度和指数，否则 `1e30000000` 这样的输入会长时间占住 Worker。
- 方法不能改接收者里共享的 slice、map 或指针指向的数据：同一个值可能原样传给下一次调用，改动会在重放时表现不同。
- 指针参数指向副本：函数经指针做的修改不会回到 Workflow 的变量，改过的值要作为结果返回。
- 修改已发布方法的计算结果，等同于修改已在运行的 Workflow 的代码。改变签名时新生成的 Program 要求新的声明，先升级全部 Server 与 Worker 再发布。
- 经 `SideEffect` 的值和 Activity 结果一样经过 JSON。
- 声明包与它引用的代码要能编译到浏览器（`GOOS=js`），Console 的 Trace 用[自己编译的 `replay.wasm`](/console/#自己编译-replay-wasm)执行它们；里面的内容对打开 Console 的人可见，不放密钥。

Program 记录用到的类型与签名，执行它的进程缺少任何一个时：注册被拒绝，任务留给登记齐全的 Worker，Query 与重放报出缺少的签名。没有登记时，已有这种 Workflow 产物的 Server 启动失败。

## 并发用 SDK 原语

Workflow 协程由解释器按 History 协作式调度。原生并发语法在生成期报错，并给出对应的 SDK 写法：

| 原生语法 | Workflow 写法 |
| --- | --- |
| `go func() { ... }()` | `workflow.Go(ctx, func(ctx workflow.Context) { ... })` |
| `sync.WaitGroup` | `workflow.NewWaitGroup(ctx)` |
| `make(chan T)` / `<-ch` / `ch <- v` | `workflow.NewChannel(ctx)`、`ch.Receive`、`ch.Send` |
| `select` | `workflow.NewSelector(ctx)` |
| `time.Sleep` / `time.After` | `workflow.Sleep` |

见 [并发、Channel 与 Selector](/develop/concurrency)。

## SDK 调用的形态约束

生成器对 SDK 调用做额外检查：

| 调用 | 约束 |
| --- | --- |
| `workflow.ExecuteActivity` | 第二个参数是 Activity 函数的符号（`Charge`、`activities.Charge`），`@Activity` 方法写它的 `type` 字符串；返回的 Future 可以立即 `Get`、存进变量或切片、交给 `Selector.AddFuture`，也可以丢弃 |
| `workflow.Go`、`WaitGroup.Go` | 参数是内联闭包 `func(ctx workflow.Context) { ... }`，传包级函数名在运行期被拒绝 |
| `workflow.SideEffect`、`MutableSideEffect` | 闭包参数是内联闭包或保存闭包的局部变量 |
| `workflow.SetUpdateHandler` | Handler 是内联函数，第一个参数是 `workflow.Context`，业务参数个数固定（不支持 `...T`），返回 `error` 或 `(Result, error)` |
| `workflow.AllHandlersFinished` | 用在主流程里；写在 Update Handler 的闭包里报错，因为它在那里恒为 `false` |
| `workflow.SetQueryHandler` | Query 名非空；Handler 是内联的 `func(ctx workflow.Context, input map[string]any) map[string]any` |
| `Selector.AddFuture` 系列 | 第二个参数是对应原语返回的 Future 变量或其内联调用；Future 的种类由 Go 类型检查保证与方法匹配 |
| `workflow.IsApplicationError` | 作为完整 `if` 条件（可带 `!`）或先赋值给变量；`else if`、`if init;`、`&&` / `||` 组合、`for` / `switch` 条件位置报错 |
| 桥 `CallX` | 只能是 `out, err :=`、`out, err =`、`return` 的完整右值 |

## 数据类型

- Workflow 输入输出、Activity 输入输出使用带 `json` tag 的结构体。Go `int` 在 WLang 里归一化为 `int64`。
- 结构体是值：赋值、传参、存入 slice / map / 其他结构体时复制，与 Go 相同。slice 与 map 是引用：`ys := xs` 后的元素写入互相可见，`append` 在容量足够时复用底层数组。
- 定长数组（`[N]T`、`[...]T{...}`、底层是数组的具名类型、数组字段）在生成期报错（`file:line`）：Go 的数组赋值与传参是复制，Workflow 程序里只有引用语义的 slice，翻译后会共享元素；改用 slice `[]T`。
- `var xs []T`、`var m map[K]V` 是 nil，作为输出编码为 JSON `null`；`[]T{}` 编码为 `[]`。`xs = nil`、`return nil`、实参或字段写 `nil` 同样得到 nil，之后可以 `append`、`range`。写 nil map 让 Workflow Task 失败（Go 里是 panic）。
- 值是 slice 或 map 的 map（`map[string][]T`、`map[string][]any`、`map[string]map[string]int`）可以用，key 是字符串。
- `map[string]any` 可以作为输入输出和 `Get` 的目标，按字段分支直接写 `d["approved"] == true`、`switch d["action"] { ... }`，结果与 Go 相同（见「比较」）。
- Side Effect 和 Marker 的值经过 JSON 持久化，超过 2^53 的整数用 `*big.Int` 等不透明类型或字符串表示。

## 比较

`==`、`!=` 与 `switch` 按 Go 的规则比较。生成器按 Go 类型信息把 WLang 运算结果与 Go 不同的比较改写成 `workflow` 包的调用，Workflow 代码直接写运算符：

| 写法 | 改写成 | 结果 |
| --- | --- | --- |
| 一侧是 `any`（`d["action"] == "cancel"`、`input["n"] != 3`、`a == b`） | `workflow.Equal(a, b)` | 动态类型与值都相等时为 `true`；动态类型相同但不可比较（slice、map、含它们的结构体）时与 Go 一样 panic |
| `switch` 的 tag 或某个 `case` 是 `any` | tag 求值一次，每个 `case` 用 `workflow.Equal` 比较 | 命中的 `case` 与 Go 相同，`case nil` 匹配 nil 接口 |
| slice 或 map 与 `nil` 比较（`xs == nil`、`m != nil`） | `workflow.IsNil(x)` | 判断是否为 nil 值 |
| 两侧都是指向 struct 的指针（`p == q`，都不是 `nil` 字面量） | `workflow.SamePointer(p, q)` | 指向同一个对象时为 `true`；内容相同的两个对象不相等。其他指针按内容比较，见「与 Go 的差异」 |

- 常量按 Go 的默认类型参与比较：`d["n"] == 3` 比较的是 `int`。
- 两个 `error` 用 `==`、`switch` 比较时按身份：同一个 error 相等，内容相同的两个 error 不相等。判断错误种类用 `workflow.IsApplicationError`、`workflow.IsCanceledError`。
- 载荷解进结构体时，键与字段的对应规则与 `encoding/json` 相同：先找名字完全相同的字段，再忽略大小写匹配；多个键对应同一字段时按出现顺序依次写入。
- `[]byte`、`[]uint8` 与元素底层是 `uint8` 的具名 slice 和 `encoding/json` 一致：编码成 base64 字符串（nil 为 `null`，空 slice 为 `""`），解码接受 base64 字符串与数字数组。
- 载荷解进结构体时，`any` 字段、`map[string]any` 字段、`[]any` 字段里的 JSON 数字与 Go 的 `encoding/json` 一样是 `float64`：`{"V": 1}` 里 `in.V == 1` 是 `false`，`in.V == 1.0` 是 `true`，`in.V.(float64)` 成立，再编码成 JSON 仍是 `1`。
- 载荷本身是 `map[string]any`（Workflow 输入、Signal、Update 参数、Query 输入，以及 `Get` 进 `map[string]any` 的 Activity 结果与子 Workflow 结果；后三者要求同名载荷的各处 `Get` 都进 `map[string]any`，见下文）时，其中各层的数字与 Go 的 `encoding/json` 一样是 `float64`：`{"amount": 3}` 里 `d["amount"].(float64)` 成立，`d["amount"] == 3` 是 `false`，`d["amount"] == 3.0` 是 `true`，再编码成 JSON 仍是 `3`。
- 存储与 HTTP 两侧保留整数的精确值；交给 Workflow 代码时按 `float64` 表示，超过 2^53 的整数（如 `9007199254740993`）在 `map[string]any` 与 `any` 里丢失精度，Go 解码进 `map[string]any` 时同样如此。需要精确的大整数时声明结构体字段 `int64`、`*big.Int`（见「不透明值与内置数值类型」）或用字符串传递。
- nil slice 与空 slice 可以区分：`var xs []T`、载荷里省略或为 `null` 的字段是 nil；`[]T{}`、`make([]T, 0)`、载荷里的 `[]` 不是 nil。map 同理。只关心有没有元素时写 `len(xs) == 0`。
- 载荷里为 `null` 的 slice、map 字段（Go 的 `encoding/json` 把 nil slice、nil map 编码成 `null`）与 Go 一样是 nil：`len` 为 0、`range` 不执行、读 map 得到元素零值。Workflow 输入、Update 参数按声明类型解码；Activity 结果与子 Workflow 结果按 Program 里 `Get` 的目标类型解码。Worker 在 `Get` 时不知道 out 的类型（解进结构体的转换在 WLang 内部完成），只能在结果进入解释器时按 Program 里全部 `Get` 的目标类型决定，所以同一个 Signal 名、Activity type 或子 Workflow Type 的载荷在几处 `Get` 进不同的类型（例如一处结构体、一处 `map[string]any`），或有一处目标类型无法静态确定时，载荷原样交给解释器：解进结构体时 `int64` 字段（例如雪花 ID）保持精确，键的匹配规则不变；与 Go 不同的是，`null` 集合字段在 `len`、`range` 之前先判断 `out.Tags != nil`，结构体 `any` 字段与 `map[string]any` 里的整数是 `int64`（`d["n"].(float64)` 不成立）。

### 与 Go 的差异

以下写法的结果与 Go 不同，生成期不报错。业务代码避开它们即可。每一行有编号，`internal/bizprobe` 的差异台账为每一行保留断言（解释器结果等于本表、不等于 Go），表与台账由测试逐行对账：

| 编号 | 写法 | Go | 解释器 | 改写 |
| --- | --- | --- | --- | --- |
| GD-1 | `var x any = int64(3)`、来自 `int64` 字段的 `any`，与 `3` 或装着 `int` 的 `any` 比较 | `false`（动态类型不同） | `true`（`int` 与 `int64` 是同一个类型） | 先断言 `n, ok := x.(int64)` 再比较 |
| GD-2 | 具名基础类型（包括 `time.Duration`）放进 `any`：`var x any = Status("a")` | `x == "a"` 为 `false`，`x.(string)` 不成立；`var y any = "a"` 时 `y.(Status)` 不成立 | `x == "a"` 为 `true`，`x.(string)` 与 `x.(Status)` 都成立；反过来 `y == Status("a")` 为 `true`、`y.(Status)` 成立 | 先断言成具名类型再比较 |
| GD-3 | 具名 slice / map 放进 `any`：`var x any = Tags{"a"}` | `x.([]string)` 不成立；`var y any = []string{"a"}` 时 `y.(Tags)` 不成立 | `x.([]string)` 与 `x.(Tags)` 都成立；反过来 `y.(Tags)` 成立 | 断言成具名类型 |
| GD-4 | 类型化的 slice、map 存进 `map[string]any`、`[]any` 后取出：`m := map[string]any{"items": []Order{...}}; m["items"].([]Order)`（也包括 `[]string`、`map[string]int`、`map[string]Order`） | 断言回它自己的类型成立，type switch 命中它自己的 `case`；断言成 `[]any`、`map[string]any` 不成立 | 断言回它自己的类型不成立（非 comma-ok 形式 panic，`workflow_panic`，Run Blocked），type switch 不命中它自己的 `case`；容器里只保留元素值，断言成 `[]any`、`map[string]any` 的结果取决于值：元素是结构体的 slice、map 与 nil 的 `map[string]int` 成立（`case []any`、`case map[string]any` 同样命中），元素是基础类型的非 nil slice、map 不成立 | 不经 `any` 容器传递：存进具体类型的变量、结构体字段或 `map[string][]Order`。结构体与指向结构体的指针放进容器后可以断言回自己的类型 |
| GD-5 | 指向基础类型、具名基础类型、slice、map 的指针相互比较（`*int`、`*Status`、`*[]T`，以及从 `map[string]*int` 取出的值） | 按地址 | 按指向的内容：内容相同的两个对象相等 | 改用值字段，或改用指向 struct 的指针（解引用这类指针见 GD-7） |
| GD-6 | 指针放进 `any` 后比较，或比较含指针字段的结构体 | 按地址 | 按指向的内容；`any` 里的指针指向含 slice、map 字段的结构体时 panic（`workflow_panic`，Run Blocked） | 直接比较指向 struct 的指针 `p == q` |
| GD-7 | 解引用指向基础类型的指针：`*p`（`p` 来自载荷、结构体字段或 map 的值，例如字段 `Count *int`） | 得到指向的值 | `[E_TYPE] ptr.deref expects pointer`，Workflow Task 以 `workflow_panic` 失败，Run Blocked | 改用值字段；需要区分「未设置」时用指向 struct 的指针，或另加一个 `bool` 字段 |
| GD-8 | 指向基础类型的指针放进 `any`：`var x any = in.Count`（`Count *int`） | `x.(*int)` 成立，`x == 3`、`x.(int)` 不成立，type switch 命中 `case *int` | 按指向的值处理：`x == 3`、`x.(int)`、`x.(int64)` 成立，type switch 命中 `case int`；存进 `map[string]any`、`[]any` 后 `x.(*int)` 不成立 | 不把这类指针放进 `any` |

下面几种写法的结果同样与 Go 不同，生成期不报错：

| 写法 | Go | 解释器 | 级别 | 改写 |
| --- | --- | --- | --- | --- |
| nil 指针存进 `[]any`、`map[string]any` 后取出做 type switch：`var p *Line; m["a"] = p` | 命中 `case *Line` | 命中 `case nil` | v1 | 存进容器之前判断 `p == nil`，或改用 v2 |

## 执行预算

执行步数按 Workflow Task 计：每个 Workflow Task 开始时清零，重放时每个已完成的 Workflow Task 重新计数，同一个 Workflow Task 在 live 与重放时于同一条语句触顶。长期运行的 Run 只要每个 Workflow Task 的计算有界，就不会因为累计步数失败。其余上限针对单个值或单条协程：

| 预算 | 上限 |
| --- | --- |
| 执行步数（一个 Workflow Task 执行的语句，循环每轮执行的语句都计入；生成器给每个循环体插入一条语句，循环每轮至少计一步） | 1,000,000 |
| 调用深度（主流程、每个 `workflow.Go` 协程、每个 Update Handler 分别计） | 128 |
| 数组长度 | 100,000 |
| map / 对象 key 数 | 100,000 |
| 单个字符串 | 16 MiB（16,777,216 字节） |

同时存在的协程（`workflow.Go` 协程、执行中的 Update Handler）没有固定上限，每条协程挂起时占用的调用深度只计在它自己身上。协程越多，每个 Workflow Task 的开销越大：有协程取得进展时，所有等待中的 `workflow.Await` 条件重新求值，计入执行步数。

超出任一预算时解释器返回 `E_BUDGET` 错误，Workflow 代码不能捕获它。与 Go 运行时 panic 一样，Workflow Task 以 `workflow_panic` 失败（`WorkflowTaskFailed` 的 reason 以 `[E_BUDGET]` 开头，带超出的预算与 Program 位置），Run 保持 Running、显示 Blocked 并按退避重试，对标 Temporal Go SDK 的 deadlock detector 把单个 Workflow Task 运行过久按 panic 处理。同一段代码在重放时于同一位置触顶；修复代码（把计算拆到多个 Workflow Task 或放进 Activity）发布后，Run 从失败处继续。

大小上限在分配之前检查：

- 字符串 `+` / `+=` 按两边长度相加；`strings.Repeat`、`Replace`、`ReplaceAll`、`Join`、`Split`、`Fields`、`fmt.Sprintf`、`Sprint`、`Sprintln`、`Errorf`、`strconv.FormatFloat` 由参数算出结果大小或上界，超出时不调用函数。例如 `strings.Repeat("x", 1<<34)` 立即失败，不会分配 16 GiB。
- `m[k] = v` 新增 key 时检查 key 数；`append` 检查数组长度。
- 其余标准库与 Workflow API 函数在返回后检查结果最外层的字符串长度、数组长度与 key 数；`strings.ToUpper` 这类结果至多是参数几倍的函数走这条路径。

上限针对单个值，不限制所有值合计占用的内存；值的个数受执行步数、数组长度与 key 数约束。

Workflow Task 另有超时，Worker 默认 10 秒（`worker.DefaultWorkflowTaskTimeout`）。长循环在循环内等待 Activity、Timer 或 Signal，让执行跨越多个 Workflow Task，每个 Workflow Task 的步数分别计算；History 增长到上限前使用 [Continue-As-New](/develop/continue-as-new)。
