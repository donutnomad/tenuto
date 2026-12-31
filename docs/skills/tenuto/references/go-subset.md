# Workflow 可用的 Go 语法

只约束带 `@Workflow` 注解的函数体（含其中的闭包与 Handler）。Activity 是原生 Go，没有这些限制。

两层边界：生成器（`compiler/sdkgen/lower.go` 的诊断与改写 + 翻译器 go2wlang）接受哪些语法；解释器在运行期能解析哪些符号。第一层在生成期报 `file:line`，第二层在运行期让 Workflow Task 失败。

## 语义级别（`-lang`）

生成器按 `-lang=v1|v2` 选择 Program 的语义级别，缺省 `v1`。两个级别对同一份 Go 源码给出不同的值语义：

| 项 | v1（冻结） | v2 |
| --- | --- | --- |
| `any` 容器里的 `int` 与 `int64`、具名类型与底层类型 | 不区分 | 区分，与 Go 一致 |
| 类型化 slice / map 经 `any` 容器后断言 | 断言不回自己的类型 | 与 Go 一致 |
| `any` 与 nil 比较、指针比较 | 生成器改写为 `workflow.Equal`/`IsNil`/`SamePointer`/`TypeAssert*` | 直接翻译，由解释器按 Go 语义执行 |
| 带 init 的 `switch`、具名类型 | 生成器套 `if true`、擦除具名类型 | 不改写，descriptor 保留全部被引用的具名类型 |
| `map[string]int` 与 `map[Status]int` 的 descriptor ID | 相同（保持，避免改变已部署 Program 的指纹） | 不同（ID 包含 key 类型） |
| 生成期拒绝 | 下文各节的完整名单 | 产品规则（标准库清单、函数形态、SDK 调用形态、数据类型）与 wlang 能力表标为拒绝的项（如定长数组 `[N]T`） |

v2 下「比较」一节的改写与「与 Go 的差异」的编号项（GD-1～GD-8）为空：这些差异是 v1 的行为，v1 冻结保留。下文的拒绝名单、比较改写与差异表按 v1 书写；v2 Program 的 Go 签名里 `int` 就是 `int`（v1 映射为 `int64`）。

v2 的 slice 与 map 在 nil 上与 Go 一致：`xs == nil`、`nil == xs`、`m == nil` 按 Go 判定（`[]int{}`、`make([]int, 0)` 不等于 nil）；赋值、变量声明、`return`、实参、复合字面量元素与字段（含按位置的 struct 字面量 `Pair{nil, 2}`）、括号包裹的 `(nil)` 里的 `nil` 得到目标类型的 nil slice / nil map：`len` 为 0、可以 `append`、读 nil map 得到零值。nil 经 `any` 容器保持类型：装着 nil slice 的 `any` 不等于 nil。v1 保持原行为（该写法在 v1 下多数在运行期报 `[E_TYPE]`）。

`-lang=v2` 生成的 Program 要求执行它的 Worker 声明 `wflang-semantics:v2` 能力（当前版本的 Worker 默认声明）；v1 Program 不增加这条要求，滚动升级期间旧 Worker 继续领取 v1 任务。

## 运行期可用的符号

- `sdk/workflow` 包的函数与类型。
- 本 Program 引用的 Activity 符号（`@Activity` 实现函数、remote 标记函数）。
- Workflow 文件及契约包里的 struct 类型。
- `time.Time` 值（来自 `workflow.Now(ctx)`）的方法：`Add(d)`、`Sub(t)`、`Before(t)`、`After(t)`、`Equal(t)`、`Unix()`、`UnixMilli()`、`Format(layout)`（按 UTC 格式化）、`String()`。其他 `time.Time` 方法与 `time.Duration` 的方法（`d.Seconds()` 等，`time.Duration` 在 Workflow 里是 int64 纳秒）在生成期报 `file:line`。

生成期折叠成字面量的写法：

- `time` 常量：`time.Nanosecond` … `time.Hour`，布局常量 `time.RFC3339`、`time.RFC3339Nano`、`time.DateTime`、`time.DateOnly`、`time.TimeOnly`、`time.Kitchen` 等。
- `time.Duration` 类型与整数运算：`30 * time.Second`、`time.Duration(n) * time.Minute`。`time.Duration` 在 WLang 里是 `int64` 纳秒。
- 常量：包级与函数内的 `const`（含 `iota`、同包其他文件的常量）、常量运算，按 Go 推定的类型折叠（`var x int32 = 5` 得到 `int32`）。取 SDK 常量的常量（`const notFound = workflow.ErrorTypeExternalWorkflowNotFound`）同样折叠。只给源码不给包目录的生成（`sdkgen.GenerateFromSource` 不设 `Dir`）里，类型是其他包具名类型、值又不是直接取 SDK 常量的常量（`const p workflow.ParentClosePolicy = "abandon"`）在生成期报 `file:line`，改成直接写 SDK 常量。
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

## 标准库函数

可调用的标准库函数（结果与原生 Go 相同，wlang 的差分测试逐个验证）：

| 包 | 函数 |
| --- | --- |
| `strings` | `Contains` `Count` `EqualFold` `Fields` `HasPrefix` `HasSuffix` `Index` `Join` `LastIndex` `Repeat` `Replace` `ReplaceAll` `Split` `ToLower` `ToUpper` `Trim` `TrimLeft` `TrimPrefix` `TrimRight` `TrimSpace` `TrimSuffix` |
| `strconv` | `Atoi` `FormatBool` `FormatFloat` `FormatInt` `Itoa` `ParseBool` `ParseFloat` `ParseInt` |
| `fmt` | `Sprintf` `Sprint` `Sprintln` `Errorf` |
| `math` | `Abs` `Ceil` `Floor` `Inf` `IsInf` `IsNaN` `Max` `Min` `Mod` `NaN` `Round` `Sqrt` `Trunc`；常量 `math.MaxInt64`、`math.Pi` 等生成期折叠 |

- 任意 import 别名都可以（`import str "strings"`）。多返回值与 Go 相同，`strconv.Atoi("x")` 的错误文本是 `strconv.Atoi: parsing "x": invalid syntax`；`fmt.Errorf("...: %w", err)` 可作为 Workflow 的失败返回。
- `fmt` 规则：格式串是常量；动词 `%v %d %b %o %x %X %s %t %e %E %f %F %g %G`，`Errorf` 另有 `%w`；标志 `+ - 空格 0`，`#` 只配 `%x %X %o %b`；宽度精度写数字。操作数只能是布尔、整数、浮点、字符串（含无方法的具名类型）与 `error`。`%T`、`%q`、`%*d`、`%[n]d`、动词与操作数不匹配、个数不一致、带方法的类型（`time.Duration`、实现 `String()` 的类型）、struct、slice、map、`any` 都在生成期报错。
- 清单外：`strconv.Quote` 与 `%q`（转义依赖 Go 版本的 Unicode 表）、`math.Pow` 等非精确舍入函数（arm64 上可能编译成 FMA），以及 `sort`、`errors`、`bytes`、`strings.Builder`、`strings.Title` 等，全部生成期报 `file:line` 并列出可调用的函数。
- 行为由构建 Worker 的 Go 工具链决定。`ToUpper`/`ToLower`/`EqualFold` 依赖 Unicode 表：只有新 Unicode 版本新增的大小写字符会在升级 Go 后变化；分支依赖这类数据时按版本控制处理 Go 升级。

## 同包函数

Workflow 函数可以调用同包普通函数和方法（值接收者与结构体的指针接收者，任意文件），被调用的函数再调用的也一起翻译进程序。

- 支持：多返回值、命名返回值、`defer`、递归与互相调用（调用深度上限 128）、`workflow.Context` 参数（在函数里调度 Activity、timer、子 Workflow，调用桥 `CallX`）、标准库清单、包级常量。
- 结构体参数是副本（值语义），slice / map 共享。参数（含 Workflow 入口参数）可以赋值。函数只看见自己的参数、局部变量、常量和可调用的函数。
- 生成期拒绝（`file:line`）：泛型函数、可变参数函数、提升方法、经本包接口调用的方法、读写包级变量、把同包函数或方法当值（`f := helper`，改写成闭包；`workflow.ExecuteActivity` 的 Activity 参数除外）。
- 同包函数的函数体在产物里：只改它也改变 Workflow 内容版本。
- 生成器对这些函数做与 Workflow 函数相同的检查和改写；直接调用 `@Activity` 实现会报错。直接调用 `@Workflow` 函数也会报错，用 `ExecuteXxxChild`。

## 其他包的函数

同一 Go 模块里其他包的普通函数和方法可以调用（可继续调用别的函数与方法，包括所在包未导出的），函数体进入调用它的每个 Workflow 的产物：改它，这些 Workflow 的内容版本都改变。用法是把共用流程写成普通包的函数，步骤用函数参数传入（桥 `FuncX` 或闭包）；跟着类型走的状态转换写成方法。

方法（本包与其他包相同）：

- 指针接收者 `func (r *Record) Released(tx string) { r.State, r.TxHash = "released", tx }`：调用 `rec.Released(tx)` 直接改动 `rec`。接收者是结构体；字段 `rec.Money.Add(1)`、指针变量、闭包、循环、`defer` 里都能调用；带 `workflow.Context` 时可以在方法里等待，其他协程看到同一个 `rec`。
- 值接收者拿到副本，改动通过返回值带出：`rec = rec.WithNote("x")`。结构体与具名基础类型都支持，指针上调用时自动解引用。
- 方法体里 `*r = Record{...}` 写成逐个字段赋值；`r.Tags = append(r.Tags, x)` 先 `append` 到局部变量再赋给字段。
- slice 元素上的指针接收者方法 `list[i].Mark()` 在生成期报错：`item := list[i]`、`item.Mark()`、`list[i] = item`。非结构体类型的指针接收者改成值接收者并返回新值。

拒绝（报原文件 `file:line`）：

- 其他包的方法里：经接口类型调用、嵌入字段提升（嵌入改成有名字的字段，再经字段调用）、泛型类型的方法、方法值与方法表达式（直接调用或写闭包）、多返回值调用直接作实参（先接到变量）。
- 其他包的变量、当值使用的函数（`workflow.ExecuteActivity` 的 Activity 参数除外）。
- 共用函数与方法里的未导出类型与字段；其他模块的函数与方法（含带自己 `go.mod` 的子目录）。
- 直接调用 `@Activity` 实现或 `@Workflow` 函数；泛型、可变参数函数与方法。

## 生成期拒绝的包与调用

| 写法 | 报错给出的替代 |
| --- | --- |
| `time.Now` | `workflow.Now(ctx)` |
| `time.Since(t)` | `workflow.Now(ctx).Sub(t)` |
| `time.Until(t)` | `t.Sub(workflow.Now(ctx))` |
| `time.Sleep`、`time.After`、`time.NewTimer` | `workflow.Sleep(ctx, d)` |
| `time.Tick`、`time.NewTicker` | 循环里的 `workflow.Sleep(ctx, d)` |
| `time.AfterFunc` | `workflow.Go` 加 `workflow.Sleep(ctx, d)` |
| `time` 包的其他函数（`time.Parse`、`time.Unix`、`time.Date`） | 放进 Activity |
| `math/rand`、`math/rand/v2`、`crypto/rand` | `workflow.RandomInt(ctx, max)`、`workflow.RandomUUID(ctx)`、`workflow.SideEffect` |
| `github.com/google/uuid` | `workflow.RandomUUID(ctx)` |
| `sync.WaitGroup` | `workflow.NewWaitGroup(ctx)` |
| `sync` 其他、`sync/atomic` | 共享变量直接读写；等待用 `workflow.NewWaitGroup(ctx)`、`workflow.Await(ctx, cond)` |
| `os`、`os/*`、`net`、`net/*` | 放进 Activity，或用 `workflow.SideEffect` 记录一次结果 |
| `go` 语句 | `workflow.Go(ctx, func(ctx workflow.Context) { ... })` |
| `select` | `workflow.NewSelector(ctx)` |
| `chan`、`ch <- v`、`<-ch` | `workflow.NewChannel(ctx)` / `NewBufferedChannel(ctx, n)`、`Send`、`Receive` |
| `errors` 包 | `fmt.Errorf`、`workflow.NewApplicationError`；判断用 `workflow.IsApplicationError`、`workflow.IsCanceledError` |
| 清单外的标准库函数与类型、其他模块的函数 | Activity |
| 其他包的变量、当值使用的函数与方法、经接口或嵌入字段调用的方法 | 常量或参数、闭包、具体类型的方法 |
| 同包函数或方法当值 | 闭包 |
| `int8(v)`、`int32(v)`、`uint*(v)`、`float32(v)`、`float64(v)`、`string(v)`、`byte(v)`、`rune(v)`、`int(f)`（`f` 为浮点）、`[]byte(s)` | 只有不改变数值表示的转换：`int`、`int64` 互转，`time.Duration(n)`（`n` 为整数），具名基础类型与底层类型互转（`string(status)`、`float64(amount)`）；其余放进 Activity |

## 支持的语句

翻译产物与 Go 源码行为一致；做不到一致的写法在生成期报错。

- 变量：`var x = expr`、`var x T`、`x := expr`、`x = expr`、`a, b := call()`、`a, b = call()`（更新已有变量）、`_ = expr`。
- 求值次序与 Go 编译器相同：一条语句的调用从左到右执行，变量、字段、元素在最后一个调用之后读取。`return out, fut.Get(ctx, &out)` 返回写入后的 `out`；`a, b := total, add(5)`、`f(n, inc())`、`if out.N < bump(&out)` 读到调用改写后的值。装进 `any` 的 bool、结构体字面量与 map 元素例外，轮到它时取值：`[]any{n == 1, inc()}` 比较的是调用之前的 `n`。直接写 `workflow.ExecuteActivity(ctx, …)` 等 SDK 调用时实参都在最后一个调用之后读取，选项里的调用会改写输入用到的变量时先把输入存进变量。
- 多值赋值：`a, b := x, y`、`a, b = b, a`、`i, xs[i] = 1, 9`：先求值左侧下标与全部右值，再依次赋值。
- 复合赋值 `+=` `-=` `*=` `/=` `%=`；`i++`、`i--`；map 元素缺失 key 从零值开始（`totals[k] += v`、`counts[k]++`）。
- `return`，包括多返回值和命名返回值。
- `if` / `else` / `else if` / `if init; cond`（`init` 的变量只在该 `if` 内可见）。
- 表达式 `switch`（tag 只求值一次）、条件 `switch`、类型 `switch`；`case` 里的 `break` 退出 `switch`。
- 三段式循环 `for i := from; cond; post`：每轮求值 `cond`，`post` 是任意简单语句，循环体对 `i` 的写入带入下一轮，闭包捕获每轮自己的 `i`，循环体里的 `i := i * 10` 是新变量。
- `for i := range xs`（`i` 是下标）、`for i, item := range xs`、`for _, item := range xs`、`for range xs`、`for i := range n`（`n` 是任意整数类型）。
- `for k, v := range m`：按 key 升序遍历，每次执行与重放顺序相同。
- `break`、`continue`，包括带标签的形式。
- `panic(expr)`、`defer` 调用（含 `defer delete/copy/panic`，实参在 `defer` 处求值）；裸块 `{ ... }` 有自己的作用域；闭包引用写下它时可见的变量，之后声明的同名变量是另一个变量；局部变量、形参、本包函数可以与内建函数、`true`/`false`/`nil`、预声明类型同名（包级类型不行，生成期报错）。
- 复合赋值的下标只求值一次，右侧的函数调用先执行：`xs[next()] += f()`、`m[k()]++` 与 Go 相同。
- 内联函数字面量（闭包），可以赋值给变量再调用；`var f func(int) int` 先声明再赋值（递归闭包），调用 nil 函数 panic。

## 支持的表达式

- 字面量：字符串、整数、浮点、布尔、`nil`。
- 运算：`+ - * / %`、比较、`&&`、`||`、`!`、一元 `-`；整数溢出回绕、除法向零截断、整数除以 0 panic，浮点除以 0 得 `±Inf` / `NaN`，与 Go 相同。
- `==`、`!=`、`switch` 的结果与 Go 相同，含 `any` 与 nil 的比较（见「比较」）。
- 字段访问 `user.Name`、索引 `xs[i]`、切片 `xs[a:b]`（`b` 不超过 `cap`）、map 读取 `m[k]` 与 `v, ok := m[k]`；key 不存在时得到元素类型的零值（结构体是零值结构体，slice、map 是 nil，可以接着 `append`、`range`；`m[a][b]` 外层缺失同样得零值）。
- 复合字面量：`[]T{...}`、`map[string]T{...}`、`pkg.Type{Field: v}`、`Type{Field: v}`、具名 slice/map 类型 `Tags{"a"}`。
- 省略元素类型的复合字面量 `[]Point{ {X: 1} }`、`map[string]Amounts{"x": {1, 2}}`。
- 内建函数：`len`、`cap`、`copy`（目标可为 `b[2:]`、`o.Data` 等 slice 表达式）、`delete`、`append`（语句 `xs = append(xs, v...)`，含 `ys...`；参数里的函数调用先于读取 `xs` 执行）。`byte`、`rune`、`type ID = int` 等同于所指类型。map 的值可以是 slice、map、函数、`error`；`[]error` 元素可以是 nil。
- `make(map[K]V)`；`make([]T, n)`、`make([]T, n, c)` 可写在任意位置：`cap`、超出 `len` 不超过 `cap` 的切片、`append` 复用容量与共享底层数组都与 Go 相同，`c < n` panic。`[]time.Duration`、`map[string]time.Duration` 可用。
- 类型转换：`int` / `int64` 互转、`time.Duration(n)`、具名基础类型与底层类型互转。
- 取址 `&x`、`&x.F` 直接作为调用实参：`Get(ctx, &out)`，或被调用函数的指针形参（`fill(&order)`，经形参的字段赋值写回调用方变量）。形参指向基础类型、slice、map 时只读，`*p = v` 生成期报错。
- `&x`、`&x.F`（`x` 是局部变量或参数）与 `&T{...}` 可以直接写作 `return` 结果（指向结构体，结果类型是结构体指针）：`return &out, nil`、`return &Output{...}, nil`、`return nil, err`。适用于 Workflow 函数、同包函数、共用函数与函数字面量。`@Activity` 的输入输出是 struct 或 `map[string]any`，`*T` 被拒绝。
- 类型断言 `x.(T)`、`v, ok := x.(T)`、type switch，以及赋值、`return`、表达式语句里的 `x.(T).Field`。嵌套数组与对象用 `x.([]any)`、`x.(map[string]any)`、`case []any`、`case map[string]any` 读取，失败语义与 Go 相同（非 comma-ok panic → `workflow_panic`，comma-ok 得 nil 与 `false`）。`var x any = []Order{}` 这类保存在 `any` 变量里的值保留动态类型，与 Go 相同。差异（GD-4）：类型化的 slice、map（`[]Order`、`[]string`、`map[string]Order`）存进 `map[string]any`、`[]any` 后再取出，断言回它自己的类型不成立（非 comma-ok panic），元素是结构体的 slice / map 与 nil 的 `map[string]int` 对 `[]any` / `map[string]any` 的断言与 case 成立（Go 相反）；不经 `any` 容器传递。结构体与指向结构体的指针经容器后可以断言回自己的类型。

## 生成期拒绝的语法

- 省略 init 或 condition 的 `for`（`for {}`、`for cond {}`）。无限循环写成有上限的计数循环，配合 Continue-As-New。
- 类型检查得不到类型的比较、`switch`、map 读取（包有编译错误或导入无法解析）：修正编译错误后重新生成。
- `goto`、`fallthrough`；`range` 遍历 string、channel、函数。
- 可变参数展开 `fn(xs...)`（桥调用里的 `opts...` 由生成器处理）；可变参数函数字面量。
- `&xs[i]` 等复杂取址、`return` 之外的 `&T{...}`（包括作实参）：先存入局部变量再传 `&local`；`new(T)`（`T` 为本包结构体）。
- 调用实参与 `return` 结果之外的 `&x`（`p := &a`、`Out{P: &a}`、`[]*T{&a}`）：没有指针别名，直接用值。
- `return` 里指向非结构体的指针（`&n`、`&[]int{1}`）、结果类型是非空接口时返回地址、命名结果变量的地址（用另一个局部变量）、包级变量的地址。
- 带标签、带初始化语句、tag 是 `any` 的 `switch`。
- 匿名参数的函数字面量。
- Channel `Receive` 到接口类型目标（`var v any`）：目标写成发送方的具体类型。
- Activity、Signal、子 Workflow 的 `Get` 目标是基础类型、slice、元素是基础类型的 map 或指向非 struct 的指针（`var n int`、`[]string`、`map[string]int`、`*int`）：目标写成结构体或 `map[string]any`（自带 JSON 编码的类型与具名接口可以直接作目标）。
- string 下标 `s[i]`、切片 `s[a:b]`；完整切片表达式 `xs[a:b:c]`。
- 移位与位运算 `<<` `>>` `&` `|` `^` `&^`（常量运算除外）。
- 计算值上的字段访问与赋值 `xs[i].F`、`f().F`、`xs[i].F = v`：先赋给局部变量。
- 表达式里的 `append`（`ys := append(xs, v)`）；只支持语句 `xs = append(xs, ...)`。
- `recover`、`min`、`max`、`clear`、`print`。
- 条件表达式、闭包或带函数调用的操作数里的 `x.(T).Field`：先 `v := x.(T)`，再用 `v.Field`。
- 读写包级变量、点导入。
- 名为 `Context` 的数据类型（任何包）：换一个类型名。
- 具名函数类型作参数、返回值、容器元素、没有初始值的变量：直接写 `func() error`。`uintptr`、`complex64/128` 变量：换整数或浮点类型。
- 函数类型位置直接写 `nil`（实参、返回值、`append` 元素、slice 元素赋值）：先 `var skip func() error`，再传 `skip`。Channel `Receive` 到没有初始值的函数变量：声明时先给它一个函数。
- `map[string]time.Time`、`map[string]workflow.SignalFuture`、值为 SDK 选项类型的 map，键是 `bool`/浮点/`any` 的 map 字面量：值改用 `UnixMilli()` 的 `int64`、slice 或结构体。
- `var p *[]int`、`var p *time.Time`、`var p *any`、`new(time.Time)`，v1 里的 `var p *int`（v2 可用）：改用值或结构体指针。
- `workflow.WaitGroup`、`Selector`、`SideEffectFuture` 作函数/闭包的参数、返回值或放进容器、指针：让闭包直接捕获。不能 `var wg workflow.WaitGroup` 后赋值，写 `wg := workflow.NewWaitGroup(ctx)`。
- 闭包捕获三段式 `for` 里被原地修改的结构体循环变量：循环体开头 `current := p`，闭包里用 `current`。就地调用与 `SideEffect` 的闭包、基础类型循环变量、`range` 变量可以直接捕获。

## 数据类型

- Workflow 代码接触到的每个数据类型都登记进类型表，嵌套深度不限，包括只出现在子 Workflow / Activity / continue-as-new 实参或 Query 结果字面量里的 struct。
- 当前包与契约包、DTO 包的 struct、具名基础类型、具名 slice/map 可用；具名基础类型（`type Status string`、`type Prio int`）与具名 slice / map（`type Tags []string`、`type Stock map[string]int`）按底层类型表示，载荷解进结构体后与常量的比较、`switch`、有序比较、算术，以及 `range`、`append`、map 读写、零值与方法都与 Go 相同；递归与互相递归类型经指针、slice 或 map 递归即可；`any` 字段可以持有 struct 值。
- 定长数组（`[N]T`、`[...]T{}`、底层是数组的具名类型、数组字段）生成期报错（`file:line`）：Go 数组是值、WLang 只有共享的 slice；改用 `[]T`。
- 生成期报错（带 `file:line` 与路径，如 `ChildInput.Items[].Meta (chan int): channels cannot cross workflow boundaries`）：channel、函数、匿名的有方法的接口、匿名 struct、嵌入字段（改成具名字段）、未导出字段、泛型类型实例化、非字符串 map 键、`json.Number`（改成 `int64`、`float64` 或 `string`）、`complex` / `uintptr`。

## 不透明值与内置数值类型

带 `MarshalJSON` / `UnmarshalJSON` / `MarshalText` / `UnmarshalText` 的具名类型与具名的有方法的接口（方法参数不带 `Context`；`time.Time`、`error`、SDK 接口除外）以 JSON 原文经过 Workflow，数字全部保留。

- 可以：赋值、存进字段 / slice / map 值 / `any`、传给函数、Activity、子 Workflow、Continue-As-New、Signal、Update、Query、`SideEffect`、`MutableSideEffect`、Channel、错误 details，与 `nil` 比较。
- 生成期拒绝（改在 Activity 里做）：读字段、调方法、类型断言回自己、复合字面量、常量、转换、两值比较、map 键、在 Workflow 里建 `error` 值。
- 整个作输入 / 结果（Activity 结果、Workflow 输入与结果、子 Workflow 结果、Continue-As-New 输入）：自带 `MarshalJSON` / `UnmarshalJSON` 的类型与具名接口可以，写出的值须是 JSON 对象（`null` 同 nil 指针）。否则 Activity 结果 → 不可重试的 `ActivityOutputNotObject`；Workflow 结果 → Run 失败；子 Workflow / CAN / Activity 输入 → Workflow Task 失败；Client 启动输入 → 直接返回错误。`big.Int`、decimal、`time.Time`、只有 text 编码的类型生成期拒绝，包进 struct 字段。
- 结构体 `error` 类型的字面量、`var e E` / `var p *E`、非空 `make` 生成期报错（改用 `workflow.NewApplicationError`）；该类型同时是某个 struct 字段的类型时可用。
- 未赋值：`decimal.Decimal` → `"0"`，`big.Int` → `0`，nil 指针 → `null`，slice / map 里的 nil 接口 → `null`，其他结构体字段省略，其他 slice / map 元素运行时报 `never set`。
- 可直接调用的运算：`decimal.Decimal` 的 `Add` `Sub` `Mul` `Neg` `Cmp` `Compare` `Equal` `GreaterThan(OrEqual)` `LessThan(OrEqual)` `Sign` `IsZero` `IsPositive` `IsNegative` `String`，`decimal.NewFromInt` / `NewFromString` / `RequireFromString` / `Zero`；`big.Int` 的 `Add` `Sub` `Mul` `Neg`（接收者写 `new(big.Int)`）`Cmp` `Sign` `String`，`big.NewInt`。其余（`Div`、`NewFromFloat`）生成期报错。
- 上限 10,000 位有效数字、指数 ±10,000。超限、nil 操作数 → Workflow Task 以 `workflow_panic` 失败，Run 保持 `running`，改代码后继续。
- 写法错误的值在解码时报错（超限不算，仍可原样传递）：Activity / 子 Workflow / 外部 Update 结果与 `ApplicationErrorDetail` → 返回 `err`，变量保持原值；Workflow 输入、Signal → Run 失败；Update 参数 → Update `DataConversionError`。
- 用到它们的 Program 是 `wlang/program/v3`（能力 `wlang-program-schema:wlang/program/v3`）：先升级全部 Server，再升级 Worker，再发布；之后不能回滚到旧 Server。

## SDK 调用的形态约束

| 调用 | 约束 |
| --- | --- |
| 桥 `CallX` | 只能是 `out, err :=`、`out, err =`、`return`、`if _, err := ...; err != nil` 的完整右值；只返回 `error` 的桥是 `err :=`、`err =`、`if err := ...; err != nil`、`return`、`return Out{}, CallX(...)` |
| `workflow.ExecuteActivity` | 第二个参数是 Activity 函数符号（`Charge`、`activities.Charge`），`@Activity` 方法写 `type` 字符串；Future 可以立即 `Get`、存进变量或切片、交给 `Selector.AddFuture`、丢弃 |
| `workflow.Go`、`WaitGroup.Go` | 参数是内联闭包 `func(ctx workflow.Context) { ... }` |
| `workflow.SideEffect`、`MutableSideEffect` | 闭包参数是内联闭包或保存闭包的局部变量 |
| `workflow.SetUpdateHandler` | 内联函数，首参 `workflow.Context`，业务参数个数固定，返回 `error` 或 `(Result, error)` |
| `workflow.AllHandlersFinished` | 只用在主流程；写在 Update Handler 的闭包里报错 |
| `workflow.SetQueryHandler` | 名称非空；内联的 `func(ctx workflow.Context, input map[string]any) map[string]any` |
| `Selector.AddFuture` / `AddSignalFuture` / `AddChildFuture` / `AddExternalFuture` | 第二个参数是对应原语返回的 Future 变量或其内联调用 |
| `workflow.IsApplicationError` | 完整 `if` 条件（可带 `!`）或先赋值给变量 |

## 数据类型

- Workflow 与 Activity 的输入输出用带 `json` tag 的 struct。Go `int` 在 WLang 里归一化为 `int64`。
- struct 是值（赋值、传参、存入容器时复制）；slice、map 是引用（`ys := xs` 后元素写入互相可见，`append` 容量够时复用底层数组）。
- `var xs []T`、`var m map[K]V` 是 nil，输出编码为 `null`；`xs = nil`、`return nil`、实参与字段里的 `nil` 同样是 nil，可以接着 `append`、`range`；写 nil map 让 Workflow Task 失败。
- `map[string][]T`、`map[string][]any`、`map[string]map[string]int` 等值是集合的 map 可用（key 是字符串）。
- `map[string]any` 可以作为输入输出和 `Get` 的目标，`d["approved"] == true`、`switch d["action"]` 与 Go 结果相同。

## 比较

生成器按类型信息把与 Go 结果不同的比较改写成 `workflow` 包调用，代码直接写运算符：

- 一侧是 `any` 的 `==` / `!=` → `workflow.Equal`：动态类型与值都相等才为 `true`；`switch` 的 tag 或 case 是 `any` 时每个 case 同样比较。
- 两侧都是指向 struct 的指针的 `==` / `!=` → `workflow.SamePointer`：按地址比较，内容相同的两个对象不相等。
- slice / map 与 `nil` 比较 → `workflow.IsNil`：`var xs []T`、载荷省略或 `null` 的字段是 nil，`[]T{}`、`make([]T, 0)`、载荷的 `[]` 不是。只关心有无元素写 `len(xs) == 0`。
- 载荷里 `null` 的 slice / map 字段（Go 把 nil slice、nil map 编码成 `null`）与 Go 相同：nil，`len` 为 0，读 map 得零值。覆盖 Workflow 输入、Update 参数，以及按 `Get` 目标类型解码的 Activity / 子 Workflow 结果；同一 Signal 名、Activity type 或子 Workflow Type 的几处 `Get` 目标类型不同（如一处结构体、一处 map）或有一处无法静态确定时原样交出（Worker 在 `Get` 时不知道 out 的类型）：结构体 `int64` 字段保持精确；`null` 集合字段先判 `out.Tags != nil`，结构体 `any` 字段与 `map[string]any` 里的整数是 `int64`。
- 载荷解进结构体时 `any`、`map[string]any`、`[]any` 字段里的数字是 `float64`（与 `encoding/json` 相同）：`in.V == 1` 为 `false`，`in.V == 1.0` 为 `true`，`in.V.(float64)` 成立。载荷本身是 `map[string]any`（Workflow 输入、Signal、Update 参数、Query 输入、各处都 `Get` 进 map 的 Activity / 子 Workflow 结果）时各层数字同样是 `float64`：`d["amount"].(float64)` 成立，`d["amount"] == 3` 为 `false`。超过 2^53 的整数在 `map[string]any` / `any` 里丢失精度（Go 相同），需要精确时用 `int64` 结构体字段或字符串。
- 差异（生成期不报错，避开即可；编号对应 `docs/develop/go-subset.md`「与 Go 的差异」表，表与 `internal/bizprobe` 的差异台账由测试对账）：
  - GD-1 `any` 里 `int` 与 `int64` 不区分：`var x any = int64(3); x == 3` 为 `true`（Go 为 `false`）；先断言 `x.(int64)`。
  - GD-2 / GD-3 `any` 里的具名类型值与底层类型不区分：`var x any = Status("a")` 时 `x == "a"` 为 `true`、`x.(string)` 成立，`Tags{"a"}` 放进 `any` 后 `x.([]string)` 成立，反过来装着 `"a"`、`[]string` 的 `any` 断言成 `Status`、`Tags` 也成立（Go 都不成立）；先断言成具名类型再比较。
  - GD-4 类型化的 slice、map 存进 `map[string]any`、`[]any` 后断言不回自己的类型（见上文）。
  - GD-5 指向基础类型、具名基础类型、slice、map 的指针（`*int`、`*Status`、`*[]T`、`map[string]*int` 取出的值）相互比较按内容（Go 按地址）：内容相同的两个对象相等。改用值字段或指向 struct 的指针。
  - GD-6 指针放进 `any` 后比较、含指针字段的结构体比较按内容（Go 按地址）；`any` 里的指针指向含 slice、map 字段的结构体时 panic（Run Blocked）。直接比较指向 struct 的指针 `p == q`。
  - GD-7 解引用指向基础类型的指针 `*p`（来自载荷、字段或 map 的 `*int`）报 `[E_TYPE] ptr.deref expects pointer`，Run Blocked；改用值字段。
  - GD-8 指向基础类型的指针放进 `any` 后按指向的值处理：`x == 3`、`x.(int)` 成立，type switch 命中 `case int`（Go 命中 `case *int`）；不把这类指针放进 `any`。
  - v1：nil 指针存进 `[]any`、`map[string]any` 后做 type switch 命中 `case nil`（Go 命中 `case *T`）；存之前先判 nil。
- 载荷解进结构体时键按 `encoding/json` 的规则匹配字段（忽略大小写）。
- `[]byte` / `[]uint8` 载荷字段编码成 base64 字符串，解码接受 base64 与数字数组（与 `encoding/json` 相同）。
- `error` 用 `==`、`switch` 比较时按身份，内容相同的两个 error 不相等；判断种类用 `workflow.IsApplicationError`、`workflow.IsCanceledError`。
- Side Effect 与 Marker 的值经过 JSON 持久化，超过 2^53 的整数用 `*big.Int` 等不透明类型或字符串表示。

## 执行预算

| 预算 | 上限 |
| --- | --- |
| 执行步数（每个 Workflow Task 执行的语句，循环每轮都计入） | 1,000,000 |
| 调用深度（每条协程分别计） | 128 |
| 数组长度 | 100,000 |
| map / 对象 key 数 | 100,000 |
| 单个字符串 | 16 MiB |

步数在每个 Workflow Task 开始时清零，重放时每个 Workflow Task 重新计数，长期运行的 Run 不会因累计步数失败；其余上限针对单个值或单条协程；同时存在的协程（`workflow.Go`、执行中的 Update Handler）没有固定上限，有协程取得进展时所有等待中的 `workflow.Await` 条件重新求值并计步。生成器给每个循环体插入一条语句，循环每轮至少计一步。超出时 Workflow Task 以 `workflow_panic` 失败（reason 以 `[E_BUDGET]` 开头，带超出的预算与位置），Run 保持 Running、显示 Blocked 并退避重试，修复代码发布后继续；Workflow 代码不能捕获。字符串 `+` / `+=`，`strings.Repeat`、`Replace`、`ReplaceAll`、`Join`、`Split`、`Fields`，`fmt.Sprintf`、`Sprint`、`Sprintln`、`Errorf`，`strconv.FormatFloat` 在分配之前按参数算出结果大小，`strings.Repeat("x", 1<<34)` 立即失败；`m[k] = v` 新增 key、`append` 分别检查 key 数与长度；其余函数在返回后检查结果。上限针对单个值，构造大字符串或大数组的计算放进 Activity。

单个 Workflow Task 另有超时，Worker 缺省 10 秒（`worker.DefaultWorkflowTaskTimeout`）。长循环在循环内等待 Activity、Timer 或 Signal，让执行跨越多个 Workflow Task，各自计步；History 接近上限前用 Continue-As-New。

## 调用自己类型的方法（声明类型）

自带 JSON / 文本编码的业务类型缺省不透明。要在 Workflow 里调用它的方法：

1. 单独的声明包（不含 `@Workflow` / `@Activity`）：

   ```go
   // @WorkflowType(methods="Add,Sub", funcs="FromCents")
   type Amount = money.Amount
   ```

   `tenuto-workflow-gen generate ./workflowtypes` 写出 `Types() []workflowtype.Type`。
2. Server：`app.Run(ctx, cfg, app.WithTypes(workflowtypes.Types()...))`；自建 Workflow Worker：`worker.Options{WorkflowTypes: workflowtypes.Types()}`。
3. 生成：`tenuto-workflow-gen generate -types <声明包目录> <workflow 包>`（`-types` 可重复）。

限制：类型导出、非泛型、有成对的编解码方法、零值可往返；方法是值接收者、非可变参数、至少一个结果；指针参数指向副本，改过的值要返回；参数与结果只能是 bool、string、整数（含具名）、声明类型及其指针、`decimal.Decimal`、`*big.Int`、末尾 `error`。没有自带编码的结构体不需要声明。方法必须只由参数决定结果，不能改接收者共享的 slice / map / 指针数据；声明类型没有内置数值类型的位数上限，在自己的解码里限制；声明代码要能编译到 `GOOS=js`，不含密钥。

缺少声明时：注册返回错误并列出签名（artifacts 里有这种 Workflow 的 Server 启动失败），Worker 领不到任务，Query / 重放报缺少的签名。生成报「签名不一致」时，业务模块与声明包所在模块用的不是同一版本的类型。
