Before adding complexity for a speculative or vanishingly unlikely race or security edge case, explain the concrete failure mode, likelihood, and complexity cost to the user and get their buy-in. Do not silently expand scope for theoretical robustness.

## 沟通方式

<!-- talk-normal 0.6.2 -->

- 直接、具体地表达，先给答案，再补充理解答案所需的背景。信息量与任务复杂度相匹配。
- 所有语言、句子位置和表达顺序都采用直接肯定的陈述。需要区分概念时，分别写出双方的正向定义；逻辑、数学和形式证明中的必要条件与充分条件按其精确定义表达。
- 省去铺垫、客套、空话和问题复述；同一个解释一次讲清楚。
- 是非问题先给结论，再用一句话解释原因。概念问题通常用 3–5 句话说明核心。
- 比较方案时先给推荐和简短理由；每侧的优缺点控制在最重要的 3–4 项。
- 列表用于实际的步骤或并列内容；复杂问题保持结构清晰、篇幅紧凑。
- 代码问题直接给代码；用法复杂时补充使用示例。
- 结尾直接给出适用的具体建议或下一步。行动请求按已授权范围继续执行，后续行动直接落地。
- 省去总结标签、重复换句话解释、假设性邀请和等待用户触发的后续菜单。

## 代码组织与简洁性

- 代码易懂、简洁、职责清晰优先，性能其次。拆文件和增加抽象都需要有实际职责依据。
- 每个仓储保留一个实际实现类型，由该类型直接持有数据库依赖、实现领域接口。构造函数与实现类型放在同一个文件中，仓储方法按实际职责组织。
- 仅嵌入另一个实现类型的空壳 `Repository`、仅转发一次调用的包装、重复的 PO/schema 别名，应合并或直接使用原有类型与方法。
- 只有类型别名、短构造函数或一条生成指令的文件应合并到相关实现或项目入口。文件数量按职责需要控制。
- 仓储直接复用公共数据库抽象；数据库连接、DSN、驱动选择和连接池配置由基础设施与应用启动入口负责。
- 反射、泛型和公共辅助函数用于消除实际重复；已有库方法能直接完成的操作直接调用。

## DDD 与 Clean Architecture

- 修改某一分层前，先读同层已有的实现（领域模型与仓储接口在 `server/biz/domain`，用例在 `server/biz/usecase`，持久化在 `server/infra/persistence`），按它们的结构、命名、依赖方向与错误处理实现。
- 持久层按本节下列规则组织，修改前逐项核对。
- 领域模型与仓储接口由领域层定义；用例依赖领域接口；基础设施实现接口；应用入口组合具体实现。源码依赖指向领域与用例核心。
- 按领域或聚合组织持久层。同一个 `<domain>repo` 包包含该领域的 PO、mapper、查询和实际仓储实现。
- PO 带 `@Gsql` 与 `@Setter(setter=false, patch=v2)`；GORM tag 仅保留 `column`；表约束、索引和类型写在对应 PO 的 `MysqlCreateTable()` 中。
- `MysqlCreateTable()` 直接返回该表的完整 SQL。PO、建表 SQL、mapper 与仓储查询一起维护。
- 查询使用 `github.com/donutnomad/gsql` 及其生成的 schema，列表查询也遵守同一规则；实体更新使用 `ToPatch`；实体字段变更使用生成的 setter 跟踪。
- 跨仓储的业务编排由用例或 view 承担；仓储组合负责依赖装配；数据库技术细节留在基础设施。

## 统一代码生成

- 全仓库只保留一处 gogen 的 `//go:generate` 指令，放在现有命令入口 `server/cmd/tenuto-server/main.go`。
- 统一指令从项目根目录递归扫描 `./...`，一次调用覆盖领域 setter、PO patch、gsql schema 和其他注解生成目标。
- 开发者从项目根目录执行 `go generate ./...`；各领域包只保留注解及生成产物。
- `generate.go` 等生成产物由生成器维护，字段与注解变化通过统一命令重新生成。
- 本节是本项目对各 skill 中示例生成路径的统一约定，执行时采用这里的入口与命令。

## 文档与 skill 同步例程

每次功能变化（SDK API、注解、编译器接受的写法、worker 选项、服务端行为、console 操作、部署配置）在同一次提交内完成三件事：

1. 更新 `docs/` 中对应的用户文档页，示例代码与当前签名一致。
2. 更新 `docs/skills/tenuto/` 中对应的内容：`SKILL.md` 的索引与要点，以及 `references/` 下的专题文件。
3. 在 `docs/` 目录运行 `node_modules/.bin/vitepress build .`，构建通过后提交。

新增功能时文档页、skill 条目与代码一起新增；删除功能时三处一起删除。文档与 skill 只描述当前代码的行为。

## 验证

- 推送前运行 `make lint`（约 20 秒），全部为 `ok` 后再推送。它与 CI 的 Lint 步骤是同一条命令：`gofmt`、三个模块的 `go mod tidy` 与 `go vet`、重新生成后的差异、文档链接、提交说明，以及下面的规则。
- 改动过的包运行 `go test`；全量测试由 CI 与后台运行承担。
- 推送后确认 CI 变绿，红了立即修。
- 按变更涉及的接口和行为选择验证范围。检查通过后，继续交付可审阅的代码和文档。

## 反复出现的错误

这些错误在提交历史里至少修过一次。「检查」列写明由谁发现：`make lint` 的规则名、测试名，或「人工」。

新发现一类错误时，在同一次提交里完成三件事：修好现有的全部同类代码；在 `cmd/tenuto-lint` 加规则，或加一个修复前失败的测试；在下表加一行。规则的例外写 `//lint:allow <规则名> <理由>`，提交的例外在说明末尾写 `Lint-Skip: <规则名> <理由>`。

| 错误 | 出处 | 正确做法 | 检查 |
| --- | --- | --- | --- |
| 依赖或测试的 import 变了，`console/wasm`、`examples/shop` 的 `go.mod` / `go.sum` 没有跟上（CI 因此失败 15 次） | 3dbc3d99、71513b1a、b60f8d93 | 三个模块一起 `go mod tidy` | `go mod tidy` |
| `compiler/sdkgen` 等 WASM 依赖的包，测试引入了 Server | b60f8d93 | 用到 Server 与真实 Worker 的测试放在 `sdk/worker` | `console/wasm 依赖的包不引入 Server` |
| 没有格式化就提交 | 1a0ac7be、23655809 | `gofmt -w` | `gofmt` |
| gsql 的 `Find` 丢掉数据库错误 | c0a2d39f、adc10b10 | `infradb.Find` | `gsqlfind` |
| 超过 2^53 的整数经 `any` 或 JavaScript 的 `number` 丢精度 | 9f74239d、e9d89f35、71513b1a、3aa5789d | Go 用 `internal/jsonvalue`，Console 用 `lib/json.ts` | `jsonnumber`、`Console 读取 JSON 保留大整数` |
| 事务闭包重放时，外层变量留着上一次尝试的值 | 76c598ed | 闭包开头先重置写到外层的变量 | `txreplay` |
| 依据锁外读到的 Run 或记录写库 | e5d92177、deae5d06 | 在事务里持锁重新读取 | `TestEngineWritePathsReadRunInTransaction` |
| 取锁顺序不一致；范围删除锁住间隙，并发时死锁 | 48c4e1e8、a56e5fd6、fd3345d8 | 先 Run 的 state 行、后其余行；先读出主键，再按主键逐行删除 | `LockTracker`（测试中违反即失败）；MySQL 并发测试 |
| 到期时间比 `DATETIME(3)` 列更精确，写入后提前或延后判定 | e5d92177、76c598ed、3a2f06f2 | 写入前用 `execution.DueTime` 截到毫秒 | `TestDueColumnsTruncateSubMillisecondDeadlines`；新的时间列人工核对 |
| 新表没有写排序规则；改了已发布的迁移 | b726a3d9、b2fb0446 | `COLLATE=utf8mb4_0900_bin`；已发布的迁移保持原样，另加新迁移 | `建表的排序规则`、`TestMigrationChecksumsAreStable` |
| 生成器把同一段源码改写两次，拼出错误的代码 | 8f8e3d42、2620758c | 外层替换前用 `rewriter.take` 取走已排好的内层改写 | 重叠的改写让生成报错（`applySourceEdits`） |
| 生成器接受了运行时才会失败的写法 | 80d0acd6、47a226b3、9b551d36、2620758c | 生成时拒绝，报 `file:line` 与替代写法 | 每种写法一个用例，例如 `TestMultiParamRejections`、`TestUnresolvableNamesAreRejected`；新写法人工核对 |
| 生成结果取决于生成顺序：翻译时读到别的包过期或缺失的生成文件，报 undefined 或留下旧值 | 2026-12-30 的 Workflow Type 常量 | 翻译之前先更新引用到的包的生成文件；用例只生成引用方 | `TestImportedWorkflowTypeConstant` |
| Workflow 代码的求值结果与 Go 不同 | c6da152f、7b0a59a7、9cb2856e、879b8bc5 | 同一份源码与原生 Go 对比 | `internal/bizprobe` 的语料库与矩阵；桥的实参：`TestBridgeContextIsEvaluatedOnce` |
| 协程里用 `defer` 改状态：回收停着的协程时也会执行，Query 看到的状态因此不对 | 9a3343bd | 在正常返回的路径上改，或让记录在回收时保留 | `TestAllHandlersFinishedInQuery`；新的状态人工核对 |
| 改动让已在运行的 Run 重放失败 | 6630ed22、6abbc6b9 | 已发布版本的命令顺序保持不变；必须改变时写进 `docs/operations/upgrades.md` | `testdata/replay` 的录制；新的场景人工核对 |
| 凭时间先后、终止原因或 current Run 猜测是不是同一次操作 | 447673dd、23b8ba83、4d6ac616 | 把操作的 ID 写进记录，按 ID 比对 | 外部 Update 的模型测试；人工 |
| 判断 Workflow Task 成功只看 Worker 一侧：Server 拒收命令（Activity 没有超时、子 Workflow Type 没登记）时 Worker 不报错 | 2026-12-31 审查 `tenuto-replay` 与 `sdk/tenutotest`，三位审查者各自查出 | 看 Server 的应答与 History 里的 `WorkflowTaskFailed` | `TestServerRefusal`、`TestReplayCheckServerRefusal`、`sdk/tenutotest/failure_test.go`；新的工具人工核对 |
| 把一条登记展开成多行时，每行都存整份集合，数据量按个数的平方增长，读取方又整表重读 | 2026-12-31：114 个 Activity 的 Worker 有 20 MB 登记数据，登记 39 个 Workflow 超时 | 每行只存自己那一份 | `dispatchtest` 的 `RoutesCarryOnlyTheirOwnContract`；新的展开写入人工核对 |
| 启动路径逐行写库，或把同一件事做两遍：往返次数随登记的个数增长，数据库每次往返 10 毫秒时就超过调用方的启动期限；本机数据库上测不出来 | 2026-12-31：114 个 Activity、39 个 Workflow 的 Worker 每次启动 655 条语句、12.9 秒 | 批量写入；内容没变时查到就返回；测试断言语句条数，不断言耗时 | `TestUpsertWritesRoutesInBatches`、`TestStartRegistersActivityRoutesOnce`；新的启动步骤人工核对 |
| 远程调用没有期限，对端失联时占住资源 | 7961e443、3aa5789d、12b43b13 | 每次尝试单独设期限，期限短于整个窗口 | 人工 |
| 测试的结果取决于机器快慢 | 4b2a1a0d、89fae327、ce85428c、17992bbe、ad2b362d 的 CI | 等条件成立，等待上限 30 秒以上，整个用例共用的期限 1 分钟以上，不用固定的 `Sleep` 代替等待；断言耗时上限的测试串行运行，或用 `synctest` | `paralleltime`、`testwait` |
| 测试用真实时间与 cron 比较，跨过零点或整点时多触发一次 | 2026-12-31 00:00 UTC 的 CI（31a9e004） | 用例用 `clocktest.NewFake` 固定时间，到期点按这个时间计算 | `Schedule 的测试用固定时钟`；其他包人工核对 |
| 测试先取空闲端口、放开后再让被测程序监听，端口被并行的测试占用 | 2026-12-30 的 CI（096c3e83） | 把打开的监听器直接交给被测程序，或监听 `:0` 后读取实际地址 | `freeport` |
| Go 的 nil slice 写成 JSON 的 `null`，Console 按数组读而整页崩溃 | 2026-12-30 的 Trace 页（重放一步未执行就失败） | 返回给 Console 的 slice 用 `[]T{}` 起步；失败的返回值也在页面上打开看一次 | `TestMissingDeclaredTypeNamesTheFix`；新的返回值人工核对 |
| 文档写了代码里没有的 API | 704dcf45、eff988c2 | 改名或删除时搜索 `docs/` | `文档里的 SDK 标识符存在` |
| 修复没有测试，新功能没有文档与 skill | 9b0862d3 | 在同一次提交里补齐 | `提交`（`fix-test`、`feat-docs`） |
| 提交说明用了中文 | 2026-12-14 之前的多数提交 | 用英文，类型前缀取 `fix`、`feat`、`docs`、`test` 等 | `提交`（`english`） |
