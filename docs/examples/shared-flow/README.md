# 共用审批流程示例

多个业务包的审批流程相同、步骤不同：流程写在普通包 `approvalflow` 里，每个业务包的 `@Workflow` 调用它，把自己的 Activity 步骤作为函数传进去。规则见 [其他包的函数](/develop/go-subset#其他包的函数)。

## 文件

| 文件 | 内容 |
| --- | --- |
| `approvalflow/approvalflow.go` | 手写源码：流程函数 `Run`、共用的 DTO 与 `Options()`，没有 `@Workflow` |
| `riskscreens/workflow.go` | 手写源码：同一个包里的 `CreateRiskScreen`、`UpdateRiskScreen` 两个 `@Workflow` |
| `riskscreens/activities.go` | 手写源码：两条流程的 `@Activity` 实现 |
| `addressbooks/` | 手写源码：一个 `@Workflow`，用同一个流程；Activity 是 `Service` 的方法，存储由 Worker 注入（`RegisterServiceActivities`） |
| `*/zz_*_gen.go`、`*/workflow*.json` | 生成：调用桥与可登记的定义 |
| `sharedflow_test.go` | 内存版 Server 加真实 Worker 的端到端测试 |

`riskscreens` 有两个 Workflow，产物是 `workflow.CreateRiskScreen.json` 与 `workflow.UpdateRiskScreen.json`，Worker 用 `WorkflowDefinitions()` 登记；`addressbooks` 只有一个，产物是 `workflow.json`，用 `WorkflowDefinition()`。

步骤用生成的 [`FuncX`](/develop/code-generation#绑定参数的桥-funcx) 传入：

```go
return approvalflow.Run(ctx, in.Order,
    FuncPrepareCreate(ctx, in, options),
    FuncApproveCreate(ctx, in, options),
    FuncRejectCreate(ctx, in, options))
```

## 流程

1. 执行准备步骤；完成后 Update `submitted` 返回它的结果。
2. 等 Signal `decide`，超时时间取 `Order.TimeoutSeconds`（0 为一天）。
3. 通过时执行 approve；approve 在结果里报告业务失败时再执行 reject。驳回或超时执行 reject。

| 情形 | 结果 `Status` | Activity 顺序 |
| --- | --- | --- |
| 通过 | `approved` | prepare → approve |
| 驳回 | `rejected` | prepare → reject |
| 通过但业务失败 | `failed` | prepare → approve → reject |
| 超时 | `expired` | prepare → reject |

改 `approvalflow.Run` 会改变三个 Workflow 的内容版本，部署时按[版本控制](/develop/versioning)处理。

## 命令

```sh
# 从仓库根目录生成（唯一入口在 server/cmd/tenuto-server/main.go）
go generate ./...

go test ./docs/examples/shared-flow/ -v
```
