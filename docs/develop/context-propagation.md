---
title: 把 ctx 里的值带进 Activity
description: 用 ContextPropagator 把租户、操作人等值从启动 Workflow 的 ctx 带进每个 Activity 的 ctx
status: Preview
---

# 把 ctx 里的值带进 Activity

<FeatureStatus status="Preview" />

启动 Workflow 的进程与执行 Activity 的进程不同，`context.Context` 里的值不会自己过去。`client.ContextPropagator` 在启动时把指定的值取出来，随 Run 保存，再放回每个 Activity 的 `ctx`，对应 Temporal Go SDK 的 `workflow.ContextPropagator`。

它适合租户、操作人、请求 ID 这类每个 Activity 都要用、又不属于某一步业务输入的值。业务数据仍然放进输入。

## 实现与登记

```go
package tenantctx

import "context"

type key struct{}

func With(ctx context.Context, tenant string) context.Context {
    return context.WithValue(ctx, key{}, tenant)
}

func From(ctx context.Context) string {
    tenant, _ := ctx.Value(key{}).(string)
    return tenant
}

// Propagator 实现 client.ContextPropagator。
type Propagator struct{}

func (Propagator) Inject(ctx context.Context, header map[string]string) error {
    if tenant := From(ctx); tenant != "" {
        header["tenant"] = tenant
    }
    return nil
}

func (Propagator) Extract(ctx context.Context, header map[string]string) (context.Context, error) {
    return With(ctx, header["tenant"]), nil
}
```

启动 Workflow 的进程与 Activity Worker 的进程都在 `client.Options` 里登记它；Worker 使用创建它的 Client 的登记：

```go
c, err := client.Dial(client.Options{
    HostPort:           hostPort,
    ContextPropagators: []client.ContextPropagator{tenantctx.Propagator{}},
})
```

之后启动时的 `ctx` 带着值，Activity 直接读：

```go
run, err := c.ExecuteWorkflow(tenantctx.With(ctx, "acme"), client.StartWorkflowOptions{ID: orderID}, "order", in)

// @Activity(type="order.charge",queue="orders")
func Charge(ctx context.Context, in ChargeInput) (ChargeOutput, error) {
    tenant := tenantctx.From(ctx) // "acme"
    ...
}
```

可以登记多个 `ContextPropagator`，`Inject` 与 `Extract` 都按登记顺序调用。方法会被并发调用。

## 哪些 Run 带着这些值

| 情况 | Activity 读到的值 |
| --- | --- |
| Activity 重试、Timer 或 Signal 之后的 Activity、Worker 重启之后 | 启动时的值 |
| Continue-As-New、失败重试、Reset 出的 Run | 原 Run 的值 |
| 子 Workflow | 父 Run 的值 |
| Workflow 代码用 `workflow.UpdateWithStartWorkflow` 启动的 Run | 调用方 Run 的值 |
| `SignalWithStartWorkflow`、`UpdateWithStartWorkflow` 启动新 Run | 这次调用的 `ctx` 里的值 |
| Signal、Update 投给运行中的 Run（含上一行的两个方法） | 那个 Run 启动时的值，不改变 |
| Schedule 触发的 Run | 创建 Schedule 时 `ctx` 里的值；修改 Schedule 与手动触发不改变它 |

值在 Run 启动时确定，之后不再改变。Workflow 代码读不到这些值：流程要按它分支时，把它放进 Workflow 输入。

## 错误

- `Inject` 返回错误：这次启动调用返回该错误，不发请求。
- 全部键与值 JSON 编码后超过载荷上限（`WORKFLOW_PAYLOAD_SIZE_LIMIT_BYTES`，缺省 2 MiB，与 Workflow 输入相同）：Server 应答 400，不启动 Run。Schedule 与它的输入一样在触发时检查。
- 启动请求里输入与这些值合计超过 4 MiB：Server 应答 413。
- `Extract` 返回错误：这次 Attempt 失败，不运行 Activity 函数，按 Activity 的重试策略重试。返回 `apperror.NewNonRetryable` 时不重试。
- `ctx` 里没有值，或 Run 由没有登记的 Client、更早的版本启动：`Extract` 仍被调用，`header` 里没有对应的键。缺了就不能执行的值（例如租户）让 `Extract` 返回错误，不要用缺省值继续；上面示例里的 `Extract` 对缺少的租户放行。

## 大小

每个 Activity Task 都带着一份，重试时再带一份：2 MiB 的值在 1000 个 Activity 上就是约 2 GiB 的队列写入与传输。通常只放租户、操作人这类标识；大的数据存在外部，带上它的 ID，由 Activity 去查。

## 安全

值以明文保存在数据库与 `WorkflowStarted` 事件里，能读 Event History 的人都看得到。密码、令牌与个人信息不要放进去；Activity 用带过来的标识去查。

值由启动方写入，Server 不校验真伪。能启动 Workflow 的调用方可以写任意租户，鉴权在启动之前完成。

## 与 OpenTelemetry Baggage 的区别

Baggage 随链路追踪传播，只在请求带有效 span 时保存，经过其他调用方的 Signal 或 Continue-As-New 之后不保证还在。业务需要的值用 `ContextPropagator`，不依赖是否开启追踪。

升级顺序见[升级说明](/operations/upgrades#下一个版本-迁移-0010-run-header)。
