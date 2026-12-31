---
title: 发布前的重放检查
description: 上线新的 Workflow 代码或新版 Tenuto 之前，用 tenuto-replay 找出会停住、结束或暂停的运行中 Run
---

# 发布前的重放检查

`tenuto-replay` 从 Server 读取每个运行中的 Run 的 History 与 Program，用本次构建的解释器按发布后的样子重放一遍，列出会停住、结束或暂停的 Run。它只读 Server，可以对生产环境执行。

解释器是命令自己编进去的那一份：在业务仓库根目录执行，用的是 `go.mod` 里的 Tenuto 版本。

## 上线新的 Workflow 代码

生成之后，把要部署的 Workflow 包目录传给命令：

```bash
go generate ./...
TENUTO_AUTH_TOKEN=... go run github.com/donutnomad/tenuto/cmd/tenuto-replay -url https://tenuto.example.com ./internal/workflows/...
```

目录里读 `wl.gz`。`dir/...` 读这个目录和下级目录里全部 `wl.gz`，跳过 `testdata`、`vendor` 与 `.`、`_` 开头的目录。传入的应当是一个 Worker 二进制携带的全部定义：同一个 Workflow Type 出现两次时命令报错。没有传入定义的类型按 Server 上的 Program 检查。

每个 Run 用哪份 Program 重放，与发布后 Server 的选版一致：

| Run | 重放用的 Program |
| --- | --- |
| `auto_upgrade`，新定义与当前版本语义级别相同 | 发布后的 latest |
| `pinned`，或 latest 的语义级别与当前版本不同 | Run 当前的版本 |

发布后的 latest 通常就是传入的定义。Server 上已经存过这份内容、且它不是 latest 时（回滚就是这样），启动 Worker 不改变 latest：报告用一条 `note` 写明，按现有的 latest 检查。打算用 `tenuto-workflow-gen generate -url ... -publish` 显式发布时，给检查加上 `-publish`，按传入的定义检查。

## 升级 Tenuto 版本

先在 `go.mod` 里换到新版本，再不带目录执行。每个 Run 用自己在 Server 上的 Program，检查的是新解释器能否重放已有的 History：

```bash
go get github.com/donutnomad/tenuto@<新版本>
go run github.com/donutnomad/tenuto/cmd/tenuto-replay -url https://tenuto.example.com
```

同时换代码与版本时，两者一起做：升级 `go.mod`，重新生成，传入目录。

## 参数与退出码

| 参数 | 含义 |
| --- | --- |
| `-url` | Server 地址，必填 |
| `-namespace` | 检查的 Namespace，缺省 `default`。每个 Namespace 执行一次。Server 上没有任何定义的 Namespace 会输出一条 `note` |
| `-type` | 只检查一个 Workflow Type |
| `-publish` | 发布时会显式把传入的定义设为 latest |
| `-concurrency` | 同时检查的 Run 数，缺省 8。内存里同时只保存这么多份 History |
| `-json` | 输出 JSON |

Server 开启鉴权时用环境变量 `TENUTO_AUTH_TOKEN` 传 token。

| 退出码 | 含义 |
| --- | --- |
| 0 | 每个运行中的 Run 都是 `ok` |
| 1 | 有 `blocked`、`ended`、`paused` 或 `unchecked` |
| 2 | 参数错误（含 `-type` 的名字在 Server 与所给目录里都没有）、目录读不了或连不上 Server |

`ended` 的两种原因：`the next Workflow Task fails the run: ...`（例如载荷解不进新类型）；`the Workflow code returns a result in Workflow Task 1 (completed at event 4), but the run went on after it`（或 `returns an error (...)`），表示新代码在 Run 已经走过的位置就返回了。

输出先是一行汇总，再按 Workflow Type 列出不是 `ok` 的 Run：

```text
replay check of namespace default: 12 running runs, 10 ok, 2 blocked

order
  blocked   workflow id order-42, run id 0197...
            nondeterministic workflow: history event is ActivityScheduled(id=#a1, type=order.charge), replay command is ScheduleActivity(id=#a1, type=order.reserve) (di=0, hi=0) in Workflow Task 1 (completed at event 4)
```

`-json` 输出 `namespace`、`runs`（每项有 `workflow_type`、`workflow_id`、`run_id`、`status`、`program_version`、`reason`）与 `notes`。

## 结果与处理

| 结果 | 发布后 | 处理 |
| --- | --- | --- |
| `ok` | 已有的 History 能重放，还没处理的事件能执行 | 可以发布 |
| `blocked` | Workflow Task 一直失败，Run 停住（非确定性错误、panic 等） | 用 [`GetVersion`](/develop/versioning#getversion) 保护改动后重新检查；或先把这些 Run 设为 `pinned`，让它们在旧内容上跑完。`reason` 以 `already blocked: ` 开头时见下文 |
| `ended` | Run 在下一步结束：失败，或者跳过原来在做的事（例如等待审批）直接完成。之后修代码也回不来。`reason` 写明是哪一种 | 发布前改代码：让它读得下已有的载荷；提前返回的改动用 [`GetVersion`](/develop/versioning#getversion) 保护，或把这些 Run 设为 `pinned` |
| `paused` | Run 以 `ConfigError` 暂停，或现在已经暂停 | 见[换版前的载荷检查](/develop/versioning#换版前的载荷检查) |
| `unchecked` | 无法判定，按不通过处理 | 按原因处理，见下文 |

`already blocked: ` 开头的 `blocked`：Run 现在就停着，因为 Server 拒收了它的命令（例如 Activity 没写超时、ActivityID 重复、载荷超限），发布也不换它的版本。后面是 Server 给出的 cause 与原因，按它改定义或 Server 配置。重放自己能判定的失败（非确定性错误、panic、session 失效）按重放结果给出，新代码能重放时是 `ok`。

`unchecked` 的原因有四类：

- Program 调用了[声明类型](/develop/payloads-registration)的方法。这些类型是 Go 代码，命令行登记不了，用下一节的 Go 写法。
- Run 固定了目标 Worker 且会换版本：结果取决于要部署的那个 Worker 上报的 Activity。
- History 或 Program 读取失败。
- Server 拒收了 Run 上一个 Workflow Task 的命令，而发布会换它的版本，或原因是 `activity_route_unavailable`（取决于要部署的 Worker）：重放通过也说不准发布后 Server 收不收。发布后确认这个 Run 恢复运行。

## 用 Go 代码检查

带声明类型时写一个几十行的程序，选项与 `worker.Options` 里的同名字段相同：

```go
replayer, err := worker.NewReplayer(worker.ReplayerOptions{
    Workflows:     []registration.Definition{orderflow.WorkflowDefinition()},
    WorkflowTypes: types.Types(),
})
if err != nil {
    log.Fatal(err)
}
c, err := client.Dial(client.Options{HostPort: "https://tenuto.example.com"})
if err != nil {
    log.Fatal(err)
}
defer c.Close()
report, err := replayer.CheckRunning(ctx, c, worker.CheckRunningOptions{})
if err != nil {
    log.Fatal(err)
}
fmt.Print(report)
if !report.OK() {
    os.Exit(1)
}
```

`ReplayHistory` 在测试里重放一份 History，运行中与已结束的都可以：

```go
err := replayer.ReplayHistory(ctx, "order", events)
```

代码在 Run 还继续着的 Workflow Task 就返回时返回错误。已结束的 History 另对照关闭事件：完成、失败、取消、continue-as-new 要一致，完成的结果与 continue-as-new 的类型、入参也要一致。

`client.GetWorkflowHistory` 返回的事件把超过 int64 的整数换成了 `float64`。History 里有这样的值时用 `CheckRunning`，它保留原文。

## 范围

- 检查开始之后启动的 Run（含 continue-as-new 出的新 Run）不在结果里。检查期间结束的 Run 不列出。
- `ok` 覆盖到目前的 History 加下一步：还没有走到的代码、之后才到达的 Signal 与 Activity 结果没有执行。还没处理的事件让 Workflow 代码在下一步返回（结果或 error）是正常推进，算 `ok`。
- 下一步产生的命令没有按 Server 的规则校验，例如没有超时的 Activity、没有人登记的子 Workflow Type：检查报 `ok`，发布后 Server 拒收，Run 停住。
- Activity 的实现与契约不在检查范围：契约不兼容时任务留在队列里等待，见[发布流程](/develop/versioning#发布流程)。
- 已结束的 Run 不检查。
