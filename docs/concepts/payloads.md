---
title: Payload 与数据转换
description: Tenuto 参数、结果与错误详情的 JSON 编码、数字精度与接口解码
status: Stable
---

# Payload 与数据转换

<FeatureStatus status="Stable" />

Client、Server、Worker 与 History 之间的数据都是 JSON。带编码标记的 Payload 使用 `json/plain-v1`。SDK 用 `encoding/json/v2` 加 v1 兼容选项编解码用户的值，编码固定，不能替换。

## Payload 结构

```text
Payload {
  encoding: "json/plain-v1"
  data:     <JSON bytes>
}
```

Workflow 输入、Activity 输入输出、Update 参数与结果、Application Error details 都应使用可长期兼容的数据结构。

## Go 类型建议

```go
type CreateOrderInput struct {
    OrderID string `json:"order_id"`
    Amount  int64  `json:"amount"`
}

type CreateOrderResult struct {
    Status string `json:"status"`
}
```

- 结构体字段使用稳定 JSON 名称。
- 新字段使用零值兼容的可选语义。
- 枚举值采用稳定字符串。
- Side Effect Marker 中的精度敏感值用 `*big.Int`、decimal 等自带 JSON 编码的类型或字符串。
- map 使用字符串键，业务协议优先使用命名结构体。

## 编码规则

[`sdk/client`](/sdk/client) 与 Worker 使用同一套规则：

- Workflow 的输入与结果、Signal 与 Query 的参数、Query 的结果是 JSON 对象，传结构体或 map。
- Update 的参数与结果、应用错误的 details 是 `json/plain-v1` payload，每个参数一个。
- 输出与 `encoding/json` 相同：nil slice 与 nil map 是 `null`，`omitempty`、`omitzero`、`MarshalJSON`、`MarshalText` 照常生效，解码时字段名不区分大小写。
- 按值存放的 `big.Int` 编码成数字（`encoding/json` 在不可寻址时写成 `{}`）。

结果的解码目标必须是非空指针：

```go
var result ChangeLimitResult
if err := handle.Get(ctx, &result); err != nil {
    return err
}
```

## 数字精度

传输与存储保留数字的值。`int64`、`uint64`、`float64` 能原样表示的数字按这三种类型处理；其余（超过 64 位的整数、位数超出 `float64` 的小数）保留原文。超出 `float64` 范围的数字（如 `1e400`）被拒绝。

| 解码目标 | 读到的值 |
| --- | --- |
| 具体类型：`*big.Int`、`json.Number`、自带 `UnmarshalJSON` 的 decimal 类型、含这些字段的结构体 | 原文的全部数字 |
| Client 读结果与 details 时的 `any` / map | 整数 `int64`（超过 `int64` 的是 `uint64`，超过 64 位的是 `float64`），带小数点或指数的是 `float64` |
| Activity 输入结构体里的 `any`、Activity 代码里 `Payload.Decode` 的 `any` | `float64` |
| `activity.Register` 的 map 输入、`GetLastHeartbeatDetails`、History 事件与 Schedule 描述里的 map | 同 Client 的 `any` |

Workflow 代码里的值按 Workflow 声明的类型解码，`any` 与 `map[string]any` 里的数字是 `float64`。要让超长数字原样经过 Workflow，把字段声明成 `*big.Int`、decimal 等自带 JSON 编码的类型，见[不透明值与内置数值类型](/develop/go-subset#不透明值与内置数值类型)。

## 接口类型

解码进非空接口需要在 `client.Options.JSONUnmarshalers`（`*json.Unmarshalers`，`encoding/json/v2`）登记解码函数。Client 读结果与错误 details 时使用它，从这个 Client 创建的 Worker 解码 Activity 输入时使用同一组函数。没有登记时，非 `null` 的值解码报错，错误写明接口类型；`null` 得到 nil。登记的函数也会收到 `null`。

具名接口字段可以出现在强类型 Activity（`RegisterActivity`）的入参与结果、Signal、Update、Query 与子 Workflow 载荷里。Workflow 原样传递它的 JSON，读它的内容放在 Activity 里。

每个实现在 `MarshalJSON` 里写出类型字段，解码函数按它选择实现：

```go
import (
    jsonv1 "encoding/json"
    "encoding/json/jsontext"
    "encoding/json/v2"
    "fmt"

    "github.com/donutnomad/tenuto/sdk/client"
)

type PaymentMethod interface{ Kind() string }

type Card struct {
    Last4 string `json:"last4"`
}

func (Card) Kind() string { return "card" }

func (c Card) MarshalJSON() ([]byte, error) {
    type fields Card
    return jsonv1.Marshal(struct {
        Type string `json:"type"`
        fields
    }{c.Kind(), fields(c)})
}

type BankTransfer struct {
    IBAN string `json:"iban"`
}

func (BankTransfer) Kind() string { return "bank" }

func (b BankTransfer) MarshalJSON() ([]byte, error) {
    type fields BankTransfer
    return jsonv1.Marshal(struct {
        Type string `json:"type"`
        fields
    }{b.Kind(), fields(b)})
}

var paymentUnmarshalers = json.UnmarshalFromFunc(func(decoder *jsontext.Decoder, method *PaymentMethod) error {
    raw, err := decoder.ReadValue()
    if err != nil {
        return err
    }
    if raw.Kind() == 'n' {
        *method = nil
        return nil
    }
    var head struct {
        Type string `json:"type"`
    }
    if err := json.Unmarshal(raw, &head); err != nil {
        return err
    }
    switch head.Type {
    case "card":
        var card Card
        err = json.Unmarshal(raw, &card)
        *method = card
    case "bank":
        var bank BankTransfer
        err = json.Unmarshal(raw, &bank)
        *method = bank
    default:
        err = fmt.Errorf("unknown payment method %q", head.Type)
    }
    return err
})

func dial() (client.Client, error) {
    return client.Dial(client.Options{HostPort: "tenuto-server:7400", JSONUnmarshalers: paymentUnmarshalers})
}
```

有多个接口时用 `json.JoinUnmarshalers` 合并。

## Schema 演进

| 变化 | 兼容策略 |
| --- | --- |
| 增加输出字段 | 旧调用方忽略新字段 |
| 增加输入字段 | Workflow 为缺省值定义业务含义 |
| 字段重命名 | 保留旧字段并增加新字段，完成存量 Run 后收敛 |
| 枚举扩展 | 调用方提供 unknown 分支 |
| 类型变化 | 引入新字段或新 Workflow Type |

History 会长期保存旧 Payload。发布新 Worker 时，应使用存量 History 执行 Replay 测试。
