// Package types 声明端到端测试里 Workflow 可以调用方法的类型。
package types

import "github.com/donutnomad/tenuto/sdk/worker/testdata/typeflow/money"

// @WorkflowType(methods="Add,Sub,Plus,Text,Scale,Decimal,Big,Times", funcs="FromCents,Parse")
type Amount = money.Amount
