package workflowtype

import (
	"encoding/json"
	"fmt"
)

// Declaration 是一个声明过的类型对生成器可见的内容：类型 ID、零值与各方法、函数的签名文本。
type Declaration struct {
	ID   string          `json:"id"`
	Zero json.RawMessage `json:"zero"`
	// Methods 与 Funcs 是 Go 名字 → 签名文本。
	Methods map[string]string `json:"methods,omitempty"`
	Funcs   map[string]string `json:"funcs,omitempty"`
	// References 是签名里出现的其他声明类型。
	References []string `json:"references,omitempty"`
}

// Describe 列出 types 的内容。生成器在声明包所在的模块里运行它，拿到的签名与 Server、Worker 绑定的一致。
func Describe(types ...Type) ([]Declaration, error) {
	out := make([]Declaration, len(types))
	seen := map[string]bool{}
	for i, typ := range types {
		if typ.rtype == nil {
			return nil, fmt.Errorf("workflowtype: Type must be made with New")
		}
		if seen[typ.id] {
			return nil, fmt.Errorf("workflowtype: %s is declared twice", typ.id)
		}
		seen[typ.id] = true
		out[i] = Declaration{ID: typ.id, Zero: typ.zero, Methods: signatures(typ.methods), Funcs: signatures(typ.funcs), References: typ.referencedIDs}
	}
	return out, nil
}

func signatures(functions []function) map[string]string {
	out := make(map[string]string, len(functions))
	for _, fn := range functions {
		out[fn.name] = fn.signature
	}
	return out
}

// CheckReferences 核对签名里出现的类型都声明过。它看全部声明：一个方法的参数类型可以声明在别的声明包里。
func CheckReferences(declarations []Declaration) error {
	declared := map[string]bool{}
	for _, declaration := range declarations {
		declared[declaration.ID] = true
	}
	for _, declaration := range declarations {
		for _, id := range declaration.References {
			if !declared[id] {
				return fmt.Errorf("workflowtype: %s uses %s, which is not declared; declare it with @WorkflowType", declaration.ID, id)
			}
		}
	}
	return nil
}
