// Package registration 携带随二进制发布的 Workflow 定义，并在 Worker 启动时登记。
//
// 生成器在 Workflow 源码包里写出 wl_gen.go，把同目录的产物 wl.gz embed 进二进制；作者把生成的
// WorkflowDefinition()（包里多条 Workflow 时是 WorkflowDefinitions()）放进 worker.Options.Workflows（sdk/worker）。
// 运行期不需要源码目录，也不需要磁盘上的产物。
package registration

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
)

// ArtifactFile 是 Definition.File 为空时读取的文件名（Runtime 接受的 WorkflowConfig bundle）。
const ArtifactFile = "workflow.json"

// Definition 是一条随二进制发布的 Workflow。
//
// 生成代码把 embed.FS 放进 FS；FS 在根目录提供 File 指向的产物。
type Definition struct {
	FS fs.FS
	// File 是 FS 里的产物文件名，空值表示 workflow.json；以 .gz 结尾的文件是 gzip 压缩的产物。
	File string
	// Type 是产物里要取的 Workflow Type；产物里只有一条 Workflow 时可以为空。
	Type string
}

// Load 读出产物并返回这条 Workflow 的 Type 与 JSON（.gz 产物已解压），Type 便于错误信息定位到具体定义。
func (d Definition) Load() (workflowType string, workflowJSON []byte, err error) {
	if d.FS == nil {
		return "", nil, fmt.Errorf("registration: workflow definition has no filesystem")
	}
	file := cmp.Or(d.File, ArtifactFile)
	data, err := fs.ReadFile(d.FS, file)
	if err != nil {
		return "", nil, fmt.Errorf("registration: read embedded %s: %w", file, err)
	}
	workflows, err := DecodeArtifacts(file, data)
	if err != nil {
		return "", nil, fmt.Errorf("registration: embedded %s: %w", file, err)
	}
	var types []string
	for _, workflow := range workflows {
		var header struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(workflow, &header); err != nil {
			return "", nil, fmt.Errorf("registration: decode embedded %s: %w", file, err)
		}
		if header.Type == "" {
			return "", nil, fmt.Errorf("registration: embedded %s has an empty workflow type", file)
		}
		if header.Type == d.Type || d.Type == "" && len(workflows) == 1 {
			return header.Type, workflow, nil
		}
		types = append(types, header.Type)
	}
	return "", nil, fmt.Errorf("registration: embedded %s has workflow types %q; Definition.Type is %q", file, types, d.Type)
}

// Workflow 是一条 @Workflow 的定义。生成器为每条 @Workflow 写一个这种类型的变量（XWorkflow），启动方用 Type 取
// Workflow Type，不再手写字符串；Workflow 代码里用不了变量，用同时生成的常量 XWorkflowType。
type Workflow struct {
	workflowType string
}

// NewWorkflow 返回 Workflow Type 是 workflowType 的定义，供生成代码使用。
func NewWorkflow(workflowType string) Workflow { return Workflow{workflowType: workflowType} }

// Type 返回注解里的 Workflow Type。
func (w Workflow) Type() string { return w.workflowType }

// Registrar 登记一份产物 JSON 原文。
//
// Worker 经它连接的 Server 登记定义，作者不需要实现或配置它。
type Registrar interface {
	// RegisterWorkflowJSON 登记 workflowJSON 并返回它的内容版本：新内容首次出现时成为 latest，
	// 同一内容重复登记保持 latest。
	RegisterWorkflowJSON(ctx context.Context, namespace string, workflowJSON []byte) (version string, err error)
}
