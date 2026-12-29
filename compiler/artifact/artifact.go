// Package artifact 加载 `tenuto-workflow-gen` 产出的 JSON 产物，并封装两个注册入口。
//
// 产物目录里每条 Workflow 一个 JSON：只有一条时是 workflow.json，多条时是 workflow.<函数名>.json；程序与
// Activity 契约（`activities` 字段）都在其中。生成时带 -gzip 的产物在文件名后加 .gz。
// 校验失败的错误里带文件名，便于直接定位到出错的那份 JSON。
package artifact

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	programpkg "github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/sdk/registration"
)

// WorkflowFile 是包里只有一条 @Workflow 时的产物文件名。
const WorkflowFile = "workflow.json"

// FuncWorkflowFile 是包里有多条 @Workflow 时 funcName 这一条的产物文件名。
func FuncWorkflowFile(funcName string) string { return "workflow." + funcName + ".json" }

// Artifacts 是一份产物的强类型视图。
type Artifacts struct {
	Dir string
	// Workflow 是 runtime 接受的 WorkflowConfig bundle；Activity 契约在 Workflow.Activities。
	Workflow *programpkg.WorkflowConfig
	// ContentVersion 是产物的内容版本，与服务端登记后报告的版本相同
	// （program.WorkflowConfigVersion）。
	ContentVersion string
}

// LoadDir 读取并校验一个产物目录里的 workflow.json。
func LoadDir(dir string) (Artifacts, error) {
	return LoadFile(filepath.Join(dir, WorkflowFile))
}

// LoadFile 读取并校验一个产物文件，.json 与 .json.gz 均可。
func LoadFile(path string) (Artifacts, error) {
	artifacts := Artifacts{Dir: filepath.Dir(path)}
	name := filepath.Base(path)
	data, err := os.ReadFile(path)
	if err != nil {
		return Artifacts{}, fmt.Errorf("读取 %s 失败: %w", path, err)
	}
	data, err = registration.DecodeArtifact(name, data)
	if err != nil {
		return Artifacts{}, fmt.Errorf("%s: gzip 解压失败: %w", name, err)
	}
	workflow := &programpkg.WorkflowConfig{}
	if err := json.Unmarshal(data, workflow); err != nil {
		return Artifacts{}, fmt.Errorf("%s: JSON 解析失败: %w", name, err)
	}
	if workflow.Type == "" {
		return Artifacts{}, fmt.Errorf("%s: workflow type 为空", path)
	}
	artifacts.Workflow = workflow

	version, err := programpkg.WorkflowConfigVersion(workflow)
	if err != nil {
		return Artifacts{}, err
	}
	artifacts.ContentVersion = version
	return artifacts, nil
}
