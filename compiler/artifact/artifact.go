// Package artifact 加载 `tenuto-workflow-gen` 产出的产物，并封装两个注册入口。
//
// 每个包一份产物 `_wl.gz`：gzip 压缩的 JSON 数组，每条 @Workflow 一个元素，程序与 Activity 契约
// （`activities` 字段）都在其中。校验失败的错误里带文件名，便于直接定位到出错的那份产物。
package artifact

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	programpkg "github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/sdk/registration"
)

// Artifacts 是一条 Workflow 产物的强类型视图。
type Artifacts struct {
	Dir string
	// Workflow 是 runtime 接受的 WorkflowConfig bundle；Activity 契约在 Workflow.Activities。
	Workflow *programpkg.WorkflowConfig
	// ContentVersion 是产物的内容版本，与服务端登记后报告的版本相同
	// （program.WorkflowConfigVersion）。
	ContentVersion string
}

// LoadDir 读取并校验一个包目录里的产物，包里有且只有一条 Workflow。多条时用 LoadFile。
func LoadDir(dir string) (Artifacts, error) {
	path := filepath.Join(dir, registration.PackageArtifactFile)
	workflows, err := LoadFile(path)
	if err != nil {
		return Artifacts{}, err
	}
	if len(workflows) != 1 {
		return Artifacts{}, fmt.Errorf("%s 里有 %d 条 Workflow，LoadDir 只读一条的产物", path, len(workflows))
	}
	return workflows[0], nil
}

// LoadFile 读取并校验一个产物文件里的全部 Workflow，顺序与文件相同。以前的 workflow.json 与 .json.gz 也能读。
func LoadFile(path string) ([]Artifacts, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("读取 %s 失败: %w", path, err)
	}
	workflows, err := registration.DecodeArtifacts(path, data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	loaded := make([]Artifacts, 0, len(workflows))
	for _, raw := range workflows {
		workflow := &programpkg.WorkflowConfig{}
		if err := json.Unmarshal(raw, workflow); err != nil {
			return nil, fmt.Errorf("%s: JSON 解析失败: %w", path, err)
		}
		if workflow.Type == "" {
			return nil, fmt.Errorf("%s: workflow type 为空", path)
		}
		version, err := programpkg.WorkflowConfigVersion(workflow)
		if err != nil {
			return nil, err
		}
		loaded = append(loaded, Artifacts{Dir: filepath.Dir(path), Workflow: workflow, ContentVersion: version})
	}
	return loaded, nil
}
