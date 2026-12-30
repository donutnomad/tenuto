package app

import (
	"context"
	"encoding/json"
	"fmt"
	"go/token"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/sdk/registration"
)

// registerWorkflowArtifacts 加载启动时配置的生成产物。
//
// 语义与发布协议一致：
//   - 默认只登记内容版本（按 hash 幂等），不切换 latest；旧 Worker 重启不会回退 latest。
//   - Publish=true 时把 latest 指向加载的产物；仅在显式部署/回滚时开启。
//
// 失败直接返回错误并阻止启动：调用方拿到具体文件与原因，保留上一个可用 latest。
func (a *application) registerWorkflowArtifacts(ctx context.Context) error {
	directions := a.cfg.Artifacts.Dirs
	if len(directions) == 0 {
		return nil
	}
	namespace := a.cfg.Artifacts.Namespace
	if namespace == "" {
		namespace = "default"
	}
	registered := 0
	published := 0
	for _, dir := range directions {
		paths, err := findWorkflowArtifacts(dir)
		if err != nil {
			return err
		}
		if len(paths) == 0 {
			return fmt.Errorf("workflow artifacts: no %s under %s", registration.PackageArtifactFile, dir)
		}
		// 先读完整个目录再登记。发布时同一目录里同一个 Workflow Type 有两份产物，其中一份是旧文件，会把 latest 指回旧内容。
		type loadedWorkflow struct {
			path   string
			config *program.WorkflowConfig
		}
		var workflows []loadedWorkflow
		files := map[[2]string]string{}
		for _, path := range paths {
			configs, err := loadWorkflowArtifact(path)
			if err != nil {
				return err
			}
			for _, config := range configs {
				key := [2]string{filepath.Dir(path), config.Type}
				if other, exists := files[key]; exists && a.cfg.Artifacts.Publish {
					return fmt.Errorf("workflow artifacts: %s and %s both define workflow type %q; delete the outdated file", other, path, config.Type)
				}
				files[key] = path
				workflows = append(workflows, loadedWorkflow{path, config})
			}
		}
		for _, loaded := range workflows {
			path, workflow := loaded.path, loaded.config
			if err := ctx.Err(); err != nil {
				return err
			}
			if a.cfg.Artifacts.Publish {
				ref, err := a.server.Definitions().RegisterWorkflowInNamespace(namespace, workflow)
				if err != nil {
					return fmt.Errorf("publish workflow artifact %s: %w", path, err)
				}
				published++
				a.telemetry.Logger.Info("published workflow artifact",
					slog.String("file", path),
					slog.String("workflow_type", ref.WorkflowType),
					slog.String("version", ref.Version),
				)
				continue
			}
			ref, err := a.server.Definitions().RegisterWorkflowArtifactInNamespace(namespace, workflow)
			if err != nil {
				return fmt.Errorf("register workflow artifact %s: %w", path, err)
			}
			registered++
			a.telemetry.Logger.Info("registered workflow artifact",
				slog.String("file", path),
				slog.String("workflow_type", ref.WorkflowType),
				slog.String("version", ref.Version),
			)
		}
	}
	a.telemetry.Logger.Info("workflow artifacts loaded",
		slog.Int("registered", registered),
		slog.Int("published", published),
		slog.String("namespace", namespace),
	)
	return nil
}

// isWorkflowFile 判断文件名是否为生成器的产物文件名：_wl.gz，以及以前的 workflow.json、
// workflow.<Go 标识符>.json 与它们的 .gz 压缩形式。
func isWorkflowFile(name string) bool {
	if name == registration.PackageArtifactFile {
		return true
	}
	name = strings.TrimSuffix(name, ".gz")
	if name == "workflow.json" {
		return true
	}
	rest, prefixed := strings.CutPrefix(name, "workflow.")
	funcName, suffixed := strings.CutSuffix(rest, ".json")
	return prefixed && suffixed && token.IsIdentifier(funcName)
}

func findWorkflowArtifacts(dir string) ([]string, error) {
	info, err := os.Stat(dir)
	if err != nil {
		return nil, fmt.Errorf("workflow artifacts: %w", err)
	}
	if !info.IsDir() {
		if !isWorkflowFile(filepath.Base(dir)) {
			return nil, fmt.Errorf("workflow artifacts: %s is not a directory or a generated %s file", dir, registration.PackageArtifactFile)
		}
		return []string{dir}, nil
	}
	var paths []string
	err = filepath.WalkDir(dir, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		if isWorkflowFile(entry.Name()) {
			paths = append(paths, path)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("workflow artifacts: %w", err)
	}
	return paths, nil
}

// loadWorkflowArtifact 读出一个产物文件里的全部 Workflow。
func loadWorkflowArtifact(path string) ([]*program.WorkflowConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("workflow artifact %s: %w", path, err)
	}
	artifacts, err := registration.DecodeArtifacts(path, data)
	if err != nil {
		return nil, fmt.Errorf("workflow artifact %s: %w", path, err)
	}
	workflows := make([]*program.WorkflowConfig, len(artifacts))
	for i, artifact := range artifacts {
		workflows[i] = &program.WorkflowConfig{}
		if err := json.Unmarshal(artifact, workflows[i]); err != nil {
			return nil, fmt.Errorf("workflow artifact %s: %w", path, err)
		}
		if workflows[i].Type == "" {
			return nil, fmt.Errorf("workflow artifact %s: workflow type is empty", path)
		}
	}
	return workflows, nil
}
