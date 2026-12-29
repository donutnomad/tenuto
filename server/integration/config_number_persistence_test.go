package integration

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/server/app/assembly"
	"github.com/donutnomad/tenuto/server/biz/domain/definition"
	"github.com/donutnomad/tenuto/server/infra/memory"
	"github.com/donutnomad/tenuto/server/infra/persistence/mysqltest"
)

// Workflow 配置里超过 2^53 的数字字面量从 MySQL 读回后不变，经 workflow.json 登记时同样不变。
func TestWorkflowConfigLargeIntegerLiteralSurvivesStorage(t *testing.T) {
	t.Parallel()
	mysqltest.Require(t)
	reopen := newReopenableWorkflowStores(t)
	server := assembly.NewServer(assembly.Options{
		Stores: reopen(), WorkflowQueue: memory.NewTaskQueue(8), ActivityRouter: memory.NewActivityQueueRouter(8),
	})
	t.Cleanup(server.Stop)
	config := func(workflowType string) *program.WorkflowConfig {
		return &program.WorkflowConfig{Type: workflowType, Program: program.NewWLangProgram([]any{
			map[string]any{"return": map[string]any{"literal": map[string]any{"type": "int64", "value": int64(9007199254740993)}}},
		})}
	}
	// 另开一个 Store 读取：内容缓存为空，读到的是数据库里的值。
	assertStored := func(workflowType, version string) {
		t.Helper()
		loaded, err := reopen().Configs.GetWorkflowConfig(definition.WorkflowConfigRef{Namespace: "default", WorkflowType: workflowType, Version: version})
		if err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(loaded.Program.Program)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(data), "9007199254740993") {
			t.Errorf("%s: stored program = %s, want the literal 9007199254740993", workflowType, data)
		}
	}

	ref, err := server.Definitions().RegisterWorkflowInNamespace("default", config("num-direct"))
	if err != nil {
		t.Fatal(err)
	}
	assertStored("num-direct", ref.Version)

	want, err := program.WorkflowConfigVersion(config("num-json"))
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(config("num-json"))
	if err != nil {
		t.Fatal(err)
	}
	version, err := server.Definitions().RegisterWorkflowJSON(t.Context(), "default", data)
	if err != nil {
		t.Fatal(err)
	}
	if version != want {
		t.Errorf("RegisterWorkflowJSON version = %s, want %s", version, want)
	}
	assertStored("num-json", version)
}
