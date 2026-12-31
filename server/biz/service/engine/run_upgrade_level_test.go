package engine_test

import (
	"context"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol"
	historypkg "github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/definition"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/biz/service/engine"
)

// registerGeneratedWorkflowAt 与 registerGeneratedWorkflow 相同，按 lang 指定的语义级别生成。
func registerGeneratedWorkflowAt(t *testing.T, server *engine.Server, workflowType, source, policy, lang string) definition.WorkflowConfigRef {
	t.Helper()
	generated, err := sdkgen.GenerateFromSource([]byte(source), sdkgen.Options{
		WorkflowType: workflowType, Name: workflowType, FuncName: "Flow", Filename: "flow.go", Lang: lang,
	})
	if err != nil {
		t.Fatal(err)
	}
	workflow := generated.Workflow
	workflow.Policy = policy
	ref, err := server.Definitions().RegisterWorkflowInNamespace(protocol.DefaultNamespace, workflow)
	if err != nil {
		t.Fatal(err)
	}
	return ref
}

// D8：AutoUpgrade 不跨语义级别。v1 的 Run 遇到 latest 是 v2 的内容时按 Pinned 对待：留在 v1 内容上完成，不暂停、
// 不失败；新启动的 Run 用 latest（v2）。
func TestAutoUpgradeDoesNotCrossSemanticsLevel(t *testing.T) {
	t.Parallel()
	server, mgr, activities := newUpgradeReplayServer(t)
	ctx := context.Background()
	workflowID := "upgrade-level"

	refV1 := registerGeneratedWorkflowAt(t, server, workflowID, upgradeSourceA, execution.RunPolicyAutoUpgrade, program.WLangLanguageV1)
	runID, err := startedRunID(server.StartWorkflow(ctx, "", workflowID, workflowID, "", nil))
	if err != nil {
		t.Fatal(err)
	}
	completeByType(t, server, activities, "activities.Step1")
	completeByType(t, server, activities, "activities.Step2")

	refV2 := registerGeneratedWorkflowAt(t, server, workflowID, upgradeSourceB, execution.RunPolicyAutoUpgrade, program.WLangLanguageV2)
	if refV2.Version == refV1.Version {
		t.Fatal("v2 content version must differ from v1")
	}
	// 旧 Run 继续按 v1 内容走完：步骤 3，不是 v2 内容里的步骤 6。
	completeByType(t, server, activities, "activities.Step3")
	completeByType(t, server, activities, "activities.Step4")
	waitForRunStatus(t, server, runID, historypkg.StatusCompleted)

	run, err := mgr.Get(runID)
	if err != nil {
		t.Fatal(err)
	}
	if run.WorkflowConfigVersion != refV1.Version || run.ConfigError != "" || run.UpgradeError != "" {
		t.Fatalf("run version = %q (want v1 %q), config error %q, upgrade error %q", run.WorkflowConfigVersion, refV1.Version, run.ConfigError, run.UpgradeError)
	}

	// 新 Run 用 latest（v2 内容）。
	newRunID, err := startedRunID(server.StartWorkflow(ctx, "", workflowID, workflowID, "", nil))
	if err != nil {
		t.Fatal(err)
	}
	completeByType(t, server, activities, "activities.Step1")
	completeByType(t, server, activities, "activities.Step2")
	completeByType(t, server, activities, "activities.Step6")
	completeByType(t, server, activities, "activities.Step4")
	waitForRunStatus(t, server, newRunID, historypkg.StatusCompleted)
	newRun, err := mgr.Get(newRunID)
	if err != nil {
		t.Fatal(err)
	}
	if newRun.WorkflowConfigVersion != refV2.Version {
		t.Fatalf("new run version = %q, want v2 %q", newRun.WorkflowConfigVersion, refV2.Version)
	}
}

// 运行中的 Run 不原地跨语义级别，与策略来源无关：set-policy auto_upgrade 之后仍留在当前内容上完成。
func TestSetPolicyAutoUpgradeDoesNotCrossSemanticsLevel(t *testing.T) {
	t.Parallel()
	server, mgr, activities := newUpgradeReplayServer(t)
	ctx := context.Background()
	workflowID := "upgrade-level-explicit"

	refV1 := registerGeneratedWorkflowAt(t, server, workflowID, upgradeSourceA, execution.RunPolicyAutoUpgrade, program.WLangLanguageV1)
	runID, err := startedRunID(server.StartWorkflow(ctx, "", workflowID, workflowID, "", nil))
	if err != nil {
		t.Fatal(err)
	}
	completeByType(t, server, activities, "activities.Step1")
	completeByType(t, server, activities, "activities.Step2")
	completeByType(t, server, activities, "activities.Step3")

	registerGeneratedWorkflowAt(t, server, workflowID, upgradeSourceB, execution.RunPolicyAutoUpgrade, program.WLangLanguageV2)
	run, err := server.SetRunPolicy(ctx, "", runID, execution.RunPolicyAutoUpgrade)
	if err != nil {
		t.Fatal(err)
	}
	if run.PolicySource != execution.PolicySourceRunOverride {
		t.Fatalf("policy source = %q, want run_override", run.PolicySource)
	}
	completeByType(t, server, activities, "activities.Step4")
	waitForRunStatus(t, server, runID, historypkg.StatusCompleted)

	run, err = mgr.Get(runID)
	if err != nil {
		t.Fatal(err)
	}
	if run.WorkflowConfigVersion != refV1.Version || run.ConfigError != "" {
		t.Fatalf("run version = %q (want v1 %q), config error %q", run.WorkflowConfigVersion, refV1.Version, run.ConfigError)
	}
}

const continueLevelSourceV1 = `package flows

import (
	"time"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
	"example.com/app/activities"
)

func Flow(ctx workflow.Context) error {
	var one map[string]any
	if err := workflow.ExecuteActivity(ctx, activities.Step1, nil, workflow.ActivityOptions{StartToCloseTimeout: time.Minute}).Get(ctx, &one); err != nil {
		return err
	}
	return workflow.ContinueAsNew(ctx, "upgrade-level-can", nil)
}
`

const continueLevelSourceV2 = `package flows

import (
	"time"
	workflow "github.com/donutnomad/tenuto/sdk/workflow"
	"example.com/app/activities"
)

func Flow(ctx workflow.Context) error {
	var six map[string]any
	return workflow.ExecuteActivity(ctx, activities.Step6, nil, workflow.ActivityOptions{StartToCloseTimeout: time.Minute}).Get(ctx, &six)
}
`

// continue-as-new 新建的 Run 是全新 History，按 latest 选版，可以是另一个语义级别；旧 Run 在自己的 WFT 边界不跨级别。
func TestContinueAsNewRunUsesLatestSemanticsLevel(t *testing.T) {
	t.Parallel()
	server, mgr, activities := newUpgradeReplayServer(t)
	ctx := context.Background()
	workflowID := "upgrade-level-can"

	refV1 := registerGeneratedWorkflowAt(t, server, workflowID, continueLevelSourceV1, execution.RunPolicyAutoUpgrade, program.WLangLanguageV1)
	runID, err := startedRunID(server.StartWorkflow(ctx, "", workflowID, workflowID, "", nil))
	if err != nil {
		t.Fatal(err)
	}
	refV2 := registerGeneratedWorkflowAt(t, server, workflowID, continueLevelSourceV2, execution.RunPolicyAutoUpgrade, program.WLangLanguageV2)
	completeByType(t, server, activities, "activities.Step1")

	waitForRunStatus(t, server, runID, historypkg.StatusContinuedAsNew)
	old, err := mgr.Get(runID)
	if err != nil {
		t.Fatal(err)
	}
	if old.WorkflowConfigVersion != refV1.Version {
		t.Fatalf("old run version = %q, want v1 %q", old.WorkflowConfigVersion, refV1.Version)
	}
	next := waitForNewCurrentRunForTest(t, mgr, "default", workflowID, runID, 30*time.Second)
	if next.WorkflowConfigVersion != refV2.Version {
		t.Fatalf("continued run version = %q, want v2 %q", next.WorkflowConfigVersion, refV2.Version)
	}
	completeByType(t, server, activities, "activities.Step6")
	waitForRunStatus(t, server, next.ID, historypkg.StatusCompleted)
}
