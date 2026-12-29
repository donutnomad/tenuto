package engine

import (
	"context"
	"testing"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/program/programtest"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// continue-as-new 换 Workflow Type 时，来自定义的策略、目标 Worker 与 original 内容版本按新类型的定义取值，
// set-policy 设置的策略保留；类型不变时三者沿用旧 Run。
func TestContinueAsNewTakesDefinitionValuesOfNewWorkflowType(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                   string
		nextType               string
		override               string
		wantPolicy, wantSource string
		wantTarget             string
		inherited              bool
	}{
		{name: "new type", nextType: "can-b", wantPolicy: execution.RunPolicyAutoUpgrade, wantSource: execution.PolicySourceDefinition, wantTarget: "worker-b"},
		{name: "new type keeps override", nextType: "can-b", override: execution.RunPolicyPinned, wantPolicy: execution.RunPolicyPinned, wantSource: execution.PolicySourceRunOverride, wantTarget: "worker-b"},
		{name: "same type", nextType: "can-a", wantPolicy: execution.RunPolicyPinned, wantSource: execution.PolicySourceDefinition, wantTarget: "worker-a", inherited: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, mgr := newServerForTest(t)
			for _, identity := range []string{"worker-a", "worker-b"} {
				if err := srv.RegisterActivityWorkerVersion(context.Background(), protocol.ActivityWorkerVersion{
					Identity: identity, BuildID: "build-1", TaskQueues: []string{"q"}, ActivityTypes: []string{"noop"},
				}); err != nil {
					t.Fatal(err)
				}
			}
			register := func(wf *program.WorkflowConfig) string {
				ref, err := srv.Definitions().RegisterWorkflowInNamespace(protocol.DefaultNamespace, wf)
				if err != nil {
					t.Fatal(err)
				}
				return ref.Version
			}
			bVersion := register(&program.WorkflowConfig{Type: "can-b", Policy: execution.RunPolicyAutoUpgrade, TargetWorkerIdentity: "worker-b", Program: programtest.Noop()})
			runID := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: "can-a", Policy: execution.RunPolicyPinned, TargetWorkerIdentity: "worker-a", Program: programtest.Noop()})
			old := mustRun(t, mgr, runID)
			// 同一类型发布一个声明了别的值的新版本：类型不变时它们不影响接续 Run。
			register(&program.WorkflowConfig{Type: "can-a", Version: "v2", Policy: execution.RunPolicyAutoUpgrade, TargetWorkerIdentity: "worker-b", Program: programtest.Noop()})
			if tc.override != "" {
				if _, err := srv.SetRunPolicy(context.Background(), protocol.DefaultNamespace, runID, tc.override); err != nil {
					t.Fatal(err)
				}
			}
			completeWFTWithCommands(t, srv, mgr, runID, history.Command{Type: history.CmdContinueAsNew, WorkflowType: tc.nextType, Input: map[string]any{}})
			currentID, err := mgr.GetCurrentRunID(protocol.DefaultNamespace, old.WorkflowID)
			if err != nil || currentID == runID {
				t.Fatalf("current run = %q, %v", currentID, err)
			}
			next := mustRun(t, mgr, currentID)
			wantOriginal := bVersion
			if tc.inherited {
				wantOriginal = old.OriginalWorkflowConfigVersion
			}
			if next.Policy != tc.wantPolicy || next.PolicySource != tc.wantSource || next.TargetWorkerIdentity != tc.wantTarget || next.OriginalWorkflowConfigVersion != wantOriginal {
				t.Fatalf("next run policy=%q source=%q target=%q original=%q; want %q %q %q %q",
					next.Policy, next.PolicySource, next.TargetWorkerIdentity, next.OriginalWorkflowConfigVersion,
					tc.wantPolicy, tc.wantSource, tc.wantTarget, wantOriginal)
			}
		})
	}
}
