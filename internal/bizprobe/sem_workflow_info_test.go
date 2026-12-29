package bizprobe

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
	"github.com/donutnomad/tenuto/internal/executor/interpreter"
	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol/history"
)

// generateInPackage 把 body 当作本包的一个文件，按包目录生成函数 W。
func generateInPackage(t *testing.T, body, lang string) (sdkgen.Result, error) {
	t.Helper()
	dir, err := filepath.Abs(".")
	if err != nil {
		t.Fatal(err)
	}
	src := "package bizprobe\n\nimport \"github.com/donutnomad/tenuto/sdk/workflow\"\n" + body
	return sdkgen.GenerateFromSource([]byte(src), sdkgen.Options{WorkflowType: "W", FuncName: "W", Dir: dir, Filename: filepath.Join(dir, "in_package.go"), Lang: lang})
}

// workflow.Info 是 protocol 包类型的别名：按包目录生成时它的方法与字段都可用，可以传给同包函数。
func TestWorkflowInfoInPackageMode(t *testing.T) {
	t.Parallel()
	const body = `
func large(info workflow.Info) bool { return info.GetCurrentHistorySize() >= 100 }

func W(ctx workflow.Context, in BizFlowIn) (BizFlowOut, error) {
	info := workflow.GetInfo(ctx)
	out := BizFlowOut{N: int(info.GetCurrentHistoryLength()), Amount: info.CurrentHistorySize}
	if workflow.GetInfo(ctx).GetCurrentHistoryLength() > 2 && large(info) {
		out.Text = "large"
	}
	if info.GetContinueAsNewSuggested() {
		out.Text += " suggested"
	}
	return out, nil
}
`
	for _, lang := range []string{program.WLangLanguageV1, program.WLangLanguageV2} {
		result, err := generateInPackage(t, body, lang)
		if err != nil {
			t.Fatalf("%s: %v", lang, err)
		}
		for _, suggested := range []bool{false, true} {
			started := history.NewWorkflowTaskStartedEvent(2, "w", "b", 0)
			started.WorkflowTaskStarted.HistoryEventCount, started.WorkflowTaskStarted.HistorySizeBytes = 3, 100
			want := "large"
			if suggested {
				started.WorkflowTaskStarted.ContinueAsNewReasons = []history.ContinueAsNewReason{history.ContinueAsNewReasonHistorySizeBytes}
				want = "large suggested"
			}
			events := []history.Event{history.NewWorkflowStartedEvent(map[string]any{}, "", "", "", "", 0), history.NewWorkflowTaskScheduledEvent(0), started}
			for i := range events {
				events[i].ID = int64(i + 1)
			}
			commands, err := interpreter.NewWorkflowExecutor(result.Workflow, events).Execute()
			if err != nil {
				t.Fatalf("%s: %v", lang, err)
			}
			out := commands[len(commands)-1].Output
			if got := fmt.Sprintf("%v %v %v", out["Text"], out["N"], out["Amount"]); got != want+" 3 100" {
				t.Fatalf("%s: output = %v, want %s 3 100", lang, out, want)
			}
		}
	}
}

// 解释器读不了的部分在生成时报错。
func TestWorkflowInfoReasonsFailGeneration(t *testing.T) {
	t.Parallel()
	for name, expr := range map[string]string{
		"field":  "len(info.ContinueAsNewReasons)",
		"method": "len(info.GetContinueAsNewReasons())",
	} {
		_, err := generateInPackage(t, `
func W(ctx workflow.Context, in BizFlowIn) (BizFlowOut, error) {
	info := workflow.GetInfo(ctx)
	return BizFlowOut{N: `+expr+`}, nil
}
`, program.WLangLanguageV1)
		if err == nil || !strings.Contains(err.Error(), "GetContinueAsNewSuggested") {
			t.Errorf("%s: err = %v, want a hint to use GetContinueAsNewSuggested", name, err)
		}
	}
}
