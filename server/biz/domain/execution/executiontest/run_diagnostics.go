package executiontest

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/donutnomad/tenuto/server/biz/domain/execution"
)

// RunDiagnosticsContract 固定 config_error 与 upgrade_error 的写入：超过列宽（1024 字符）的原因按字符截断后写入，
// 读回与写入一致；同一原因再次写入时 Run 没有改动。
func RunDiagnosticsContract(t *testing.T, newManager func(t *testing.T) execution.ExecutionManager) {
	reasons := map[string]string{
		"ascii":        strings.Repeat("x", 3000),
		"multibyte":    strings.Repeat("载荷不兼容🙂", 600),
		"invalid utf8": strings.Repeat("bad \xff\xfe byte ", 300),
		"short":        "contract mismatch",
	}
	fields := map[string]struct {
		record func(run *execution.Run, reason string) bool
		read   func(run *execution.Run) string
	}{
		"config_error": {
			func(run *execution.Run, reason string) bool { return run.MarkConfigError(reason) },
			func(run *execution.Run) string { return run.ConfigError },
		},
		"upgrade_error": {
			func(run *execution.Run, reason string) bool {
				return run.RecordUpgradeFailure("v2", 2, "workflow_worker_unhandled_failure", reason)
			},
			func(run *execution.Run) string { return run.UpgradeError },
		},
	}
	for field, f := range fields {
		for name, reason := range reasons {
			t.Run(field+"/"+name, func(t *testing.T) {
				manager := newManager(t)
				const runID = "run-diagnostics"
				createContractRun(t, manager, runID)
				record := func() (changed bool) {
					inTx(t, manager, func(tx execution.ExecutionTx) error {
						run, err := tx.GetRunForUpdate(runID)
						if err != nil {
							return err
						}
						if changed = f.record(run, reason); !changed {
							return nil
						}
						return tx.UpdateRun(run)
					})
					return changed
				}
				if !record() {
					t.Fatal("first write reported no change")
				}
				run, err := manager.Get(runID)
				if err != nil {
					t.Fatal(err)
				}
				got := f.read(run)
				if !utf8.ValidString(got) {
					t.Fatalf("stored text is not valid UTF-8: %q", got)
				}
				switch n := utf8.RuneCountInString(got); {
				case name == "short":
					if !strings.Contains(got, reason) {
						t.Fatalf("stored %q, want it to contain %q", got, reason)
					}
				case n != 1024 || !strings.HasSuffix(got, "..."):
					t.Fatalf("stored %d characters ending %q, want 1024 ending in ...", n, got[len(got)-12:])
				}
				if record() {
					t.Fatal("writing the same reason again reported a change")
				}
			})
		}
	}
}
