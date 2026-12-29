package bizprobe

import (
	"github.com/donutnomad/tenuto/internal/bizprobe/semtest"
	"testing"
	"time"
)

// TestBizSDKDependentDifferential 覆盖调用 SDK 定义标记的业务 Workflow：原生侧调用 workflow.Now、
// workflow.NewApplicationError 会 panic，期望值按 Go 的规则单独算出（BizTime 的 workflow.Now 取 Started 事件的时间，
// BizErrorWrap 按 fmt.Errorf 与 Temporal ApplicationError.Error() 只返回 message），解释器经冷重放与 sticky 各执行一次。
func TestBizSDKDependentDifferential(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, input, want string
	}{
		{"BizErrorWrap", bizOrderInput, runNative(t, BizErrorWrap, bizOrderInput)},
		{"BizErrorWrap", `{"Order": {"ID": "o", "Lines": [{"SKU": "z", "Qty": 0}]}}`, "error: order o line 0: line z: qty 0 must be positive"},
		{"BizErrorWrap", `{"Order": {"ID": "o", "Lines": [{"SKU": "z", "Qty": 1, "Cents": -1}]}}`, semtest.CanonicalJSON(BizOut{Text: "app:order o line 0: negative price"})},
		{"BizTime", bizOrderInput, semtest.CanonicalJSON(BizTimeCalc(time.Date(2026, 11, 27, 8, 0, 0, 0, time.UTC)))},
	} {
		w := newBizWorld(t, tc.name, tc.input)
		w.wft()
		w.check(tc.name, tc.want)
	}
}
