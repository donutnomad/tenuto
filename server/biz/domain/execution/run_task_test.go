package execution

import (
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestRunTaskErrorKeepsWholeRunes(t *testing.T) {
	if got := RunTaskError("short"); got != "short" {
		t.Fatalf("RunTaskError(short) = %q", got)
	}
	// 「错」占 3 字节：MaxRunTaskErrorBytes 落在字符中间时退回到字符边界。
	msg := strings.Repeat("错", MaxRunTaskErrorBytes)
	got := RunTaskError(msg)
	if len(got) > MaxRunTaskErrorBytes || len(got) < MaxRunTaskErrorBytes-2 || !utf8.ValidString(got) {
		t.Fatalf("RunTaskError kept %d bytes, valid UTF-8 %v", len(got), utf8.ValidString(got))
	}
}

// 补投等待从 RunTaskRedeliveryBase 起按投递次数翻倍，最长 MaxRunTaskRedeliveryWait。
func TestRunTaskRedeliveryWaitDoublesUpToCap(t *testing.T) {
	base := RunTaskRedeliveryBase
	for _, tc := range []struct {
		deliveries int
		want       time.Duration
	}{
		{0, base}, {1, base}, {2, 2 * base}, {3, 4 * base}, {7, 64 * base}, {8, MaxRunTaskRedeliveryWait}, {1 << 30, MaxRunTaskRedeliveryWait},
	} {
		if got := RunTaskRedeliveryWait(tc.deliveries); got != tc.want {
			t.Errorf("RunTaskRedeliveryWait(%d) = %v, want %v", tc.deliveries, got, tc.want)
		}
	}
}
