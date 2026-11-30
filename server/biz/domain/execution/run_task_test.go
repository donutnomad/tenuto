package execution

import (
	"strings"
	"testing"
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
