package sdkgen

import "testing"

// 同一段源码被改写两次时报错，不拼出错误的源码；同一位置的插入与替换、首尾相接的改写不算重叠。
func TestApplySourceEditsRejectsOverlap(t *testing.T) {
	t.Parallel()
	src := []byte("call(a, b)")
	got, err := applySourceEdits(src, []sourceEdit{{start: 5, end: 6, text: "x"}, {start: 5, end: 5, text: "F: "}, {start: 6, end: 8, text: "; "}})
	if err != nil || string(got) != "call(F: x; b)" {
		t.Fatalf("got %q, %v", got, err)
	}
	for _, edits := range [][]sourceEdit{
		{{start: 0, end: 10, text: "y"}, {start: 5, end: 6, text: "x"}},
		{{start: 5, end: 6, text: "x"}, {start: 5, end: 6, text: "x"}},
	} {
		if got, err := applySourceEdits(src, edits); err == nil {
			t.Errorf("overlapping edits produced %q", got)
		}
	}
}
