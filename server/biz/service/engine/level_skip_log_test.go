package engine

import "testing"

// 跨级别跳过的 Warn 对同一 Run 与同一 (当前版本, 候选版本) 只记一次。
func TestFirstLevelSkipLogsOncePerRunAndPair(t *testing.T) {
	t.Parallel()
	var cache payloadCompatCache
	key := levelSkipKey{runID: "r1", current: "a", candidate: "b"}
	if !cache.firstLevelSkip(key) {
		t.Fatal("first skip must be logged")
	}
	if cache.firstLevelSkip(key) {
		t.Fatal("repeated skip must not be logged")
	}
	if !cache.firstLevelSkip(levelSkipKey{runID: "r2", current: "a", candidate: "b"}) {
		t.Fatal("another run must be logged")
	}
	if !cache.firstLevelSkip(levelSkipKey{runID: "r1", current: "a", candidate: "c"}) {
		t.Fatal("another candidate must be logged")
	}
}
