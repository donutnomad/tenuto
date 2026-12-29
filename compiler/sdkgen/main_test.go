package sdkgen

import (
	"os"
	"testing"
)

// 用例并行时同时有很多 go list 子进程，限制每个子进程的线程数，免得互相抢 CPU。测试进程自己不受影响。
func TestMain(m *testing.M) {
	_ = os.Setenv("GOMAXPROCS", "3")
	os.Exit(m.Run())
}
