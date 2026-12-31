package tenutotest

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// stallInterval 与 stallTicks 是判定时间停住的实际时长：连续这么多个节拍没有任何进展。数节拍而不量时长，
	// 进程在调试器里停住时节拍也不累积。
	stallInterval = time.Second
	stallTicks    = 30
)

// stallGuard 发现测试里的时间停住。气泡里有 goroutine 在等网络时 synctest 不推进时间，go test 要到超时才结束，
// 不给任何线索。它运行在气泡外；气泡里的东西从外面取消不了（关闭气泡内的 channel 是 fatal error），所以只能 panic。
type stallGuard struct {
	progress atomic.Int64

	mu sync.Mutex
	// real 是执行过真实实现的 Activity Type。
	real []string
}

// beat 记一次进展。
func (g *stallGuard) beat() { g.progress.Add(1) }

// ran 记下一个执行过真实实现的 Activity Type。
func (g *stallGuard) ran(activityType string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !slices.Contains(g.real, activityType) {
		g.real = append(g.real, activityType)
	}
}

// watch 在 done 关闭前盯着进展。它不能碰气泡里的 channel、定时器与 WaitGroup。
func (g *stallGuard) watch(done <-chan struct{}) {
	ticker := time.NewTicker(stallInterval)
	defer ticker.Stop()
	last, idle := g.progress.Load(), 0
	for {
		select {
		case <-done:
			return
		case <-ticker.C:
		}
		if now := g.progress.Load(); now != last {
			last, idle = now, 0
			continue
		}
		if idle++; idle >= stallTicks {
			panic(g.message())
		}
	}
}

// message 写出时间停住的常见原因与改法。
func (g *stallGuard) message() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	suspects := "No real Activity has run yet: look at servers, clients and connections created inside the callback."
	if len(g.real) > 0 {
		suspects = fmt.Sprintf("Real Activities executed so far: %s. They are the usual cause: replace them with\n"+
			"env.OnActivity / env.OnActivityType.", strings.Join(g.real, ", "))
	}
	return fmt.Sprintf(`tenutotest: the test clock has stopped (no progress for %s of real time).
A goroutine inside the test is waiting on the network or on something else synctest cannot see, for example a
keep-alive HTTP connection, a server started inside the callback, or a gRPC connection.
%s
A Do function that uses the network has the same effect. To call an HTTP server from a test, start it outside
the callback and use http.Transport{DisableKeepAlives: true}.`, time.Duration(stallTicks)*stallInterval, suspects)
}
