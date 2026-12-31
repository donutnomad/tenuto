package tenutotest

import "time"

// SetStallLimit 缩短判定时间停住的时长。只在子进程的场景里调用。
func SetStallLimit(interval time.Duration, ticks int) {
	stallInterval, stallTicks = interval, ticks
}

// BeforeCompletion 让 fn 在每次命令提交给 Server 之前运行。在启动 Workflow 之前调用。
func BeforeCompletion(env *Env, fn func()) { env.beforeCompletion = fn }
