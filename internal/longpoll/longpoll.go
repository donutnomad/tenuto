// Package longpoll 让进程内的调用方放宽 runtime HTTP 长轮询的等待时长。sdk/tenutotest 在假时间里快进，
// 缺省的几十秒长轮询会让几十天的跳过变成几十万次请求。经网络到达的请求带不进这个值，1 分钟上限对它们照常生效。
package longpoll

import (
	"context"
	"time"
)

type key struct{}

// With 返回让长轮询端点等待 wait 的 context，wait 取代请求里的时长与缺省上限。
func With(ctx context.Context, wait time.Duration) context.Context {
	return context.WithValue(ctx, key{}, wait)
}

// From 返回 With 放入的时长。
func From(ctx context.Context) (time.Duration, bool) {
	wait, ok := ctx.Value(key{}).(time.Duration)
	return wait, ok
}
