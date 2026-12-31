package worker

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/sdk/activity"
)

func WorkerVersionHeartbeatInterval(interval, ttl time.Duration) time.Duration {
	if interval > 0 {
		return interval
	}
	if ttl > 0 {
		return ttl / 2
	}
	return protocol.DefaultActivityWorkerVersionTTL / 2
}

// RunActivityWorkerVersionRegistry 登记 Worker 的 Activity 路由，之后每个 interval 心跳续期，直到 ctx 结束。
// registered 表示调用方刚同步登记过：此时先心跳一次代替登记，因为登记之后到这里的时间可能已经超过路由 TTL。
// 路由就绪（或 ctx 先结束）时调用一次 ready。
func RunActivityWorkerVersionRegistry(ctx context.Context, logger *slog.Logger, worker protocol.ActivityWorkerVersion, registry ActivityWorkerVersionRegistryAPI, interval time.Duration, registered bool, ready func(error)) {
	if registered {
		registered = renewActivityWorkerVersion(ctx, logger, worker, registry, interval)
	} else {
		registered = registerActivityWorkerVersion(ctx, logger, worker, registry, interval)
	}
	if !registered {
		ready(ctx.Err())
		return
	}
	ready(nil)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !renewActivityWorkerVersion(ctx, logger, worker, registry, interval) {
				return
			}
		}
	}
}

// renewActivityWorkerVersion 心跳续期一次。心跳得到 protocol.ErrActivityWorkerVersionNotRegistered 时（登记在长时间
// 失联后已被 Server 清理）立即重新登记：Worker 是否在线只由它自己的持续上报决定。其他错误记日志，留给下一次心跳。
// 只在重新登记完成之前 ctx 结束时返回 false。
func renewActivityWorkerVersion(ctx context.Context, logger *slog.Logger, worker protocol.ActivityWorkerVersion, registry ActivityWorkerVersionRegistryAPI, interval time.Duration) bool {
	// 一次心跳最多占用一个间隔：连接失效而没有关闭时，下一次心跳换一条连接，路由随之恢复。
	heartbeatCtx, cancel := context.WithTimeout(ctx, interval)
	err := registry.HeartbeatActivityWorkerVersionInNamespace(heartbeatCtx, protocol.NormalizeNamespace(worker.Namespace), worker.Identity, worker.BuildID)
	cancel()
	if err == nil {
		return true
	}
	if !errors.Is(err, protocol.ErrActivityWorkerVersionNotRegistered) {
		logger.Error("heartbeat activity worker version failed", "err", err)
		return true
	}
	logger.Warn("activity worker version is no longer registered; registering again", "err", err)
	return registerActivityWorkerVersion(ctx, logger, worker, registry, interval)
}

// registerActivityWorkerVersion 登记 worker，失败时按 registerRetryBase 起步、每次加倍、不超过 interval 的退避重试，
// 直到成功（返回 true）或 ctx 结束（返回 false）。
func registerActivityWorkerVersion(ctx context.Context, logger *slog.Logger, worker protocol.ActivityWorkerVersion, registry ActivityWorkerVersionRegistryAPI, interval time.Duration) bool {
	delay := min(registerRetryBase, interval)
	for {
		err := registry.RegisterActivityWorkerVersion(ctx, worker)
		if err == nil {
			return true
		}
		logger.Error("register activity worker version failed", "err", err, "retry_in", delay)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}
		delay = min(2*delay, interval)
	}
}

// registerRetryBase 是登记失败后第一次重试前的等待。
const registerRetryBase = time.Second

// NewActivityWorkerVersion 从 Worker 配置和 Activity 注册表生成版本声明，契约取自注册表。
func NewActivityWorkerVersion(opts WorkerOptions, activities *activity.Registry) protocol.ActivityWorkerVersion {
	worker := protocol.ActivityWorkerVersion{
		Namespace:     protocol.NormalizeNamespace(opts.Namespace),
		Identity:      opts.Identity,
		BuildID:       opts.BuildID,
		TaskQueues:    append([]string(nil), opts.ActivityTaskQueues...),
		ActivityTypes: activities.Types(),
		Contracts:     activities.Contracts(),
		Default:       opts.ActivityWorkerVersionDefault,
		Weight:        opts.ActivityWorkerVersionWeight,
	}
	if opts.ActivityWorkerVersionHeartbeatTTL > 0 {
		worker.HeartbeatTTL = opts.ActivityWorkerVersionHeartbeatTTL.String()
	}
	return worker
}
