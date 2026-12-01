package engine

import (
	"context"
	"time"
)

// DefaultReconcileFullScanInterval 是全量补偿的默认间隔。
const DefaultReconcileFullScanInterval = 10 * time.Minute

// Reconciler 是全量补偿循环：每隔 FullScanInterval 做一次全量补偿（DispatchPendingTasks：给早于投递意图的版本留下的
// 待领取任务补行、审计漏调度的 WFT、兜底没有到期索引的崩溃窗口），再删除到期超过一天的 Activity Worker 路由。到期事项
// 与任务的投递、补投都不在这里，由 DueScanner 负责。Server 应用（MySQL 后端经 leader 选主，锁名 workflow:reconciler）与
// 内嵌的 assembly.Engine 共用它。
type Reconciler struct {
	Server           *Server
	FullScanInterval time.Duration
}

func (Reconciler) Name() string { return "workflow-reconciler" }

// Start 运行全量补偿循环，ctx 取消后返回。
func (r Reconciler) Start(ctx context.Context) error {
	interval := r.FullScanInterval
	if interval <= 0 {
		interval = DefaultReconcileFullScanInterval
	}
	runEvery(ctx, interval, r.reconcileAll)
	return nil
}

// runEvery 每隔 interval 调用一次 fn，直到 ctx 取消；fn 运行超过 interval 时跳过错过的节拍。
func runEvery(ctx context.Context, interval time.Duration, fn func(context.Context)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			fn(ctx)
		}
	}
}

// reconcileAll 给缺少投递意图的待领取任务补行，逐页批量检查全部 Running Run，兜底没有到期索引的崩溃窗口（子 Run
// 补建、终态写回、父关闭策略、子 Run 取消请求补发），再删除到期超过一天的 Activity Worker 路由。
func (r Reconciler) reconcileAll(ctx context.Context) {
	started := r.Server.clock.Now()
	result, err := r.Server.DispatchPendingTasks(ctx)
	if err != nil {
		r.Server.logger.Error("workflow full reconciliation incomplete", "err", err)
	}
	if purged, err := r.Server.PurgeExpiredActivityWorkerVersions(); err != nil {
		r.Server.logger.Error("purge expired activity worker versions failed", "err", err)
	} else if purged > 0 {
		r.Server.logger.Info("expired activity worker versions purged", "rows", purged)
	}
	r.Server.logger.Info("workflow full reconciliation finished",
		"duration", r.Server.clock.Now().Sub(started),
		"ensured_workflow_task_intents", result.WorkflowTasks,
		"ensured_activity_task_intents", result.ActivityTasks)
}
