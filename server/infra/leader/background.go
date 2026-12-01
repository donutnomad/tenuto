package leaderinfra

import (
	"fmt"
	"time"

	leader "github.com/donutnomad/dbleader"
	"github.com/donutnomad/tenuto/server/infra/db"
)

// 后台任务共用 tenuto_leader_lock 表，各用一个 lock_name。
const (
	retentionGCLeaderLockName = "workflow:gc-scanner"
	retentionGCLeaseTTL       = 30 * time.Second
	retentionGCHeartbeat      = 10 * time.Second

	reconcilerLeaderLockName = "workflow:reconciler"
	reconcilerLeaseTTL       = 30 * time.Second
	reconcilerHeartbeat      = 10 * time.Second

	// 到期扫描的租约比全量补偿短：leader 切换期间到期事项与投递意图最多晚一个 TTL 加一个扫描间隔。
	// 锁名带 -v2：上一版本的扫描器（锁名 workflow:due-scanner）只补投投递意图、不触发到期事项。滚动升级期间若沿用同一个
	// 锁名，旧副本持有它时没有任何副本触发到期事项；换锁名后新旧扫描器各选各的 leader，新版本的扫描器只要有一个新副本
	// 就在运行，并存期间同一行投递意图至多多投一份（领取时按 state 丢弃）。
	dueScannerLeaderLockName = "workflow:due-scanner-v2"
	dueScannerLeaseTTL       = 10 * time.Second
	dueScannerHeartbeat      = 3 * time.Second

	batchDriverLeaderLockName = "workflow:batch-driver"
	batchDriverLeaseTTL       = 15 * time.Second
	batchDriverHeartbeat      = 5 * time.Second
)

// StartRetentionGC 启动 retention GC 扫描器（仅 gorm 模式调用）。
// task 是应用入口构造的回收任务，只有 leader 实例运行。
//
// 用 dbleader 选主而非行锁抢占（SELECT ... FOR UPDATE SKIP LOCKED）：GC 是低频后台清理，
// 不需要多副本并行度，单一 leader 更简单。
func StartRetentionGC(task leader.LeaderTask, db db.DB, nodeAddr string) (*Manager, error) {
	return startLeaderTask(retentionGCLeaderLockName, task, db, nodeAddr, retentionGCLeaseTTL, retentionGCHeartbeat)
}

// StartReconciler 启动全量补偿（仅 gorm 模式调用）：只有 leader 实例运行 task。
func StartReconciler(task leader.LeaderTask, db db.DB, nodeAddr string) (*Manager, error) {
	return startLeaderTask(reconcilerLeaderLockName, task, db, nodeAddr, reconcilerLeaseTTL, reconcilerHeartbeat)
}

// StartDueScanner 启动到期扫描（仅 gorm 模式调用）：只有 leader 实例运行 task。锁名与全量补偿不同，两者各选各的
// leader；滚动升级期间上一版本副本竞争的是旧锁名 workflow:due-scanner，不与本版本的扫描器争锁。
func StartDueScanner(task leader.LeaderTask, db db.DB, nodeAddr string) (*Manager, error) {
	return startLeaderTask(dueScannerLeaderLockName, task, db, nodeAddr, dueScannerLeaseTTL, dueScannerHeartbeat)
}

// StartBatchDriver 启动批量操作驱动（仅 gorm 模式调用）：只有 leader 实例处理批量操作。
// 租约切换瞬间可能有两个 leader，批量操作记录的 version 乐观锁让落后的一方在保存进度时停下。
func StartBatchDriver(task leader.LeaderTask, db db.DB, nodeAddr string) (*Manager, error) {
	return startLeaderTask(batchDriverLeaderLockName, task, db, nodeAddr, batchDriverLeaseTTL, batchDriverHeartbeat)
}

// Manager 是一个已启动的 leader 任务。
type Manager struct{ *leader.Manager }

// Stop 先停止 task 并等它退出，再释放 leader 锁（dbleader 的 Stop 只取消选主循环，锁要等 TTL 到期）。
// 锁在 task 退出之后释放，接任方开始运行时旧 task 已经停下。
func (m *Manager) Stop() {
	m.Manager.Stop()
	m.Offline()
}

// startLeaderTask 以 lockName 选主并启动 task。调用方在停止 Server 之前调用返回值的 Stop()。
// nodeAddr 是本节点唯一的 host:port；空串会让多个实例的 CAS 无法区分彼此。
func startLeaderTask(lockName string, task leader.LeaderTask, db db.DB, nodeAddr string, leaseTTL, heartbeat time.Duration) (*Manager, error) {
	if nodeAddr == "" {
		return nil, fmt.Errorf("%s: node address must be a unique host:port", lockName)
	}
	lockStore := leader.NewMysqlLockStore(db, scheduleLeaderLockTable)
	mgr := leader.NewManager(lockStore, lockName, nodeAddr, []leader.LeaderTask{task},
		leader.WithLeaseTTL(leaseTTL), leader.WithHeartbeat(heartbeat))
	mgr.Start()
	return &Manager{Manager: mgr}, nil
}
