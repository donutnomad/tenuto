package dispatchrepo

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/server/biz/domain/dispatch"
	"github.com/donutnomad/tenuto/server/infra/persistence/mysqltest"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestMain(m *testing.M) {
	code := m.Run()
	mysqltest.Terminate()
	os.Exit(code)
}

// newTestRepository 返回独立 MySQL 库上的派发仓储；没有开启 MySQL 后端测试时跳过 t。
func newTestRepository(t *testing.T) *Repository {
	t.Helper()
	return New(mysqltest.NewDB(t))
}

// TestContractsRoundTrip 固定 contracts_json 持久化：worker 上报的契约跨 Upsert/ListActive 不丢失，
// 这也是 server 侧契约对照在生产 DB 模式下生效的前提。
func TestContractsRoundTrip(t *testing.T) {
	repository := newTestRepository(t)
	now := time.Now()
	contracts := []protocol.ActivityContract{{Type: "payments.charge.v1", Input: "input@fp1", Output: "output@fp2"}}
	if _, err := repository.UpsertActivityWorkerVersionInNamespace(protocol.DefaultNamespace, protocol.ActivityWorkerVersion{
		Identity: "payments-worker", BuildID: "build-1", TaskQueues: []string{"payments"},
		ActivityTypes: []string{"payments.charge.v1"}, Contracts: contracts, Default: true,
	}, now, time.Hour); err != nil {
		t.Fatal(err)
	}
	workers, err := repository.ListActiveActivityWorkerVersions(now.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if len(workers) != 1 {
		t.Fatalf("active workers = %d, want 1", len(workers))
	}
	if len(workers[0].Contracts) != 1 || workers[0].Contracts[0] != contracts[0] {
		t.Fatalf("contracts round-trip = %+v", workers[0].Contracts)
	}

	// 登记时没有带契约的 Worker 读回空集合；声明了契约的 Activity 不会派给它。
	if _, err := repository.UpsertActivityWorkerVersionInNamespace(protocol.DefaultNamespace, protocol.ActivityWorkerVersion{
		Identity: "legacy-worker", BuildID: "build-0", TaskQueues: []string{"payments"},
		ActivityTypes: []string{"payments.charge.v1"},
	}, now, time.Hour); err != nil {
		t.Fatal(err)
	}
	workers, err = repository.ListActiveActivityWorkerVersions(now.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	var legacy *protocol.ActivityWorkerVersion
	for i := range workers {
		if workers[i].Identity == "legacy-worker" {
			legacy = &workers[i]
		}
	}
	if legacy == nil {
		t.Fatal("legacy worker not listed")
	}
	if len(legacy.Contracts) != 0 {
		t.Fatalf("legacy worker contracts = %+v, want empty", legacy.Contracts)
	}
}

// v1.2.10 及以前登记的行存着 worker 的全部契约：升级 Server 之后照常按类型取用，worker 再次登记时改写成只存自己的。
func TestRowsWithEveryContractAreRewrittenOnRegistration(t *testing.T) {
	repository := newTestRepository(t)
	now := time.Now()
	worker := protocol.ActivityWorkerVersion{
		Identity: "worker-a", BuildID: "build-1", TaskQueues: []string{"q1"}, ActivityTypes: []string{"charge", "refund"},
		Contracts: []protocol.ActivityContract{{Type: "charge", Input: "charge-in"}, {Type: "refund", Input: "refund-in"}},
	}
	register := func() {
		t.Helper()
		if _, err := repository.UpsertActivityWorkerVersionInNamespace(protocol.DefaultNamespace, worker, now, time.Hour); err != nil {
			t.Fatal(err)
		}
	}
	stored := func() map[string][]protocol.ActivityContract {
		t.Helper()
		routes, err := repository.ListActiveActivityWorkerVersions(now)
		if err != nil {
			t.Fatal(err)
		}
		contracts := map[string][]protocol.ActivityContract{}
		for _, route := range routes {
			activityType := route.ActivityTypes[0]
			contracts[activityType] = route.Contracts
			own := dispatch.ReportedContractsFor(route.Contracts, activityType)
			if len(own) != 1 || own[0].Input != activityType+"-in" {
				t.Fatalf("contract of %s = %+v", activityType, own)
			}
		}
		return contracts
	}

	register()
	every, err := json.Marshal(worker.Contracts)
	if err != nil {
		t.Fatal(err)
	}
	if err := repository.db.Model(&ActivityWorkerVersionPO{}).Where("identity = ?", "worker-a").Update("contracts_json", every).Error; err != nil {
		t.Fatal(err)
	}
	if rows := stored(); len(rows["charge"]) != 2 || len(rows["refund"]) != 2 {
		t.Fatalf("rows = %+v, want every contract on each row", rows)
	}
	register()
	if rows := stored(); len(rows["charge"]) != 1 || len(rows["refund"]) != 1 {
		t.Fatalf("rows after registering again = %+v, want one contract on each row", rows)
	}
}

// Happy Path: 心跳按行上登记的 heartbeat_ttl 给 worker 的全部行续期，别的 worker 的行保持原值。
func TestHeartbeatRenewsEveryRowOfTheWorker(t *testing.T) {
	repository := newTestRepository(t)
	registeredAt := time.Now().UTC().Truncate(time.Millisecond)
	for _, worker := range []protocol.ActivityWorkerVersion{
		{Identity: "worker-a", BuildID: "build-1", TaskQueues: []string{"q1", "q2"}, ActivityTypes: []string{"charge", "refund"}, HeartbeatTTL: "90s"},
		{Identity: "worker-b", BuildID: "build-1", TaskQueues: []string{"q1"}, ActivityTypes: []string{"charge"}},
	} {
		if _, err := repository.UpsertActivityWorkerVersionInNamespace(protocol.DefaultNamespace, worker, registeredAt, time.Minute); err != nil {
			t.Fatal(err)
		}
	}

	heartbeatAt := registeredAt.Add(30 * time.Second)
	if err := repository.HeartbeatActivityWorkerVersionInNamespace(protocol.DefaultNamespace, "worker-a", "build-1", heartbeatAt, time.Hour); err != nil {
		t.Fatal(err)
	}

	var rows []ActivityWorkerVersionPO
	if err := repository.db.Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	renewed := 0
	for _, row := range rows {
		switch row.Identity {
		case "worker-a":
			renewed++
			if !row.LastHeartbeatAt.Equal(heartbeatAt) || !row.ExpiresAt.Equal(heartbeatAt.Add(90*time.Second)) {
				t.Errorf("worker-a row %s/%s: heartbeat = %v expires = %v", row.ActivityType, row.TaskQueue, row.LastHeartbeatAt, row.ExpiresAt)
			}
		case "worker-b":
			if !row.LastHeartbeatAt.Equal(registeredAt) || !row.ExpiresAt.Equal(registeredAt.Add(time.Minute)) {
				t.Errorf("worker-b row was touched: heartbeat = %v expires = %v", row.LastHeartbeatAt, row.ExpiresAt)
			}
		}
	}
	if renewed != 4 {
		t.Fatalf("renewed worker-a rows = %d, want 4 (2 activity types x 2 task queues)", renewed)
	}

	// 行上没有登记 TTL 时采用调用方给出的 fallback。
	if err := repository.HeartbeatActivityWorkerVersionInNamespace(protocol.DefaultNamespace, "worker-b", "build-1", heartbeatAt, time.Hour); err != nil {
		t.Fatal(err)
	}
	var workerB ActivityWorkerVersionPO
	if err := repository.db.Where("identity = ?", "worker-b").Take(&workerB).Error; err != nil {
		t.Fatal(err)
	}
	if !workerB.ExpiresAt.Equal(heartbeatAt.Add(time.Hour)) {
		t.Fatalf("worker-b expires = %v, want heartbeat + fallback ttl", workerB.ExpiresAt)
	}
}

// Error Case: 未注册的 worker 心跳报错；行上登记了无法解析的 TTL 时报错且不续期。
func TestHeartbeatRejectsUnregisteredWorkerAndInvalidTTL(t *testing.T) {
	repository := newTestRepository(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	if err := repository.HeartbeatActivityWorkerVersionInNamespace(protocol.DefaultNamespace, "ghost", "build-1", now, time.Minute); err == nil {
		t.Fatal("heartbeat of an unregistered worker succeeded")
	}

	if _, err := repository.UpsertActivityWorkerVersionInNamespace(protocol.DefaultNamespace, protocol.ActivityWorkerVersion{
		Identity: "worker-bad", BuildID: "build-1", TaskQueues: []string{"q1"}, ActivityTypes: []string{"charge"}, HeartbeatTTL: "soon",
	}, now, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := repository.HeartbeatActivityWorkerVersionInNamespace(protocol.DefaultNamespace, "worker-bad", "build-1", now.Add(time.Second), time.Minute); err == nil {
		t.Fatal("heartbeat with an unparsable ttl succeeded")
	}
	var row ActivityWorkerVersionPO
	if err := repository.db.Where("identity = ?", "worker-bad").Take(&row).Error; err != nil {
		t.Fatal(err)
	}
	if !row.LastHeartbeatAt.Equal(now) {
		t.Fatalf("failed heartbeat moved last_heartbeat_at to %v", row.LastHeartbeatAt)
	}
}

// Error Case: contracts_json 损坏时 ListActive 返回错误，契约不会被当成空集合。
func TestListActiveReportsCorruptContracts(t *testing.T) {
	repository := newTestRepository(t)
	now := time.Now()
	if _, err := repository.UpsertActivityWorkerVersionInNamespace(protocol.DefaultNamespace, protocol.ActivityWorkerVersion{
		Identity: "worker-a", BuildID: "build-1", TaskQueues: []string{"q1"}, ActivityTypes: []string{"charge"},
	}, now, time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := repository.db.Model(&ActivityWorkerVersionPO{}).Where("identity = ?", "worker-a").
		Update("contracts_json", []byte("{not json")).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := repository.ListActiveActivityWorkerVersions(now.Add(time.Minute)); err == nil {
		t.Fatal("corrupt contracts_json was swallowed")
	}
}

// 只删除在 before 之前到期的路由：仍有效与刚到期的行保留，keep 选中的 Worker（Running Run 指定的）也保留。
func TestDeleteExpiredActivityWorkerVersions(t *testing.T) {
	repository := newTestRepository(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	for _, worker := range []struct {
		identity     string
		registeredAt time.Time
	}{
		{"gone-pod", now.Add(-48 * time.Hour)},
		{"pinned-pod", now.Add(-48 * time.Hour)},
		{"recent-pod", now.Add(-2 * time.Hour)},
		{"live-pod", now},
	} {
		if _, err := repository.UpsertActivityWorkerVersionInNamespace(protocol.DefaultNamespace, protocol.ActivityWorkerVersion{
			Identity: worker.identity, BuildID: "build-1", TaskQueues: []string{"q1", "q2"}, ActivityTypes: []string{"charge"},
		}, worker.registeredAt, time.Hour); err != nil {
			t.Fatal(err)
		}
	}
	deleted, err := repository.DeleteExpiredActivityWorkerVersions(now.Add(-24*time.Hour), func(namespace, identity string) bool {
		return namespace == protocol.DefaultNamespace && identity == "pinned-pod"
	})
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 2 {
		t.Fatalf("deleted = %d, want the 2 rows of gone-pod", deleted)
	}
	var rows []ActivityWorkerVersionPO
	if err := repository.db.Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if row.Identity == "gone-pod" {
			t.Fatalf("expired row kept: %+v", row)
		}
	}
	if len(rows) != 6 {
		t.Fatalf("remaining rows = %d, want 6", len(rows))
	}
}

// statementLog 记录经它执行的每条 SQL，含事务里的 savepoint；BEGIN 与 COMMIT 不在内。
type statementLog struct {
	logger.Interface
	statements []string
}

func (l *statementLog) Trace(_ context.Context, _ time.Time, statement func() (string, int64), _ error) {
	sql, _ := statement()
	l.statements = append(l.statements, sql)
}

// 一次登记的路由行分批写入：语句数随批数增长，不随 Activity 数增长。行按主键顺序排列，与上报顺序无关，
// 两个事务写同一批主键时取锁顺序一致。
func TestUpsertWritesRoutesInBatches(t *testing.T) {
	log := &statementLog{Interface: logger.Discard}
	db := mysqltest.NewDB(t)
	repository := New(db.Session(&gorm.Session{Logger: log}))
	worker := protocol.ActivityWorkerVersion{Identity: "worker-a", BuildID: "build-1", TaskQueues: []string{"q2", "q1"}}
	for i := 114; i > 0; i-- {
		worker.ActivityTypes = append(worker.ActivityTypes, fmt.Sprintf("activity-%03d", i))
	}
	for _, round := range []string{"first registration", "registration again"} {
		log.statements = nil
		if _, err := repository.UpsertActivityWorkerVersionInNamespace(protocol.DefaultNamespace, worker, time.Now(), time.Hour); err != nil {
			t.Fatal(err)
		}
		var inserts []string
		for _, sql := range log.statements {
			if strings.HasPrefix(sql, "INSERT") {
				inserts = append(inserts, sql)
			}
		}
		// 228 行分 3 批，另有一条读取现有行。
		if len(inserts) != 3 || len(log.statements) != 4 {
			t.Fatalf("%s ran %d statements with %d inserts, want 4 with 3", round, len(log.statements), len(inserts))
		}
		all := strings.Join(inserts, "\n")
		last := 0
		for i := 1; i <= 114; i++ {
			for _, queue := range []string{"q1", "q2"} {
				name := fmt.Sprintf("'activity-%03d'", i)
				at := strings.Index(all[last:], name)
				if at < 0 {
					t.Fatalf("%s: %s@%s is not written after the rows before it", round, name, queue)
				}
				at += last
				end := at + strings.Index(all[at:], "')") + 1
				if !strings.Contains(all[at:end], "'"+queue+"'") {
					t.Fatalf("%s: row of %s does not carry queue %s next in key order", round, name, queue)
				}
				last = at + len(name)
			}
		}
	}
}
