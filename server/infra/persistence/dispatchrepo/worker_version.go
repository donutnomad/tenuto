package dispatchrepo

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/donutnomad/gsql"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/server/biz/domain/dispatch"
	infradb "github.com/donutnomad/tenuto/server/infra/db"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Repository 是派发聚合的 gorm 仓储：Activity Worker 路由登记（tenuto_activity_worker_versions）。
type Repository struct {
	db infradb.DB
}

var _ dispatch.WorkerVersionRepository = (*Repository)(nil)

func New(database infradb.DB) *Repository {
	return &Repository{db: database}
}

// activityWorkerVersionBatchSize 是一条 INSERT 写入的路由行数上限：几千个 Activity 的 Worker 分成多条语句，
// 每条都远小于 MySQL 的 max_allowed_packet。
const activityWorkerVersionBatchSize = 100

type activityWorkerVersionKey struct {
	Namespace    string
	ActivityType string
	Identity     string
	BuildID      string
	TaskQueue    string
}

func (s *Repository) UpsertActivityWorkerVersionInNamespace(namespace string, worker protocol.ActivityWorkerVersion, now time.Time, ttl time.Duration) (protocol.ActivityWorkerVersion, error) {
	if len(worker.ActivityTypes) == 0 {
		return protocol.ActivityWorkerVersion{}, protocol.InvalidRequestf("activity worker version has no activity types")
	}
	worker.Namespace = protocol.NormalizeNamespace(namespace)
	saved := worker
	saved.LastHeartbeatAt = now
	saved.ExpiresAt = now.Add(ttl)
	taskQueues := dispatch.WorkerRouteTaskQueues(worker)
	desired := make(map[activityWorkerVersionKey]bool)
	for _, activityType := range worker.ActivityTypes {
		if activityType == "" {
			continue
		}
		for _, taskQueue := range taskQueues {
			desired[activityWorkerVersionKey{Namespace: worker.Namespace, ActivityType: activityType, Identity: worker.Identity, BuildID: worker.BuildID, TaskQueue: taskQueue}] = true
		}
	}
	if len(desired) == 0 {
		return protocol.ActivityWorkerVersion{}, protocol.InvalidRequestf("activity worker version has no activity types")
	}
	// 按主键顺序写入（namespace、identity、build 全部相同）：两个事务写同一批主键时取锁顺序一致。
	keys := slices.SortedFunc(maps.Keys(desired), func(a, b activityWorkerVersionKey) int {
		return cmp.Or(strings.Compare(a.ActivityType, b.ActivityType), strings.Compare(a.TaskQueue, b.TaskQueue))
	})
	rows := make([]*ActivityWorkerVersionPO, 0, len(keys))
	for _, key := range keys {
		contractsJSON, err := json.Marshal(dispatch.ReportedContractsFor(worker.Contracts, key.ActivityType))
		if err != nil {
			return protocol.ActivityWorkerVersion{}, fmt.Errorf("marshal activity worker contracts: %w", err)
		}
		rows = append(rows, &ActivityWorkerVersionPO{
			Namespace:       worker.Namespace,
			ActivityType:    key.ActivityType,
			App:             worker.App,
			Identity:        worker.Identity,
			BuildID:         worker.BuildID,
			TaskQueue:       key.TaskQueue,
			IsDefault:       worker.Default,
			Weight:          worker.Weight,
			HeartbeatTTL:    worker.HeartbeatTTL,
			ContractsJSON:   contractsJSON,
			LastHeartbeatAt: saved.LastHeartbeatAt,
			ExpiresAt:       saved.ExpiresAt,
			CreatedAt:       now,
			UpdatedAt:       now,
		})
	}
	err := s.db.Transaction(func(tx *gorm.DB) error {
		existing, err := infradb.Find(tx, gsql.From[ActivityWorkerVersionPO](ActivityWorkerVersionSchema).Where(
			ActivityWorkerVersionSchema.Namespace.Eq(worker.Namespace),
			ActivityWorkerVersionSchema.Identity.Eq(worker.Identity),
			ActivityWorkerVersionSchema.BuildID.Eq(worker.BuildID),
		))
		if err != nil {
			return err
		}
		for _, row := range existing {
			key := activityWorkerVersionKey{
				Namespace:    row.Namespace,
				ActivityType: row.ActivityType,
				Identity:     row.Identity,
				BuildID:      row.BuildID,
				TaskQueue:    row.TaskQueue,
			}
			if desired[key] {
				continue
			}
			if err := gsql.From[ActivityWorkerVersionPO](ActivityWorkerVersionSchema).Where(
				ActivityWorkerVersionSchema.Namespace.Eq(row.Namespace),
				ActivityWorkerVersionSchema.ActivityType.Eq(row.ActivityType),
				ActivityWorkerVersionSchema.Identity.Eq(row.Identity),
				ActivityWorkerVersionSchema.BuildID.Eq(row.BuildID),
				ActivityWorkerVersionSchema.TaskQueue.Eq(row.TaskQueue),
			).Delete(tx).Error; err != nil {
				return err
			}
		}
		// 手动分批：CreateInBatches 在事务里用 savepoint，每批多两次往返。
		for batch := range slices.Chunk(rows, activityWorkerVersionBatchSize) {
			// 撞主键 (namespace, activity_type, identity, build_id, task_queue) 时改写路由属性与心跳时间。
			if err := tx.Clauses(clause.OnConflict{
				Columns: []clause.Column{
					{Name: "namespace"},
					{Name: "activity_type"},
					{Name: "identity"},
					{Name: "build_id"},
					{Name: "task_queue"},
				},
				DoUpdates: clause.AssignmentColumns([]string{
					"app",
					"is_default",
					"weight",
					"heartbeat_ttl",
					"contracts_json",
					"last_heartbeat_at",
					"expires_at",
					"updated_at",
				}),
			}).Create(batch).Error; err != nil {
				return err
			}
		}
		return nil
	})
	return saved, err
}

func (s *Repository) HeartbeatActivityWorkerVersionInNamespace(namespace, identity, buildID string, now time.Time, ttl time.Duration) error {
	namespace = protocol.NormalizeNamespace(namespace)
	if identity == "" {
		return protocol.InvalidRequestf("activity worker identity is empty")
	}
	// 同一 worker（namespace/identity/build）的全部行由一次注册写入，heartbeat_ttl 相同：
	// 读出 TTL 的去重值，再按 TTL 整批续期，正常情况下是一条 SELECT 加一条 UPDATE。
	worker := []gsql.Expression{
		ActivityWorkerVersionSchema.Namespace.Eq(namespace),
		ActivityWorkerVersionSchema.Identity.Eq(identity),
		ActivityWorkerVersionSchema.BuildID.Eq(buildID),
	}
	return s.db.Transaction(func(tx *gorm.DB) error {
		ttls, err := infradb.Find(tx, gsql.PluckG[string](ActivityWorkerVersionSchema.HeartbeatTTL).
			From(ActivityWorkerVersionSchema).
			Where(worker...).
			Distinct())
		if err != nil {
			return err
		}
		if len(ttls) == 0 {
			return fmt.Errorf("%w: %s/%s/%s", protocol.ErrActivityWorkerVersionNotRegistered, namespace, identity, buildID)
		}
		for _, rowTTL := range ttls {
			effectiveTTL, err := dispatch.ResolveHeartbeatTTL(*rowTTL, ttl)
			if err != nil {
				return err
			}
			if err := gsql.From[ActivityWorkerVersionPO](ActivityWorkerVersionSchema).
				Where(worker...).
				Where(ActivityWorkerVersionSchema.HeartbeatTTL.Eq(*rowTTL)).
				Update(tx, map[string]any{
					"last_heartbeat_at": now,
					"expires_at":        now.Add(effectiveTTL),
					"updated_at":        now,
				}).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Repository) DeregisterActivityWorkerVersionInNamespace(namespace, identity, buildID string, now time.Time) error {
	namespace = protocol.NormalizeNamespace(namespace)
	if identity == "" {
		return protocol.InvalidRequestf("activity worker identity is empty")
	}
	return gsql.From[ActivityWorkerVersionPO](ActivityWorkerVersionSchema).
		Where(
			ActivityWorkerVersionSchema.Namespace.Eq(namespace),
			ActivityWorkerVersionSchema.Identity.Eq(identity),
			ActivityWorkerVersionSchema.BuildID.Eq(buildID),
		).
		Update(s.db, map[string]any{
			"expires_at": now,
			"updated_at": now,
		}).Error
}

type workerIdentityRow struct {
	Namespace string
	Identity  string
}

// DeleteExpiredActivityWorkerVersions 先读出有到期行的 (namespace, identity)，再逐个删除 keep 之外的：每轮补偿
// 涉及的 Worker 数与这段时间下线的 Worker 数相当。
func (s *Repository) DeleteExpiredActivityWorkerVersions(before time.Time, keep func(namespace, identity string) bool) (int64, error) {
	expired := ActivityWorkerVersionSchema.ExpiresAt.Lt(before)
	workers, err := infradb.Find(s.db, gsql.SelectG[workerIdentityRow](ActivityWorkerVersionSchema.Namespace, ActivityWorkerVersionSchema.Identity).
		From(ActivityWorkerVersionSchema).
		Where(expired).
		Distinct())
	if err != nil {
		return 0, err
	}
	var deleted int64
	for _, worker := range workers {
		if keep(worker.Namespace, worker.Identity) {
			continue
		}
		result := gsql.From[ActivityWorkerVersionPO](ActivityWorkerVersionSchema).
			Where(ActivityWorkerVersionSchema.Namespace.Eq(worker.Namespace), ActivityWorkerVersionSchema.Identity.Eq(worker.Identity), expired).
			Delete(s.db)
		if result.Error != nil {
			return deleted, result.Error
		}
		deleted += result.RowsAffected
	}
	return deleted, nil
}

func (s *Repository) ListActiveActivityWorkerVersions(now time.Time) ([]protocol.ActivityWorkerVersion, error) {
	return s.listRoutes(ActivityWorkerVersionSchema.ExpiresAt.Gt(now))
}

func (s *Repository) ListActivityWorkerVersionsOfWorker(namespace, identity string) ([]protocol.ActivityWorkerVersion, error) {
	return s.listRoutes(
		ActivityWorkerVersionSchema.Namespace.Eq(protocol.NormalizeNamespace(namespace)),
		ActivityWorkerVersionSchema.Identity.Eq(identity),
	)
}

func (s *Repository) listRoutes(conditions ...gsql.Expression) ([]protocol.ActivityWorkerVersion, error) {
	rows, err := infradb.Find(s.db, gsql.From[ActivityWorkerVersionPO](ActivityWorkerVersionSchema).
		Where(conditions...).
		Order(ActivityWorkerVersionSchema.Namespace).
		Order(ActivityWorkerVersionSchema.ActivityType).
		Order(ActivityWorkerVersionSchema.BuildID).
		Order(ActivityWorkerVersionSchema.TaskQueue).
		Order(ActivityWorkerVersionSchema.Identity))
	if err != nil {
		return nil, err
	}
	workers := make([]protocol.ActivityWorkerVersion, 0, len(rows))
	for _, row := range rows {
		worker, err := activityWorkerVersionRowToWorker(row)
		if err != nil {
			return nil, err
		}
		workers = append(workers, worker)
	}
	return workers, nil
}
