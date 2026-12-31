package memory

import (
	"cmp"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/server/biz/domain/dispatch"
)

// WorkerVersionRepository 是 Activity Worker 路由登记的内存仓储。
type WorkerVersionRepository struct {
	mu      sync.RWMutex
	workers map[string]protocol.ActivityWorkerVersion
}

var _ dispatch.WorkerVersionRepository = (*WorkerVersionRepository)(nil)

func NewWorkerVersionRepository() *WorkerVersionRepository {
	return &WorkerVersionRepository{workers: make(map[string]protocol.ActivityWorkerVersion)}
}

func (s *WorkerVersionRepository) UpsertActivityWorkerVersionInNamespace(namespace string, worker protocol.ActivityWorkerVersion, now time.Time, ttl time.Duration) (protocol.ActivityWorkerVersion, error) {
	if len(worker.ActivityTypes) == 0 {
		return protocol.ActivityWorkerVersion{}, protocol.InvalidRequestf("activity worker version has no activity types")
	}
	worker.Namespace = protocol.NormalizeNamespace(namespace)
	saved := worker
	saved.LastHeartbeatAt = now
	saved.ExpiresAt = now.Add(ttl)
	taskQueues := dispatch.WorkerRouteTaskQueues(worker)
	desired := make(map[string]bool)
	for _, activityType := range worker.ActivityTypes {
		if activityType == "" {
			continue
		}
		for _, taskQueue := range taskQueues {
			desired[activityWorkerVersionKey(worker.Namespace, activityType, worker.Identity, worker.BuildID, taskQueue)] = true
		}
	}
	if len(desired) == 0 {
		return protocol.ActivityWorkerVersion{}, protocol.InvalidRequestf("activity worker version has no activity types")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	for key, existing := range s.workers {
		if protocol.NormalizeNamespace(existing.Namespace) == worker.Namespace && existing.Identity == worker.Identity && existing.BuildID == worker.BuildID && !desired[key] {
			delete(s.workers, key)
		}
	}
	for _, activityType := range worker.ActivityTypes {
		if activityType == "" {
			continue
		}
		for _, taskQueue := range taskQueues {
			row := saved
			row.TaskQueues = []string{taskQueue}
			row.ActivityTypes = []string{activityType}
			row.Contracts = dispatch.ReportedContractsFor(worker.Contracts, activityType)
			s.workers[activityWorkerVersionKey(row.Namespace, activityType, row.Identity, row.BuildID, taskQueue)] = row
		}
	}
	return saved, nil
}

func (s *WorkerVersionRepository) HeartbeatActivityWorkerVersionInNamespace(namespace, identity, buildID string, now time.Time, ttl time.Duration) error {
	namespace = protocol.NormalizeNamespace(namespace)
	if identity == "" {
		return protocol.InvalidRequestf("activity worker identity is empty")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	matched := 0
	for key, worker := range s.workers {
		if protocol.NormalizeNamespace(worker.Namespace) == namespace && worker.Identity == identity && worker.BuildID == buildID {
			effectiveTTL, err := dispatch.ResolveHeartbeatTTL(worker.HeartbeatTTL, ttl)
			if err != nil {
				return err
			}
			worker.LastHeartbeatAt = now
			worker.ExpiresAt = now.Add(effectiveTTL)
			s.workers[key] = worker
			matched++
		}
	}
	if matched == 0 {
		return fmt.Errorf("%w: %s/%s/%s", protocol.ErrActivityWorkerVersionNotRegistered, namespace, identity, buildID)
	}
	return nil
}

func (s *WorkerVersionRepository) DeregisterActivityWorkerVersionInNamespace(namespace, identity, buildID string, now time.Time) error {
	namespace = protocol.NormalizeNamespace(namespace)
	if identity == "" {
		return protocol.InvalidRequestf("activity worker identity is empty")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, worker := range s.workers {
		if protocol.NormalizeNamespace(worker.Namespace) == namespace && worker.Identity == identity && worker.BuildID == buildID {
			worker.ExpiresAt = now
			s.workers[key] = worker
		}
	}
	return nil
}

func (s *WorkerVersionRepository) DeleteExpiredActivityWorkerVersions(before time.Time, keep func(namespace, identity string) bool) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var deleted int64
	for key, worker := range s.workers {
		if !worker.ExpiresAt.IsZero() && worker.ExpiresAt.Before(before) && !keep(protocol.NormalizeNamespace(worker.Namespace), worker.Identity) {
			delete(s.workers, key)
			deleted++
		}
	}
	return deleted, nil
}

func (s *WorkerVersionRepository) ListActiveActivityWorkerVersions(now time.Time) ([]protocol.ActivityWorkerVersion, error) {
	return s.listRoutes(func(worker protocol.ActivityWorkerVersion) bool {
		return worker.ExpiresAt.IsZero() || now.Before(worker.ExpiresAt)
	}), nil
}

func (s *WorkerVersionRepository) ListActivityWorkerVersionsOfWorker(namespace, identity string) ([]protocol.ActivityWorkerVersion, error) {
	namespace = protocol.NormalizeNamespace(namespace)
	return s.listRoutes(func(worker protocol.ActivityWorkerVersion) bool {
		return worker.Namespace == namespace && worker.Identity == identity
	}), nil
}

func (s *WorkerVersionRepository) listRoutes(keep func(protocol.ActivityWorkerVersion) bool) []protocol.ActivityWorkerVersion {
	s.mu.RLock()
	defer s.mu.RUnlock()
	workers := make([]protocol.ActivityWorkerVersion, 0, len(s.workers))
	for _, worker := range s.workers {
		if keep(worker) {
			workers = append(workers, worker)
		}
	}
	// 与 gorm 的 ORDER BY namespace, activity_type, build_id, task_queue, identity 一致；每条路由只有一个类型与一个 task queue。
	sort.Slice(workers, func(i, j int) bool {
		a, b := workers[i], workers[j]
		return cmp.Or(
			cmp.Compare(a.Namespace, b.Namespace),
			cmp.Compare(a.ActivityTypes[0], b.ActivityTypes[0]),
			cmp.Compare(a.BuildID, b.BuildID),
			cmp.Compare(a.TaskQueues[0], b.TaskQueues[0]),
			cmp.Compare(a.Identity, b.Identity),
		) < 0
	})
	return workers
}

func activityWorkerVersionKey(namespace, activityType, identity, buildID, taskQueue string) string {
	return protocol.NormalizeNamespace(namespace) + "\x00" + activityType + "\x00" + identity + "\x00" + buildID + "\x00" + taskQueue
}
