// Package dispatchtest 提供 dispatch.WorkerVersionRepository 与 Activity 队列路由的契约测试，
// 各实现的测试用同一套断言运行。
package dispatchtest

import (
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/server/biz/domain/dispatch"
)

// RunWorkerVersionRepositoryContract 对 newRepo 返回的实现运行 Worker 版本仓储契约；每个子测试拿到一个空仓储。
func RunWorkerVersionRepositoryContract(t *testing.T, newRepo func(t *testing.T) dispatch.WorkerVersionRepository) {
	t.Run("ContractsRoundTrip", func(t *testing.T) { testContractsRoundTrip(t, newRepo(t)) })
	t.Run("RoutesCarryOnlyTheirOwnContract", func(t *testing.T) { testRoutesCarryOwnContract(t, newRepo(t)) })
	t.Run("RoutesExpandByTypeAndQueue", func(t *testing.T) { testRoutesExpand(t, newRepo(t)) })
	t.Run("UpsertRejectsWorkerWithoutActivityTypes", func(t *testing.T) { testUpsertRejectsEmptyWorker(t, newRepo(t)) })
	t.Run("UpsertHandlesManyAndRepeatedTypes", func(t *testing.T) { testUpsertManyRoutes(t, newRepo(t)) })
	t.Run("UpsertRemovesStaleRoutes", func(t *testing.T) { testUpsertRemovesStaleRoutes(t, newRepo(t)) })
	t.Run("HeartbeatRenewsEveryRouteOfTheWorker", func(t *testing.T) { testHeartbeatRenews(t, newRepo(t)) })
	t.Run("HeartbeatRejectsUnregisteredWorkerAndInvalidTTL", func(t *testing.T) { testHeartbeatRejects(t, newRepo(t)) })
	t.Run("ExpiredRoutesAreNotListed", func(t *testing.T) { testExpiredRoutes(t, newRepo(t)) })
	t.Run("RoutesAreListedInOrder", func(t *testing.T) { testRouteOrder(t, newRepo(t)) })
	t.Run("DeregisterExpiresEveryRouteOfTheWorker", func(t *testing.T) { testDeregister(t, newRepo(t)) })
	t.Run("NamespaceIsolation", func(t *testing.T) { testWorkerNamespaceIsolation(t, newRepo(t)) })
	t.Run("RoutesOfWorkerIncludeExpired", func(t *testing.T) { testRoutesOfWorker(t, newRepo(t)) })
}

func testRouteOrder(t *testing.T, repo dispatch.WorkerVersionRepository) {
	// Happy Path: 路由按 (namespace, Activity 类型, build ID, task queue, identity) 升序返回
	now := registrationTime()
	for _, worker := range []struct{ namespace, identity, buildID string }{
		{"tenant-b", "worker-1", "build-1"},
		{"tenant-a", "worker-2", "build-2"},
		{"tenant-a", "worker-1", "build-2"},
		{"tenant-a", "worker-3", "build-1"},
	} {
		mustUpsert(t, repo, worker.namespace, protocol.ActivityWorkerVersion{
			Identity: worker.identity, BuildID: worker.buildID,
			ActivityTypes: []string{"payments.Refund", "payments.Capture"}, TaskQueues: []string{"queue-b", "queue-a"},
		}, now, time.Minute)
	}
	workers, err := repo.ListActiveActivityWorkerVersions(now)
	if err != nil {
		t.Fatal(err)
	}
	if len(workers) != 16 {
		t.Fatalf("listed %d routes, want 16", len(workers))
	}
	key := func(worker protocol.ActivityWorkerVersion) [5]string {
		return [5]string{worker.Namespace, worker.ActivityTypes[0], worker.BuildID, worker.TaskQueues[0], worker.Identity}
	}
	for i := 1; i < len(workers); i++ {
		previous, current := key(workers[i-1]), key(workers[i])
		if slices.Compare(previous[:], current[:]) >= 0 {
			t.Fatalf("route %d %v is listed after %v", i, current, previous)
		}
	}
}

// 时间取毫秒精度，数据库的 DATETIME(3) 列能原样存取。
func registrationTime() time.Time { return time.Now().UTC().Truncate(time.Millisecond) }

func mustUpsert(t *testing.T, repo dispatch.WorkerVersionRepository, namespace string, worker protocol.ActivityWorkerVersion, now time.Time, ttl time.Duration) {
	t.Helper()
	if _, err := repo.UpsertActivityWorkerVersionInNamespace(namespace, worker, now, ttl); err != nil {
		t.Fatalf("upsert %s/%s: %v", worker.Identity, worker.BuildID, err)
	}
}

// activeRoutes 返回 now 时刻 identity 的活跃路由，按 Activity 类型与 task queue 排序；identity 为空时返回全部。
func activeRoutes(t *testing.T, repo dispatch.WorkerVersionRepository, now time.Time, identity string) []protocol.ActivityWorkerVersion {
	t.Helper()
	workers, err := repo.ListActiveActivityWorkerVersions(now)
	if err != nil {
		t.Fatalf("list active worker versions: %v", err)
	}
	var routes []protocol.ActivityWorkerVersion
	for _, worker := range workers {
		if len(worker.ActivityTypes) != 1 || len(worker.TaskQueues) != 1 {
			t.Fatalf("route carries %d activity types and %d task queues, want one each: %+v", len(worker.ActivityTypes), len(worker.TaskQueues), worker)
		}
		if identity == "" || worker.Identity == identity {
			routes = append(routes, worker)
		}
	}
	sort.Slice(routes, func(i, j int) bool { return routeName(routes[i]) < routeName(routes[j]) })
	return routes
}

func routeName(route protocol.ActivityWorkerVersion) string {
	return route.Namespace + "/" + route.Identity + "/" + route.ActivityTypes[0] + "@" + route.TaskQueues[0]
}

func routeNames(routes []protocol.ActivityWorkerVersion) []string {
	names := make([]string, len(routes))
	for i, route := range routes {
		names[i] = route.ActivityTypes[0] + "@" + route.TaskQueues[0]
	}
	return names
}

func assertRouteNames(t *testing.T, routes []protocol.ActivityWorkerVersion, want ...string) {
	t.Helper()
	got := routeNames(routes)
	if len(got) != len(want) {
		t.Fatalf("routes = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("routes = %v, want %v", got, want)
		}
	}
}

// Worker 上报的契约（含入参出参的 wire 结构）跨 Upsert 与 ListActive 保留；没有上报契约的 Worker 读回空集合，
// 声明了契约的 Activity 不会派给它。
func testContractsRoundTrip(t *testing.T, repo dispatch.WorkerVersionRepository) {
	now := registrationTime()
	input := protocol.WireType{Kind: protocol.WireKindRecord, Fields: []protocol.WireField{
		{JSON: "order_id", Type: protocol.WireType{Kind: protocol.WireKindScalar, Name: "string"}},
		{JSON: "note", Type: protocol.WireType{Kind: protocol.WireKindPointer, Optional: true, Elem: &protocol.WireType{Kind: protocol.WireKindScalar, Name: "string"}}, OmitEmpty: true},
	}}
	output := protocol.WireType{Kind: protocol.WireKindScalar, Name: "string"}
	contracts := []protocol.ActivityContract{{Type: "payments.charge.v1", Input: "input@fp1", Output: "output@fp2", InputWire: &input, OutputWire: &output}}
	mustUpsert(t, repo, protocol.DefaultNamespace, protocol.ActivityWorkerVersion{
		Identity: "payments-worker", BuildID: "build-1", TaskQueues: []string{"payments"},
		ActivityTypes: []string{"payments.charge.v1"}, Contracts: contracts, Default: true, Weight: 3,
	}, now, time.Hour)
	mustUpsert(t, repo, protocol.DefaultNamespace, protocol.ActivityWorkerVersion{
		Identity: "legacy-worker", BuildID: "build-0", TaskQueues: []string{"payments"},
		ActivityTypes: []string{"payments.charge.v1"},
	}, now, time.Hour)

	reported := activeRoutes(t, repo, now.Add(time.Minute), "payments-worker")
	if len(reported) != 1 {
		t.Fatalf("payments-worker routes = %+v, want 1", reported)
	}
	route := reported[0]
	if len(route.Contracts) != 1 || !reflect.DeepEqual(route.Contracts[0], contracts[0]) {
		t.Fatalf("contracts round-trip = %+v", route.Contracts)
	}
	if route.Namespace != protocol.DefaultNamespace || route.BuildID != "build-1" || !route.Default || route.Weight != 3 ||
		!route.LastHeartbeatAt.Equal(now) || !route.ExpiresAt.Equal(now.Add(time.Hour)) {
		t.Fatalf("route = %+v", route)
	}
	legacy := activeRoutes(t, repo, now.Add(time.Minute), "legacy-worker")
	if len(legacy) != 1 || len(legacy[0].Contracts) != 0 {
		t.Fatalf("legacy worker routes = %+v, want one route with empty contracts", legacy)
	}
}

// 每条路由只带自己那个 Activity 类型的契约。带上全部契约时，114 个 Activity、2 个队列的 Worker 有 20 MB 登记数据，
// 每登记一个 Workflow 都要重读一遍，几十个 Workflow 的 Worker 启动超时。
func testRoutesCarryOwnContract(t *testing.T, repo dispatch.WorkerVersionRepository) {
	now := registrationTime()
	mustUpsert(t, repo, protocol.DefaultNamespace, protocol.ActivityWorkerVersion{
		Identity: "worker-a", BuildID: "build-1", TaskQueues: []string{"q1", "q2"},
		ActivityTypes: []string{"capture", "charge", "refund"},
		Contracts:     []protocol.ActivityContract{{Type: "charge", Input: "charge-in"}, {Type: "capture", Input: "capture-in"}},
	}, now, time.Hour)
	routes := activeRoutes(t, repo, now, "worker-a")
	if len(routes) != 6 {
		t.Fatalf("listed %d routes, want 6", len(routes))
	}
	want := map[string][]protocol.ActivityContract{
		"capture": {{Type: "capture", Input: "capture-in"}},
		"charge":  {{Type: "charge", Input: "charge-in"}},
	}
	for _, route := range routes {
		activityType := route.ActivityTypes[0]
		if !reflect.DeepEqual(route.Contracts, want[activityType]) {
			t.Errorf("route %s@%s carries contracts %+v, want %+v", activityType, route.TaskQueues[0], route.Contracts, want[activityType])
		}
	}
}

func testRoutesExpand(t *testing.T, repo dispatch.WorkerVersionRepository) {
	now := registrationTime()
	// 声明的 task queue 与 App 都成为路由；空的 Activity 类型被跳过。
	mustUpsert(t, repo, "", protocol.ActivityWorkerVersion{
		App: "payments", Identity: "worker-a", BuildID: "build-1",
		TaskQueues: []string{"q1", "q1"}, ActivityTypes: []string{"charge", "", "refund"},
	}, now, time.Minute)
	// 没有声明 task queue 与 App 的 Worker 落在默认 task queue。
	mustUpsert(t, repo, "", protocol.ActivityWorkerVersion{
		Identity: "worker-b", BuildID: "build-1", ActivityTypes: []string{"charge"},
	}, now, time.Minute)

	routes := activeRoutes(t, repo, now, "worker-a")
	assertRouteNames(t, routes, "charge@payments", "charge@q1", "refund@payments", "refund@q1")
	for _, route := range routes {
		if route.Namespace != protocol.DefaultNamespace || route.App != "payments" {
			t.Fatalf("route = %+v", route)
		}
	}
	assertRouteNames(t, activeRoutes(t, repo, now, "worker-b"), "charge@"+protocol.DefaultActivityTaskQueue)
}

func testUpsertRejectsEmptyWorker(t *testing.T, repo dispatch.WorkerVersionRepository) {
	now := registrationTime()
	for name, activityTypes := range map[string][]string{"no activity types": nil, "only empty activity types": {""}} {
		_, err := repo.UpsertActivityWorkerVersionInNamespace(protocol.DefaultNamespace, protocol.ActivityWorkerVersion{
			Identity: "worker-a", BuildID: "build-1", TaskQueues: []string{"q1"}, ActivityTypes: activityTypes,
		}, now, time.Minute)
		if err == nil {
			t.Fatalf("%s: upsert succeeded", name)
		}
	}
	if routes := activeRoutes(t, repo, now, ""); len(routes) != 0 {
		t.Fatalf("rejected upserts left routes: %+v", routes)
	}
}

// 几千个 Activity 的 Worker 一次登记成功；上报里重复的 Activity 类型与 task queue 各只有一条路由。
// 之后减少类型时，多出的路由全部移除。
func testUpsertManyRoutes(t *testing.T, repo dispatch.WorkerVersionRepository) {
	now := registrationTime()
	worker := protocol.ActivityWorkerVersion{Identity: "worker-a", BuildID: "build-1", TaskQueues: []string{"q1", "q2", "q1"}}
	for i := range 1500 {
		activityType := fmt.Sprintf("activity-%04d", i)
		worker.ActivityTypes = append(worker.ActivityTypes, activityType, activityType)
	}
	mustUpsert(t, repo, protocol.DefaultNamespace, worker, now, time.Hour)
	mustUpsert(t, repo, protocol.DefaultNamespace, worker, now, time.Hour)
	if routes := activeRoutes(t, repo, now, "worker-a"); len(routes) != 3000 {
		t.Fatalf("listed %d routes, want 3000", len(routes))
	}
	worker.ActivityTypes = []string{"activity-0007"}
	mustUpsert(t, repo, protocol.DefaultNamespace, worker, now, time.Hour)
	assertRouteNames(t, activeRoutes(t, repo, now, "worker-a"), "activity-0007@q1", "activity-0007@q2")
}

func testUpsertRemovesStaleRoutes(t *testing.T, repo dispatch.WorkerVersionRepository) {
	now := registrationTime()
	worker := protocol.ActivityWorkerVersion{
		Identity: "custodian-worker-1", BuildID: "custodian@v1",
		TaskQueues: []string{"custodian"}, ActivityTypes: []string{"custodian.Capture", "custodian.Refund"},
	}
	mustUpsert(t, repo, protocol.DefaultNamespace, worker, now, time.Minute)
	// 同一 identity 的另一个 build 是另一个 Worker，重新登记时保持原状。
	other := worker
	other.BuildID = "custodian@v2"
	mustUpsert(t, repo, protocol.DefaultNamespace, other, now, time.Minute)

	worker.ActivityTypes = []string{"custodian.Capture"}
	mustUpsert(t, repo, protocol.DefaultNamespace, worker, now.Add(time.Second), time.Minute)
	if err := repo.HeartbeatActivityWorkerVersionInNamespace(protocol.DefaultNamespace, "custodian-worker-1", "custodian@v1", now.Add(2*time.Second), time.Minute); err != nil {
		t.Fatal(err)
	}

	var v1, v2 []protocol.ActivityWorkerVersion
	for _, route := range activeRoutes(t, repo, now.Add(3*time.Second), "custodian-worker-1") {
		if route.BuildID == "custodian@v1" {
			v1 = append(v1, route)
		} else {
			v2 = append(v2, route)
		}
	}
	assertRouteNames(t, v1, "custodian.Capture@custodian")
	assertRouteNames(t, v2, "custodian.Capture@custodian", "custodian.Refund@custodian")
}

// 心跳按登记的 HeartbeatTTL 给 Worker 的全部路由续期，别的 Worker 的路由保持原值；
// 没有登记 TTL 时采用调用方给出的 ttl。
func testHeartbeatRenews(t *testing.T, repo dispatch.WorkerVersionRepository) {
	registeredAt := registrationTime()
	for _, worker := range []protocol.ActivityWorkerVersion{
		{Identity: "worker-a", BuildID: "build-1", TaskQueues: []string{"q1", "q2"}, ActivityTypes: []string{"charge", "refund"}, HeartbeatTTL: "90s"},
		{Identity: "worker-b", BuildID: "build-1", TaskQueues: []string{"q1"}, ActivityTypes: []string{"charge"}},
	} {
		mustUpsert(t, repo, protocol.DefaultNamespace, worker, registeredAt, time.Minute)
	}

	heartbeatAt := registeredAt.Add(30 * time.Second)
	if err := repo.HeartbeatActivityWorkerVersionInNamespace(protocol.DefaultNamespace, "worker-a", "build-1", heartbeatAt, time.Hour); err != nil {
		t.Fatal(err)
	}
	renewed := activeRoutes(t, repo, heartbeatAt, "worker-a")
	assertRouteNames(t, renewed, "charge@q1", "charge@q2", "refund@q1", "refund@q2")
	for _, route := range renewed {
		if !route.LastHeartbeatAt.Equal(heartbeatAt) || !route.ExpiresAt.Equal(heartbeatAt.Add(90*time.Second)) {
			t.Errorf("worker-a route %s: heartbeat = %v expires = %v", routeName(route), route.LastHeartbeatAt, route.ExpiresAt)
		}
	}
	untouched := activeRoutes(t, repo, heartbeatAt, "worker-b")
	if len(untouched) != 1 || !untouched[0].LastHeartbeatAt.Equal(registeredAt) || !untouched[0].ExpiresAt.Equal(registeredAt.Add(time.Minute)) {
		t.Fatalf("worker-b route was touched: %+v", untouched)
	}

	if err := repo.HeartbeatActivityWorkerVersionInNamespace(protocol.DefaultNamespace, "worker-b", "build-1", heartbeatAt, time.Hour); err != nil {
		t.Fatal(err)
	}
	fallback := activeRoutes(t, repo, heartbeatAt, "worker-b")
	if len(fallback) != 1 || !fallback[0].ExpiresAt.Equal(heartbeatAt.Add(time.Hour)) {
		t.Fatalf("worker-b routes = %+v, want heartbeat + fallback ttl", fallback)
	}
}

// 未注册的 Worker 心跳报错；登记了无法解析的 TTL 时心跳报错且路由保持原值。
func testHeartbeatRejects(t *testing.T, repo dispatch.WorkerVersionRepository) {
	now := registrationTime()
	if err := repo.HeartbeatActivityWorkerVersionInNamespace(protocol.DefaultNamespace, "ghost", "build-1", now, time.Minute); err == nil {
		t.Fatal("heartbeat of an unregistered worker succeeded")
	}
	if err := repo.HeartbeatActivityWorkerVersionInNamespace(protocol.DefaultNamespace, "", "build-1", now, time.Minute); err == nil {
		t.Fatal("heartbeat with an empty identity succeeded")
	}

	mustUpsert(t, repo, protocol.DefaultNamespace, protocol.ActivityWorkerVersion{
		Identity: "worker-bad", BuildID: "build-1", TaskQueues: []string{"q1"}, ActivityTypes: []string{"charge"}, HeartbeatTTL: "soon",
	}, now, time.Minute)
	if err := repo.HeartbeatActivityWorkerVersionInNamespace(protocol.DefaultNamespace, "worker-bad", "build-1", now.Add(time.Second), time.Minute); err == nil {
		t.Fatal("heartbeat with an unparsable ttl succeeded")
	}
	// 同一 identity 的另一个 build 没有登记过，心跳同样报错。
	if err := repo.HeartbeatActivityWorkerVersionInNamespace(protocol.DefaultNamespace, "worker-bad", "build-2", now.Add(time.Second), time.Minute); err == nil {
		t.Fatal("heartbeat of an unregistered build succeeded")
	}
	routes := activeRoutes(t, repo, now, "worker-bad")
	if len(routes) != 1 || !routes[0].LastHeartbeatAt.Equal(now) || !routes[0].ExpiresAt.Equal(now.Add(time.Minute)) {
		t.Fatalf("failed heartbeat changed the route: %+v", routes)
	}
}

func testExpiredRoutes(t *testing.T, repo dispatch.WorkerVersionRepository) {
	now := registrationTime()
	mustUpsert(t, repo, protocol.DefaultNamespace, protocol.ActivityWorkerVersion{
		Identity: "worker-a", BuildID: "build-1", TaskQueues: []string{"q1"}, ActivityTypes: []string{"charge"},
	}, now, time.Minute)
	if routes := activeRoutes(t, repo, now.Add(59*time.Second), ""); len(routes) != 1 {
		t.Fatalf("routes before expiry = %+v, want 1", routes)
	}
	// 到期时刻本身已经不活跃。
	for _, at := range []time.Time{now.Add(time.Minute), now.Add(time.Hour)} {
		if routes := activeRoutes(t, repo, at, ""); len(routes) != 0 {
			t.Fatalf("routes at %v = %+v, want none", at.Sub(now), routes)
		}
	}
	// 心跳让过期的路由重新活跃。
	if err := repo.HeartbeatActivityWorkerVersionInNamespace(protocol.DefaultNamespace, "worker-a", "build-1", now.Add(time.Hour), time.Minute); err != nil {
		t.Fatal(err)
	}
	if routes := activeRoutes(t, repo, now.Add(time.Hour), ""); len(routes) != 1 {
		t.Fatalf("routes after late heartbeat = %+v, want 1", routes)
	}
}

// 一个 Worker 的路由按 (namespace, identity) 列出，过期的也在内；别的 Worker 与别的 Namespace 不在内。
func testRoutesOfWorker(t *testing.T, repo dispatch.WorkerVersionRepository) {
	now := registrationTime()
	mustUpsert(t, repo, "tenant", protocol.ActivityWorkerVersion{
		Identity: "worker-a", BuildID: "build-1", TaskQueues: []string{"q2", "q1"}, ActivityTypes: []string{"charge"},
	}, now, time.Minute)
	mustUpsert(t, repo, "tenant", protocol.ActivityWorkerVersion{
		Identity: "worker-b", BuildID: "build-1", TaskQueues: []string{"q1"}, ActivityTypes: []string{"charge"},
	}, now, time.Minute)
	mustUpsert(t, repo, protocol.DefaultNamespace, protocol.ActivityWorkerVersion{
		Identity: "worker-a", BuildID: "build-1", TaskQueues: []string{"q1"}, ActivityTypes: []string{"charge"},
	}, now, time.Minute)
	if err := repo.DeregisterActivityWorkerVersionInNamespace("tenant", "worker-a", "build-1", now); err != nil {
		t.Fatal(err)
	}
	routes, err := repo.ListActivityWorkerVersionsOfWorker("tenant", "worker-a")
	if err != nil {
		t.Fatal(err)
	}
	if len(routes) != 2 || routes[0].TaskQueues[0] != "q1" || routes[1].TaskQueues[0] != "q2" {
		t.Fatalf("routes of worker-a in tenant = %+v, want q1 and q2 including expired", routes)
	}
	for _, route := range routes {
		if route.Namespace != "tenant" || route.Identity != "worker-a" {
			t.Fatalf("route of another worker listed: %+v", route)
		}
	}
}

// 注销让 Worker 的全部路由立刻到期，别的 Worker、别的 build、别的 Namespace 保持原状；
// 登记记录保留，重新登记后路由恢复。
func testDeregister(t *testing.T, repo dispatch.WorkerVersionRepository) {
	now := registrationTime()
	stopped := protocol.ActivityWorkerVersion{Identity: "worker-a", BuildID: "build-1", TaskQueues: []string{"q1", "q2"}, ActivityTypes: []string{"charge"}}
	otherBuild := protocol.ActivityWorkerVersion{Identity: "worker-a", BuildID: "build-2", TaskQueues: []string{"q1"}, ActivityTypes: []string{"charge"}}
	otherWorker := protocol.ActivityWorkerVersion{Identity: "worker-b", BuildID: "build-1", TaskQueues: []string{"q1"}, ActivityTypes: []string{"charge"}}
	for _, worker := range []protocol.ActivityWorkerVersion{stopped, otherBuild, otherWorker} {
		mustUpsert(t, repo, protocol.DefaultNamespace, worker, now, time.Minute)
	}
	mustUpsert(t, repo, "tenant-a", stopped, now, time.Minute)

	at := now.Add(time.Second)
	if err := repo.DeregisterActivityWorkerVersionInNamespace(protocol.DefaultNamespace, "worker-a", "build-1", at); err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, route := range activeRoutes(t, repo, at, "") {
		names = append(names, route.BuildID+" "+routeName(route))
	}
	sort.Strings(names)
	want := []string{
		"build-1 default/worker-b/charge@q1",
		"build-1 tenant-a/worker-a/charge@q1",
		"build-1 tenant-a/worker-a/charge@q2",
		"build-2 default/worker-a/charge@q1",
	}
	if strings.Join(names, ",") != strings.Join(want, ",") {
		t.Fatalf("active routes after deregister = %v, want %v", names, want)
	}
	if known := activeRoutes(t, repo, time.Unix(0, 0), "worker-a"); len(known) != 5 {
		t.Fatalf("registration records after deregister = %d, want all 5 kept", len(known))
	}

	// 注销没有登记过的 Worker 是无操作。
	if err := repo.DeregisterActivityWorkerVersionInNamespace(protocol.DefaultNamespace, "ghost", "build-1", at); err != nil {
		t.Fatalf("deregister of an unregistered worker: %v", err)
	}
	if err := repo.DeregisterActivityWorkerVersionInNamespace(protocol.DefaultNamespace, "", "build-1", at); err == nil {
		t.Fatal("deregister with an empty identity succeeded")
	}

	mustUpsert(t, repo, protocol.DefaultNamespace, stopped, at.Add(time.Second), time.Minute)
	if routes := activeRoutes(t, repo, at.Add(2*time.Second), "worker-a"); len(routes) != 5 {
		t.Fatalf("routes after re-registration = %d, want 5", len(routes))
	}
}

func testWorkerNamespaceIsolation(t *testing.T, repo dispatch.WorkerVersionRepository) {
	now := registrationTime()
	worker := protocol.ActivityWorkerVersion{Identity: "worker-1", BuildID: "build-1", TaskQueues: []string{"queue-a"}, ActivityTypes: []string{"payments.Capture"}}
	mustUpsert(t, repo, "tenant-a", worker, now, time.Minute)
	worker.TaskQueues = []string{"queue-b"}
	mustUpsert(t, repo, "tenant-b", worker, now, time.Minute)

	// 同名 Worker 在两个 namespace 各有自己的路由；心跳与重新登记只作用于所在的 namespace。
	heartbeatAt := now.Add(time.Second)
	if err := repo.HeartbeatActivityWorkerVersionInNamespace("tenant-a", "worker-1", "build-1", heartbeatAt, time.Minute); err != nil {
		t.Fatal(err)
	}
	routes := activeRoutes(t, repo, heartbeatAt, "worker-1")
	if len(routes) != 2 {
		t.Fatalf("routes = %+v, want one per namespace", routes)
	}
	a, b := routes[0], routes[1]
	if a.Namespace != "tenant-a" || a.TaskQueues[0] != "queue-a" || !a.LastHeartbeatAt.Equal(heartbeatAt) {
		t.Fatalf("tenant-a route = %+v", a)
	}
	if b.Namespace != "tenant-b" || b.TaskQueues[0] != "queue-b" || !b.LastHeartbeatAt.Equal(now) {
		t.Fatalf("tenant-b route = %+v", b)
	}
	if err := repo.HeartbeatActivityWorkerVersionInNamespace("tenant-c", "worker-1", "build-1", heartbeatAt, time.Minute); err == nil {
		t.Fatal("heartbeat in a namespace without the worker succeeded")
	}
}
