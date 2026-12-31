package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"testing/fstest"
	"testing/synctest"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/sdk/registration"
)

// registryStub 记录登记与心跳；heartbeatErrs 依次给出前几次心跳的错误，registerErrs 依次给出第一次心跳之后
// 前几次登记的错误。
type registryStub struct {
	mu            sync.Mutex
	registers     int
	heartbeats    int
	registerErrs  []error
	heartbeatErrs []error
	reregistered  chan struct{}
}

func (r *registryStub) RegisterActivityWorkerVersion(context.Context, protocol.ActivityWorkerVersion) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.registers++
	if r.heartbeats > 0 && len(r.registerErrs) > 0 {
		err := r.registerErrs[0]
		r.registerErrs = r.registerErrs[1:]
		return err
	}
	if r.heartbeats > 0 {
		select {
		case r.reregistered <- struct{}{}:
		default:
		}
	}
	return nil
}

func (r *registryStub) HeartbeatActivityWorkerVersionInNamespace(context.Context, string, string, string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.heartbeats++
	if len(r.heartbeatErrs) > 0 {
		err := r.heartbeatErrs[0]
		r.heartbeatErrs = r.heartbeatErrs[1:]
		return err
	}
	return nil
}

func (r *registryStub) DeregisterActivityWorkerVersionInNamespace(context.Context, string, string, string) error {
	return nil
}

// 心跳得到「未登记」（登记在长时间失联后被 Server 清理）时 Worker 重新登记，登记失败按退避重试直到成功；
// 其他心跳错误只记日志，不重新登记。
func TestActivityWorkerVersionRegistryRegistersAgainWhenHeartbeatFindsNoRegistration(t *testing.T) {
	t.Parallel()
	registry := &registryStub{
		heartbeatErrs: []error{
			errors.New("connection refused"),
			fmt.Errorf("%w: default/pod-1/v1", protocol.ErrActivityWorkerVersionNotRegistered),
		},
		// 重新登记先失败两次，退避后成功。
		registerErrs: []error{errors.New("503"), errors.New("503")},
		reregistered: make(chan struct{}, 1),
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ready := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		RunActivityWorkerVersionRegistry(ctx, slog.New(slog.DiscardHandler), protocol.ActivityWorkerVersion{Identity: "pod-1", BuildID: "v1"},
			registry, 10*time.Millisecond, false, func(err error) { ready <- err })
	}()
	if err := <-ready; err != nil {
		t.Fatal(err)
	}
	select {
	case <-registry.reregistered:
	case <-time.After(30 * time.Second):
		t.Fatal("worker did not register again after the heartbeat found no registration")
	}
	cancel()
	<-done
	registry.mu.Lock()
	defer registry.mu.Unlock()
	// 初次登记 1 次，重新登记失败 2 次、成功 1 次；连接错误那次心跳不触发登记。
	if registry.registers != 4 {
		t.Fatalf("registers = %d, want 4", registry.registers)
	}
}

// silentHeartbeats 的第一次心跳停在失效的连接上，直到 ctx 结束才返回；记录每次心跳开始的时刻。
type silentHeartbeats struct {
	registryStub
	began []time.Time
}

func (r *silentHeartbeats) HeartbeatActivityWorkerVersionInNamespace(ctx context.Context, _, _, _ string) error {
	r.began = append(r.began, time.Now())
	if len(r.began) > 1 {
		return nil
	}
	<-ctx.Done()
	return ctx.Err()
}

// 一次心跳没有应答时，下一个间隔照常发出下一次心跳。
func TestActivityWorkerVersionRegistryHeartbeatsAgainWhenOneStaysUnanswered(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const interval = 15 * time.Second
		registry := &silentHeartbeats{}
		ctx, cancel := context.WithTimeout(t.Context(), 4*interval)
		defer cancel()
		started := time.Now()
		RunActivityWorkerVersionRegistry(ctx, slog.New(slog.DiscardHandler), protocol.ActivityWorkerVersion{Identity: "pod-1", BuildID: "v1"},
			registry, interval, false, func(error) {})
		if len(registry.began) < 2 || registry.began[1].Sub(started) != 2*interval {
			t.Fatalf("heartbeats began at %v after %v, want the second one after %s", registry.began, started, 2*interval)
		}
	})
}

// startRegistry 同时实现 Activity 路由登记与 Workflow 定义登记；登记一个定义用时 workflowDelay。
type startRegistry struct {
	registryStub
	workflowDelay time.Duration
	// enrolledAt 是定义登记完成的时刻，heartbeatAt 是第一次心跳的时刻。
	enrolledAt, heartbeatAt time.Time
}

func (r *startRegistry) RegisterWorkflowJSON(context.Context, string, []byte) (string, error) {
	time.Sleep(r.workflowDelay)
	r.enrolledAt = time.Now()
	return "v1", nil
}

func (r *startRegistry) HeartbeatActivityWorkerVersionInNamespace(ctx context.Context, namespace, identity, buildID string) error {
	r.mu.Lock()
	if r.heartbeats == 0 {
		r.heartbeatAt = time.Now()
	}
	r.mu.Unlock()
	return r.registryStub.HeartbeatActivityWorkerVersionInNamespace(ctx, namespace, identity, buildID)
}

func (r *startRegistry) counts() (registers, heartbeats int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.registers, r.heartbeats
}

func newStartWorker(t *testing.T, registry *startRegistry, withWorkflow bool) *Worker {
	t.Helper()
	activities := activity.NewRegistry()
	if err := activity.RegisterActivity(activities, "work", func(context.Context, struct{}) (struct{}, error) { return struct{}{}, nil }); err != nil {
		t.Fatal(err)
	}
	opts := WorkerOptions{Identity: "pod-1", BuildID: "v1", ActivityWorkerVersionRegistry: registry}
	if withWorkflow {
		opts.Workflows = []registration.Definition{{FS: fstest.MapFS{
			registration.ArtifactFile: &fstest.MapFile{Data: []byte(`{"type":"greeting"}`)},
		}}}
	}
	return NewActivityWorkerWithQueue(nil, nil, activities, opts)
}

// 携带 Workflow 定义时 Start 已经同步登记过路由：就绪之前只心跳续期，同一批路由不登记第二遍。登记定义的时间超过
// 路由 TTL 时，这次心跳让路由立刻恢复活跃，不等下一个心跳间隔。
func TestStartRegistersActivityRoutesOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		registry := &startRegistry{workflowDelay: 2 * protocol.DefaultActivityWorkerVersionTTL}
		worker := newStartWorker(t, registry, true)
		worker.Start(t.Context())
		defer worker.Stop()
		if err := worker.WaitReady(t.Context()); err != nil {
			t.Fatal(err)
		}
		if registers, heartbeats := registry.counts(); registers != 1 || heartbeats != 1 {
			t.Fatalf("registers = %d, heartbeats = %d, want 1 and 1", registers, heartbeats)
		}
		if waited := registry.heartbeatAt.Sub(registry.enrolledAt); waited != 0 {
			t.Fatalf("first heartbeat came %s after the workflow enrollment, want at once", waited)
		}
	})
}

// Start 同步登记的路由在定义登记期间被 Server 清理时，紧接着的心跳发现它并在就绪之前重新登记。
func TestStartRegistersAgainWhenTheFirstHeartbeatFindsNoRegistration(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		registry := &startRegistry{registryStub: registryStub{
			heartbeatErrs: []error{protocol.ErrActivityWorkerVersionNotRegistered},
		}}
		worker := newStartWorker(t, registry, true)
		worker.Start(t.Context())
		defer worker.Stop()
		if err := worker.WaitReady(t.Context()); err != nil {
			t.Fatal(err)
		}
		if registers, heartbeats := registry.counts(); registers != 2 || heartbeats != 1 {
			t.Fatalf("registers = %d, heartbeats = %d, want 2 and 1", registers, heartbeats)
		}
	})
}

// 没有 Workflow 定义时路由只由后台循环登记：就绪时登记了一次，还没有心跳。
func TestStartWithoutWorkflowsRegistersInTheBackground(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		registry := &startRegistry{}
		worker := newStartWorker(t, registry, false)
		worker.Start(t.Context())
		defer worker.Stop()
		if err := worker.WaitReady(t.Context()); err != nil {
			t.Fatal(err)
		}
		if registers, heartbeats := registry.counts(); registers != 1 || heartbeats != 0 {
			t.Fatalf("registers = %d, heartbeats = %d, want 1 and 0", registers, heartbeats)
		}
	})
}
