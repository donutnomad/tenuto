package runtimeclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/runtimeapi"
	tenutotel "github.com/donutnomad/tenuto/telemetry"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

// Worker 停止时取消长轮询。应答已经开始到达时 Server 已交出任务（Workflow Task 已 started），取消不能丢弃它：
// lease 照常返回，由 Worker 在宽限期内处理。应答到达之前取消则中止请求，Server 发现断开后交还任务。
func TestPollKeepsTaskWhoseResponseArrivedBeforeCancel(t *testing.T) {
	t.Parallel()
	cancelled := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-cancelled
		_ = json.NewEncoder(w).Encode(protocol.TaskLease{Token: "lease-1", Task: protocol.Task{RunID: "run-1"}})
	}))
	defer server.Close()

	for name, poll := range map[string]func(context.Context) (protocol.TaskLease, error){
		"workflow": NewWorkflowTaskRuntimeHTTPClient(server.URL, nil, RuntimeHTTPClientOptions{}).PollWorkflowTask,
		"activity": func(ctx context.Context) (protocol.TaskLease, error) {
			return NewActivityRuntimeHTTPClient(server.URL, nil, RuntimeHTTPClientOptions{}).PollActivityTask(ctx, "default")
		},
	} {
		t.Run(name, func(t *testing.T) {
			cancelled = make(chan struct{})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotFirstResponseByte: func() {
				cancel()
				close(cancelled)
			}})
			lease, err := poll(ctx)
			if err != nil {
				t.Fatalf("应答到达之后取消，poll 不应失败: %v", err)
			}
			if lease.Token != "lease-1" || lease.Task.RunID != "run-1" {
				t.Fatalf("lease = %+v", lease)
			}
		})
	}
}

func TestPollCancelledBeforeResponseAbortsRequest(t *testing.T) {
	t.Parallel()
	requestGone := make(chan struct{})
	polling := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 读完请求体之后 Server 才能察觉连接断开（真实端点先解码请求）。
		_, _ = io.Copy(io.Discard, r.Body)
		close(polling)
		<-r.Context().Done()
		close(requestGone)
	}))
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-polling
		cancel()
	}()
	_, err := NewWorkflowTaskRuntimeHTTPClient(server.URL, nil, RuntimeHTTPClientOptions{}).PollWorkflowTask(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	<-requestGone
}

// silentThenAnswering 的第一个请求一直没有应答（连接失效而没有关闭），之后的请求应答 body。
type silentThenAnswering struct {
	requests int
	body     string
}

func (s *silentThenAnswering) RoundTrip(r *http.Request) (*http.Response, error) {
	s.requests++
	if s.requests == 1 {
		<-r.Context().Done()
		return nil, r.Context().Err()
	}
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(s.body)), Request: r}, nil
}

// 连接失效而没有关闭时，长轮询与其他可以重发的请求等到各自的上限就中止并重发；重发会再执行一次的请求一直等到 ctx 结束。
func TestUnansweredRequestIsSentAgain(t *testing.T) {
	// 断言耗时上限，不与其他用例抢 CPU。
	for name, test := range map[string]struct {
		call     func(context.Context, *http.Client) error
		requests int
		after    time.Duration
	}{
		"poll": {func(ctx context.Context, client *http.Client) error {
			lease, err := NewActivityRuntimeHTTPClient("http://server", client, RuntimeHTTPClientOptions{PollTimeout: 30 * time.Second}).PollActivityTask(ctx, "orders")
			if err == nil && lease.Token != "lease-2" {
				return fmt.Errorf("lease = %+v", lease)
			}
			return err
		}, 2, 30*time.Second + pollResponseGrace},
		"task report": {func(ctx context.Context, client *http.Client) error {
			return NewActivityRuntimeHTTPClient("http://server", client, RuntimeHTTPClientOptions{}).AckActivityTask(ctx, protocol.TaskLease{})
		}, 2, responseTimeout},
		"schedule trigger": {func(ctx context.Context, client *http.Client) error {
			_, err := NewWorkflowRuntimeHTTPClient("http://server", client, RuntimeHTTPClientOptions{}).TriggerSchedule(ctx, runtimeapi.WorkflowRuntimeScheduleRequest{})
			if !errors.Is(err, context.DeadlineExceeded) {
				return fmt.Errorf("err = %w, want the ctx deadline", err)
			}
			return nil
		}, 1, 10 * time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
				defer cancel()
				transport := &silentThenAnswering{body: `{"token":"lease-2"}`}
				began := time.Now()
				if err := test.call(ctx, &http.Client{Transport: transport}); err != nil {
					t.Fatal(err)
				}
				// 重发之前有一次最长 240ms 的退避。
				if took := time.Since(began); transport.requests != test.requests || took < test.after || took > test.after+time.Second {
					t.Fatalf("%d requests in %s, want %d in about %s", transport.requests, took, test.requests, test.after)
				}
			})
		})
	}
}

// Ack 与 Nack 不带任务的输入与心跳详情：两者各自在上限之内、合计超过 Server 的请求体上限时，任务照样能确认。
func TestLeaseReportsLeaveOutThePayload(t *testing.T) {
	t.Parallel()
	var bodies []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		bodies = append(bodies, string(body))
		_, _ = io.WriteString(w, "{}")
	}))
	defer server.Close()
	lease := protocol.TaskLease{Token: "lease-1", Task: protocol.Task{RunID: "run-1", TaskToken: "signed",
		Input: map[string]any{"doc": "PAYLOAD"}, LastHeartbeatDetails: map[string]any{"cursor": "PAYLOAD"}, Header: map[string]string{"tenant": "PAYLOAD"}}}
	activities := NewActivityRuntimeHTTPClient(server.URL, nil, RuntimeHTTPClientOptions{})
	workflows := NewWorkflowTaskRuntimeHTTPClient(server.URL, nil, RuntimeHTTPClientOptions{})
	for _, report := range []func(context.Context, protocol.TaskLease) error{
		activities.AckActivityTask, activities.NackActivityTask, workflows.AckWorkflowTask, workflows.NackWorkflowTask,
	} {
		if err := report(t.Context(), lease); err != nil {
			t.Fatal(err)
		}
	}
	if len(bodies) != 4 {
		t.Fatalf("requests = %d, want 4", len(bodies))
	}
	for _, body := range bodies {
		if strings.Contains(body, "PAYLOAD") || !strings.Contains(body, "lease-1") || !strings.Contains(body, "signed") {
			t.Errorf("body = %s, want the tokens without the payload", body)
		}
	}
	if lease.Task.Input == nil {
		t.Error("the caller's lease was changed")
	}
}

// deadPool 模拟连接池里的空闲连接全部失效而没有关闭：有失效连接时请求取到其中一条，一直没有应答；关闭空闲连接之后
// 新建的连接正常。
type deadPool struct {
	mu   sync.Mutex
	dead int
}

func (p *deadPool) RoundTrip(r *http.Request) (*http.Response, error) {
	p.mu.Lock()
	dead := p.dead > 0
	if dead {
		p.dead--
	}
	p.mu.Unlock()
	if dead {
		<-r.Context().Done()
		return nil, r.Context().Err()
	}
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("{}")), Request: r}, nil
}

// slowGateway 让每个请求排队 delay 之后才转给 Server；排队期间放弃的请求不再转发。
type slowGateway struct{ delay time.Duration }

func (g slowGateway) RoundTrip(r *http.Request) (*http.Response, error) {
	select {
	case <-time.After(g.delay):
		return (&deadPool{}).RoundTrip(r)
	case <-r.Context().Done():
		return nil, r.Context().Err()
	}
}

func (p *deadPool) CloseIdleConnections() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.dead = 0
}

// 正在执行的 Activity 的结果与心跳在各自的期限之内送达，attempt 不会超时重跑：已有连接全部静默失效时换连接重发；请求要
// 花掉大半个期限才到达 Server 时，重发不放弃已经发出的请求。
func TestReportsArriveInTime(t *testing.T) {
	t.Parallel()
	type call struct {
		window time.Duration
		send   func(context.Context, *ActivityRuntimeHTTPClient) error
	}
	report := func(window time.Duration) call {
		return call{window, func(ctx context.Context, client *ActivityRuntimeHTTPClient) error {
			ctx, cancel := context.WithTimeout(ctx, window)
			defer cancel()
			return client.CompleteActivityTask(ctx, protocol.Task{TaskToken: "signed"}, map[string]any{"ok": true}, nil)
		}}
	}
	// 心跳按 HeartbeatTimeout 的 80%（最多 60 秒）节流：余下的时间里没有送达，Server 判 attempt 超时。
	heartbeat := func(timeout time.Duration) call {
		interval := min(timeout*4/5, time.Minute)
		return call{timeout - interval, func(ctx context.Context, client *ActivityRuntimeHTTPClient) error {
			ctx, cancel := context.WithTimeout(ctx, interval)
			defer cancel()
			_, err := client.RecordActivityHeartbeat(ctx, protocol.Task{TaskToken: "signed", HeartbeatTimeout: timeout}, nil)
			return err
		}}
	}
	telemetry := tenutotel.Providers{TracerProvider: tracenoop.NewTracerProvider()}
	for name, test := range map[string]call{
		"result, 60s left": report(time.Minute), "result, 5s left": report(5 * time.Second),
		"heartbeat 5s": heartbeat(5 * time.Second), "heartbeat 20s": heartbeat(20 * time.Second),
		"heartbeat 1m": heartbeat(time.Minute), "heartbeat 5m": heartbeat(5 * time.Minute),
	} {
		for network, options := range map[string]struct {
			transport http.RoundTripper
			telemetry tenutotel.Providers
		}{
			"dead connections":                 {transport: &deadPool{dead: 256}},
			"dead connections, with telemetry": {&deadPool{dead: 256}, telemetry},
			"slow gateway":                     {transport: slowGateway{min(test.window, time.Minute) * 4 / 5}},
		} {
			t.Run(name+", "+network, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					client := NewActivityRuntimeHTTPClient("http://server", &http.Client{Transport: options.transport}, RuntimeHTTPClientOptions{Telemetry: options.telemetry})
					began := time.Now()
					var calls sync.WaitGroup
					for range 40 {
						calls.Go(func() {
							if err := test.send(t.Context(), client); err != nil {
								t.Error(err)
							}
							//lint:allow paralleltime synctest 的虚拟时钟不受机器快慢影响
							if took := time.Since(began); took >= test.window {
								t.Errorf("arrived after %s, want within %s", took, test.window)
							}
						})
					}
					calls.Wait()
				})
			})
		}
	}
}

// encodeOnce 统计请求被编码的次数。
type encodeOnce struct{ encoded *atomic.Int64 }

func (r encodeOnce) MarshalJSON() ([]byte, error) {
	r.encoded.Add(1)
	return []byte("{}"), nil
}

// 重发使用调用开始时的编码：重发可能在调用返回之后才开始，那时 Activity 已经在改动同一份心跳 details。
func TestResentRequestIsEncodedOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var encoded atomic.Int64
		client := &http.Client{Transport: slowGateway{10 * time.Second}}
		if err := runtimePostWithin(t.Context(), time.Second, RetryPolicy{}, client, "http://server", "/", "api", nil, encodeOnce{&encoded}, nil); err != nil {
			t.Fatal(err)
		}
		if got := encoded.Load(); got != 1 {
			t.Fatalf("the request was encoded %d times, want 1", got)
		}
	})
}
