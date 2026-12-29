package client_test

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/donutnomad/tenuto/protocol/runtimeapi"
	"github.com/donutnomad/tenuto/sdk/client"
)

// Dial 自建的 HTTP 客户端在并发请求之间复用连接：连接数不随请求数增长。
func TestDialReusesConnectionsAcrossConcurrentRequests(t *testing.T) {
	t.Parallel()
	const workers, rounds = 32, 10
	var opened atomic.Int64
	arrived := make(chan struct{}, workers)
	var release sync.WaitGroup
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		arrived <- struct{}{}
		release.Wait() // 一轮的请求全部到达之后一起应答，每一轮都用满 workers 条连接
		_ = json.NewEncoder(w).Encode(runtimeapi.RunListResult{})
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			opened.Add(1)
		}
	}
	server.Start()
	defer server.Close()
	c, err := client.Dial(client.Options{HostPort: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for range rounds {
		release.Add(1)
		var wg sync.WaitGroup
		for range workers {
			wg.Go(func() {
				if _, err := c.ListWorkflow(t.Context(), client.ListWorkflowOptions{}); err != nil {
					t.Error(err)
				}
			})
		}
		for range workers {
			<-arrived
		}
		release.Done()
		wg.Wait()
	}
	if n := opened.Load(); n > 2*workers {
		t.Fatalf("%d connections for %d requests with %d in flight", n, workers*rounds, workers)
	}
}
