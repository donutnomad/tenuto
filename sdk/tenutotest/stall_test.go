package tenutotest_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/sdk/tenutotest"
	"github.com/donutnomad/tenuto/sdk/tenutotest/testdata/flows"
)

// listen 在气泡里留下一个等网络的 goroutine，与 keep-alive 连接或回调里启动的服务端相同。
func listen(t *testing.T) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = listener.Accept() }()
}

func TestStoppedClockPanicsWithTheCause(t *testing.T) {
	expectStall(t, func(t *testing.T) {
		tenutotest.Run(t, options(t), func(env *tenutotest.Env) {
			if err := env.RunWorkflow(flows.ChargeFlowWorkflowType, flows.ChargeFlowInput{StartToClose: time.Minute}, nil); err != nil {
				t.Fatal(err)
			}
			listen(t)
			time.Sleep(time.Hour)
		})
	}, "Real Activities executed so far: flows.charge.")
}

// 回调已经返回时，留下的 goroutine 让气泡结束不了。
func TestLeftoverNetworkReaderPanics(t *testing.T) {
	expectStall(t, func(t *testing.T) {
		tenutotest.Run(t, options(t), func(env *tenutotest.Env) { listen(t) })
	}, "No real Activity has run yet")
}

func expectStall(t *testing.T, scenario func(t *testing.T), wants ...string) {
	t.Helper()
	output, err, child := runScenario(t, func(t *testing.T) {
		tenutotest.SetStallLimit(100*time.Millisecond, 10)
		scenario(t)
	})
	if child {
		return
	}
	if err == nil || strings.Contains(output, "test timed out") {
		t.Fatalf("err = %v, want the stall panic:\n%s", err, output)
	}
	checkOutput(t, output, append(wants, "panic: tenutotest: the test clock has stopped", "DisableKeepAlives")...)
}

// 总时长超过判定上限、但一直有进展的测试照常通过：每次请求耗实际时间，Activity 一个接一个执行。
func TestSlowButMovingTestIsNotStopped(t *testing.T) {
	output, err, child := runScenario(t, func(t *testing.T) {
		tenutotest.SetStallLimit(100*time.Millisecond, 10)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			time.Sleep(400 * time.Millisecond)
			_, _ = w.Write([]byte("ok"))
		}))
		defer server.Close()
		connection := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
		tenutotest.Run(t, options(t), func(env *tenutotest.Env) {
			env.OnActivity(flows.Charge).Do(func(context.Context, flows.ChargeInput) (flows.ChargeOutput, error) {
				response, err := connection.Get(server.URL)
				if err != nil {
					return flows.ChargeOutput{}, err
				}
				defer response.Body.Close()
				body, err := io.ReadAll(response.Body)
				return flows.ChargeOutput{Receipt: string(body)}, err
			})
			for range 4 {
				var out flows.Result
				if err := env.RunWorkflow(flows.ChargeFlowWorkflowType, flows.ChargeFlowInput{StartToClose: time.Minute}, &out); err != nil || out.Receipt != "ok" {
					t.Fatalf("out = %+v %v", out, err)
				}
			}
		})
	})
	if !child && err != nil {
		t.Fatalf("%v:\n%s", err, output)
	}
}
