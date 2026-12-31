package tenutotest

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	"github.com/donutnomad/tenuto/internal/jsonvalue"
	"github.com/donutnomad/tenuto/internal/longpoll"
	"github.com/donutnomad/tenuto/protocol/runtimeapi"
)

// transport 在调用方的 goroutine 里直接运行 handler。走网络不行：synctest 不把等网络的 goroutine 算作在等待，
// 时间就不会前进。runtime HTTP 的应答都是一次写完的 JSON 或 204，所以整个缓冲后返回。
type transport struct {
	env     *Env
	handler http.Handler
	// system 为 false 的是给测试代码的连接：测试失败后请求立即返回原因，用 context.Background() 等结果的调用
	// 才不会一直挂着。
	system bool
}

// longPoll 长于整个测试：空闲的长轮询一次也不到期。
func (t *transport) longPoll() time.Duration { return 2 * t.env.options.MaxTime }

// RoundTrip 实现 http.RoundTripper：状态码、响应头、204 与取消的表现与走网络时相同。
func (t *transport) RoundTrip(r *http.Request) (*http.Response, error) {
	var body []byte
	if r.Body != nil {
		var err error
		body, err = io.ReadAll(r.Body)
		_ = r.Body.Close()
		if err != nil {
			return nil, err
		}
	}
	t.env.guard.beat()
	client := r.Context()
	if err := context.Cause(client); err != nil {
		return nil, err
	}
	if !t.system {
		if err := context.Cause(t.env.ctx); err != nil {
			return nil, err
		}
	}
	if r.URL.Path == runtimeapi.WorkflowTaskRuntimeFailedPath {
		var failed runtimeapi.WorkflowTaskRuntimeFailedRequest
		if err := json.Unmarshal(body, &failed); err == nil {
			t.env.taskFailed(failed)
		}
	}

	// 与真实连接一样，handler 拿到的是全新的 context，只在调用方取消时跟着取消，不带调用方 context 里的值。
	ctx, cancel := context.WithCancel(longpoll.With(context.Background(), t.longPoll()))
	defer cancel()
	defer context.AfterFunc(client, cancel)()
	if !t.system {
		defer context.AfterFunc(t.env.ctx, cancel)()
	}
	request := r.Clone(ctx)
	request.RequestURI = r.URL.RequestURI()
	request.Body = io.NopCloser(bytes.NewReader(body))
	recorder := httptest.NewRecorder()
	completion := r.URL.Path == runtimeapi.WorkflowTaskRuntimeCompletePath
	if completion && t.env.beforeCompletion != nil {
		t.env.beforeCompletion()
	}
	t.handler.ServeHTTP(recorder, request)
	// 测试的 Worker 不开执行缓存，命令只经这一个端点提交。
	if completion {
		var completed runtimeapi.WorkflowTaskRuntimeCompleteRequest
		if err := jsonvalue.Unmarshal(body, &completed); err == nil {
			t.env.taskCompleted(completed, recorder.Code, strings.TrimSpace(recorder.Body.String()))
		}
	}

	// 取消之后 handler 什么都不写，或应答 503 让调用方重发。写出了结果的照常返回：领到的任务丢掉就要等超时才重投。
	if ctx.Err() != nil && (recorder.Code >= http.StatusInternalServerError || recorder.Code == http.StatusOK && recorder.Body.Len() == 0) {
		if err := context.Cause(client); err != nil {
			return nil, err
		}
		return nil, context.Cause(t.env.ctx)
	}
	response := recorder.Result()
	response.Request = r
	if response.StatusCode == http.StatusNoContent {
		response.Body, response.ContentLength = http.NoBody, 0
	}
	return response, nil
}
