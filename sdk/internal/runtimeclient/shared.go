package runtimeclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"strings"
	"time"

	"github.com/donutnomad/tenuto/internal/jsonvalue"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/runtimeapi"
	tenutotel "github.com/donutnomad/tenuto/telemetry"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// RuntimeHTTPClientOptions 配置 runtime HTTP 客户端：长轮询时长、遥测与瞬时错误的重试。
type RuntimeHTTPClientOptions struct {
	PollTimeout time.Duration
	Telemetry   tenutotel.Providers
	Retry       RetryPolicy
}

func normalizeRuntimeHTTPClientOptions(options RuntimeHTTPClientOptions) RuntimeHTTPClientOptions {
	options.Retry = options.Retry.normalized()
	if options.PollTimeout <= 0 {
		options.PollTimeout = runtimeapi.DefaultRuntimePollTimeout
	}
	if options.PollTimeout > runtimeapi.MaxRuntimePollTimeout {
		options.PollTimeout = runtimeapi.MaxRuntimePollTimeout
	}
	return options
}

func runtimeHTTPClient(client *http.Client, providers tenutotel.Providers) *http.Client {
	if client == nil {
		client = http.DefaultClient
	}
	if providers.TracerProvider == nil && providers.MeterProvider == nil && providers.Propagator == nil {
		return client
	}
	providers = tenutotel.Resolve(providers)
	cloned := *client
	transport := cloned.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	cloned.Transport = &instrumentedTransport{base: transport, RoundTripper: otelhttp.NewTransport(
		transport,
		otelhttp.WithTracerProvider(providers.TracerProvider),
		otelhttp.WithMeterProvider(providers.MeterProvider),
		otelhttp.WithPropagators(providers.Propagator),
	)}
	return &cloned
}

// instrumentedTransport 把 http.Client.CloseIdleConnections 传到底层 Transport；otelhttp.Transport 没有实现它。
type instrumentedTransport struct {
	http.RoundTripper
	base http.RoundTripper
}

func (t *instrumentedTransport) CloseIdleConnections() {
	if closer, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}

// StatusError 是非 2xx 应答：保留状态码与响应体（4xx 与 504 是错误文本，update 拒绝是 Failure JSON），
// 由 sdk/client 映射成 SDK 的错误类型。
type StatusError struct {
	API    string
	Status string
	Code   int
	Body   string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("%s %s: %s", e.API, e.Status, e.Body)
}

// Is 让由请求本身引起、重发也不会成功的应答（400、404、409、413、422）满足 errors.Is(err, protocol.ErrInvalidRequest)，
// 与进程内调用的错误一致：Worker 据此不立即退回这份投递。413 另外满足 protocol.ErrPayloadTooLarge：Workflow Task
// 的提交因此记为 payload_size_limit_exceeded 失败。
func (e *StatusError) Is(target error) bool {
	if target == protocol.ErrPayloadTooLarge {
		return e.Code == http.StatusRequestEntityTooLarge
	}
	if target != protocol.ErrInvalidRequest {
		return false
	}
	switch e.Code {
	case http.StatusBadRequest, http.StatusNotFound, http.StatusConflict, http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity:
		return true
	}
	return false
}

// workerInfoHeaders 把 ctx 携带的 Worker 信息写进请求头；ctx 没有 Worker 信息时返回 nil。
func workerInfoHeaders(ctx context.Context) func(*http.Request) {
	info, ok := protocol.WorkerInfoFrom(ctx)
	if !ok {
		return nil
	}
	return func(httpReq *http.Request) {
		protocol.ApplyWorkerInfoHeaders(httpReq, info)
	}
}

// withoutPayload 去掉任务的输入、心跳详情与 header。Server 按租约 token 与签名的 task token 处理 Ack、Nack，不读这些载荷；带上它们时
// 大载荷的任务超过请求体上限，永远确认不了。
func withoutPayload(lease protocol.TaskLease) protocol.TaskLease {
	lease.Task.Input = nil
	lease.Task.LastHeartbeatDetails = nil
	lease.Task.Header = nil
	return lease
}

// pollResponseGrace 是长轮询的应答在 Server 等待时长之外最多还能晚到多久。
const pollResponseGrace = 15 * time.Second

// responseTimeout 是其余可以重发的请求等应答的上限：大于 Server 单条数据库查询的缺省上限（60 秒）与 Update 等结果的 20 秒。
const responseTimeout = 75 * time.Second

// minResponseTimeout 是必须在期限内送达的上报第一次等应答的下限。
const minResponseTimeout = 2 * time.Second

// firstResponseTimeout 是必须在 ctx 的期限内送达的上报第一次重发之前的等待时长。之后间隔加倍：期限之内换连接再发两次。
func firstResponseTimeout(ctx context.Context) time.Duration {
	deadline, ok := ctx.Deadline()
	if !ok {
		return responseTimeout
	}
	return min(max(time.Until(deadline)/6, minResponseTimeout), responseTimeout)
}

// errUnanswered 表示请求超过上限仍没有应答。连接可能已经失效而没有关闭（负载均衡后面的副本断电、防火墙丢掉连接表项），
// 操作系统要十几分钟才报告它断开：中止请求，重发时换一条连接。
var errUnanswered = errors.New("the request was not answered in time; the connection may be dead")

// unanswered 把 ctx 因上限到期而中止的请求的错误换成可以重试的 errUnanswered。
func unanswered(ctx context.Context, err error) error {
	if err != nil && context.Cause(ctx) == errUnanswered {
		return &transportError{err: errUnanswered}
	}
	return err
}

// runtimePoll 发起长轮询，wait 是 Server 端的等待时长，瞬时错误按 retry 重试（长轮询可以重发：连接断开时 Server 交还已领取的任务）。
// ctx 在应答到达之前取消（Worker 停止）时中止请求：Server 看到连接断开，把这次 poll
// 已领取的任务立即交还。应答的首个字节到达之后任务已经交出，ctx 取消不再中止读取，lease 照常返回给 Worker 处理。
func runtimePoll(ctx context.Context, wait time.Duration, retry RetryPolicy, client *http.Client, baseURL, path, apiName string, applyHeaders func(*http.Request), req, resp any) error {
	return retry.do(ctx, retryIdempotent, func() error {
		return runtimePollOnce(ctx, wait+pollResponseGrace, client, baseURL, path, apiName, applyHeaders, req, resp)
	})
}

func runtimePollOnce(ctx context.Context, limit time.Duration, client *http.Client, baseURL, path, apiName string, applyHeaders func(*http.Request), req, resp any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	requestCtx, abort := context.WithTimeoutCause(context.WithoutCancel(ctx), limit, errUnanswered)
	defer abort()
	stopAbort := context.AfterFunc(ctx, abort)
	defer stopAbort()
	requestCtx = httptrace.WithClientTrace(requestCtx, &httptrace.ClientTrace{
		GotFirstResponseByte: func() { stopAbort() },
	})
	err := unanswered(requestCtx, runtimePost(requestCtx, client, baseURL, path, apiName, applyHeaders, req, resp))
	if err != nil && ctx.Err() != nil && errors.Is(err, context.Canceled) {
		return ctx.Err()
	}
	return err
}

// runtimePostRetrying 按 mode 与 retry 重试 runtimePost 的瞬时错误。可以重发的请求每次最多等 responseTimeout；重发会再执行
// 一次的请求一直等到 ctx 结束。
func runtimePostRetrying(ctx context.Context, retry RetryPolicy, mode retryMode, client *http.Client, baseURL, path, apiName string, applyHeaders func(*http.Request), req, resp any) error {
	if mode == retryIdempotent {
		return runtimePostWithin(ctx, responseTimeout, retry, client, baseURL, path, apiName, applyHeaders, req, resp)
	}
	return retry.do(ctx, mode, func() error {
		return runtimePost(ctx, client, baseURL, path, apiName, applyHeaders, req, resp)
	})
}

// runtimePostWithin 发送可以重发的请求：limit 之内没有应答时换一条连接再发一次，之后间隔加倍，总共最多等 responseTimeout。
// 已经发出的请求继续等，先得到的应答或错误生效：连接失效时期限之内还能送达；只是网络或网关慢时，前面的请求也不会因为重发作废。
func runtimePostWithin(ctx context.Context, limit time.Duration, retry RetryPolicy, client *http.Client, baseURL, path, apiName string, applyHeaders func(*http.Request), req, resp any) error {
	type answer struct {
		body json.RawMessage
		err  error
	}
	// 只编码一次：重发可能在调用返回之后才开始，那时调用方已经可以改动 req 引用的数据。
	encoded, err := json.Marshal(req)
	if err != nil {
		return err
	}
	return retry.do(ctx, retryIdempotent, func() error {
		ctx, cancel := context.WithTimeoutCause(ctx, responseTimeout, errUnanswered)
		defer cancel()
		answers, answered := make(chan answer), make(chan struct{})
		defer close(answered)
		send := func() {
			var a answer
			var body any
			if resp != nil {
				body = &a.body
			}
			a.err = runtimePost(ctx, client, baseURL, path, apiName, applyHeaders, json.RawMessage(encoded), body)
			select {
			case answers <- a:
			case <-answered:
			}
		}
		for wait := limit; ; wait *= 2 {
			go send()
			var resend <-chan time.Time
			if wait < responseTimeout {
				resend = time.After(wait)
			}
			select {
			case a := <-answers:
				if a.err != nil || resp == nil {
					return unanswered(ctx, a.err)
				}
				return jsonvalue.Decode(bytes.NewReader(a.body), resp)
			case <-resend:
				client.CloseIdleConnections()
			}
		}
	})
}

// runtimePost 发一次 JSON POST。apiName 前缀非 2xx 的错误文本；applyHeaders 可以为 nil，非 nil 时写入额外的请求头
// （Worker 信息）。连接失败、连接中断、读应答体失败与 2xx 空 body 包成 *transportError，供重试判定。
//
// 等到 ctx 的期限仍没有应答时关闭空闲连接：它们可能与这一条同时失效，留着会让之后的请求逐个取到失效的连接。
func runtimePost(ctx context.Context, client *http.Client, baseURL, path, apiName string, applyHeaders func(*http.Request), req, resp any) error {
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if applyHeaders != nil {
		applyHeaders(httpReq)
	}
	httpResp, err := client.Do(httpReq)
	if err != nil {
		if ctx.Err() != nil {
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				client.CloseIdleConnections()
			}
			return err
		}
		return &transportError{err: err}
	}
	defer httpResp.Body.Close()
	if final := httpResp.Request; final != nil && final.Method != http.MethodPost {
		// 301/302/303 重定向把 POST 换成 GET，请求体没有送到 Server；307/308 保留方法与请求体，照常处理。
		return fmt.Errorf("%s: request was redirected to %s as %s, so its body never reached the server; check the gateway in front of it", apiName, final.URL.Redacted(), final.Method)
	}
	if httpResp.StatusCode == http.StatusNoContent {
		return protocol.ErrTaskPollTimeout
	}
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		data, _ := io.ReadAll(io.LimitReader(httpResp.Body, 8192))
		return &StatusError{
			API:    apiName,
			Status: httpResp.Status,
			Code:   httpResp.StatusCode,
			Body:   strings.TrimSpace(string(data)),
		}
	}
	data, err := io.ReadAll(httpResp.Body)
	if err != nil {
		if ctx.Err() != nil {
			return err
		}
		return &transportError{err: err}
	}
	if len(bytes.TrimSpace(data)) == 0 {
		// 每个成功应答都带 JSON body（204 已在上面处理）；空 body 的 2xx 说明应答没有完整送达或 Server 没有处理请求，
		// 不能当作成功。
		return &transportError{err: fmt.Errorf("%s: HTTP %d with empty body: %w", apiName, httpResp.StatusCode, io.ErrUnexpectedEOF)}
	}
	if resp == nil {
		if !json.Valid(data) {
			return fmt.Errorf("%s: HTTP %d with a non-JSON body; check the gateway in front of the server", apiName, httpResp.StatusCode)
		}
		return nil
	}
	// 应答里的用户载荷（Activity 输入、心跳详情、Query 结果、Update 结果、History）保留数字的精确值。
	return jsonvalue.Decode(bytes.NewReader(data), resp)
}
