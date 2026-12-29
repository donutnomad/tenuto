package runtimeclient

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"
)

const (
	h2FrameData      = 0x0
	h2FrameHeaders   = 0x1
	h2FrameRSTStream = 0x3
	h2FrameSettings  = 0x4
	h2FrameGoAway    = 0x7
	h2FlagEndStream  = 0x1
	h2FlagAck        = 0x1
)

func writeH2Frame(conn net.Conn, kind, flags byte, streamID uint32, payload []byte) {
	frame := []byte{byte(len(payload) >> 16), byte(len(payload) >> 8), byte(len(payload)), kind, flags}
	frame = binary.BigEndian.AppendUint32(frame, streamID)
	_, _ = conn.Write(append(frame, payload...))
}

// serveH2 是明文 HTTP/2 对端：读完每个请求后执行 respond，respond 返回 false 时关闭连接。
func serveH2(t *testing.T, respond func(conn net.Conn, streamID uint32) bool) string {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = conn.Close() }()
				if _, err := io.ReadFull(conn, make([]byte, len("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"))); err != nil {
					return
				}
				writeH2Frame(conn, h2FrameSettings, 0, 0, nil)
				header := make([]byte, 9)
				for {
					if _, err := io.ReadFull(conn, header); err != nil {
						return
					}
					length := int64(header[0])<<16 | int64(header[1])<<8 | int64(header[2])
					if _, err := io.CopyN(io.Discard, conn, length); err != nil {
						return
					}
					kind, flags, streamID := header[3], header[4], binary.BigEndian.Uint32(header[5:])&(1<<31-1)
					if kind == h2FrameSettings && flags&h2FlagAck == 0 {
						writeH2Frame(conn, h2FrameSettings, h2FlagAck, 0, nil)
					}
					if (kind == h2FrameHeaders || kind == h2FrameData) && flags&h2FlagEndStream != 0 && !respond(conn, streamID) {
						return
					}
				}
			}()
		}
	}()
	return "http://" + listener.Addr().String()
}

func goAwayPayload(lastStreamID, code uint32) []byte {
	return binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, lastStreamID), code)
}

func h2Attempts(t *testing.T, client *http.Client, baseURL string, mode retryMode, served *atomic.Int32) (int32, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	policy := RetryPolicy{InitialInterval: time.Millisecond}.normalized()
	served.Store(0)
	err := runtimePostRetrying(ctx, policy, mode, client, baseURL, "/x", "test", nil, struct{}{}, &struct{}{})
	return served.Load(), err
}

// HTTP/2 上的流重置与 GOAWAY：对端可能已经处理的失败只重试可重发的调用，对端声明没有处理的失败两类调用都重试。
func TestRetryHTTP2Failures(t *testing.T) {
	t.Parallel()
	plaintextH2 := new(http.Protocols)
	plaintextH2.SetUnencryptedHTTP2(true)

	for _, tc := range []struct {
		name string
		// fail 让第一个请求失败；之后的请求得到 200。
		fail      func(conn net.Conn, streamID uint32) bool
		processed bool
	}{
		{name: "goaway then close", processed: true, fail: func(conn net.Conn, streamID uint32) bool {
			writeH2Frame(conn, h2FrameGoAway, 0, 0, goAwayPayload(streamID, 0))
			return false
		}},
		{name: "goaway leaves the request unprocessed", fail: func(conn net.Conn, _ uint32) bool {
			writeH2Frame(conn, h2FrameGoAway, 0, 0, goAwayPayload(0, 0x2))
			return true
		}},
		{name: "rst internal error", processed: true, fail: func(conn net.Conn, streamID uint32) bool {
			writeH2Frame(conn, h2FrameRSTStream, 0, streamID, binary.BigEndian.AppendUint32(nil, 0x2))
			return true
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var served atomic.Int32
			baseURL := serveH2(t, func(conn net.Conn, streamID uint32) bool {
				if served.Add(1) == 1 {
					return tc.fail(conn, streamID)
				}
				// :status 200 在 HPACK 静态表的第 8 项。
				writeH2Frame(conn, h2FrameHeaders, 0x4, streamID, []byte{0x88})
				writeH2Frame(conn, h2FrameData, h2FlagEndStream, streamID, []byte("{}"))
				return true
			})
			for _, mode := range []retryMode{retryIdempotent, retryUnsent} {
				transport := &http.Transport{Protocols: plaintextH2}
				attempts, err := h2Attempts(t, &http.Client{Transport: transport}, baseURL, mode, &served)
				transport.CloseIdleConnections()
				retried := mode == retryIdempotent || !tc.processed
				if retried && (err != nil || attempts != 2) {
					t.Errorf("mode %d: attempts = %d, err = %v; want a successful retry", mode, attempts, err)
				}
				if !retried && (err == nil || attempts != 1) {
					t.Errorf("mode %d: attempts = %d, err = %v; want the first failure", mode, attempts, err)
				}
			}
		})
	}

	t.Run("tls server aborts the handler", func(t *testing.T) {
		var served atomic.Int32
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if served.Add(1) == 1 {
				panic(http.ErrAbortHandler)
			}
			_, _ = io.WriteString(w, "{}")
		}))
		server.EnableHTTP2 = true
		server.StartTLS()
		defer server.Close()
		if attempts, err := h2Attempts(t, server.Client(), server.URL, retryIdempotent, &served); err != nil || attempts != 2 {
			t.Fatalf("attempts = %d, err = %v", attempts, err)
		}
	})

	for code, want := range map[uint32]bool{h2RefusedStream: true, 0x2: false, 0x8: false} {
		err := &transportError{err: &url.Error{Op: "Post", URL: "https://x", Err: h2StreamError{StreamID: 3, Code: code}}}
		if !retryable(err, retryIdempotent) || retryable(err, retryUnsent) != want {
			t.Errorf("stream error code %d: idempotent=%v unsent=%v", code, retryable(err, retryIdempotent), retryable(err, retryUnsent))
		}
	}
}
