package client_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/donutnomad/tenuto/sdk/client"
)

// 没有返回体的调用。
func callsWithoutResponse(c client.Client) map[string]func(context.Context) error {
	return map[string]func(context.Context) error{
		"signal":          func(ctx context.Context) error { return c.SignalWorkflow(ctx, "w", "", "s", nil) },
		"cancel":          func(ctx context.Context) error { return c.CancelWorkflow(ctx, "w", "") },
		"terminate":       func(ctx context.Context) error { return c.TerminateWorkflow(ctx, "w", "", "reason") },
		"schedule pause":  func(ctx context.Context) error { return c.ScheduleClient().GetHandle(ctx, "s").Pause(ctx) },
		"schedule delete": func(ctx context.Context) error { return c.ScheduleClient().GetHandle(ctx, "s").Delete(ctx) },
	}
}

func dialGateway(t *testing.T, handler http.HandlerFunc) client.Client {
	t.Helper()
	gateway := httptest.NewServer(handler)
	t.Cleanup(gateway.Close)
	c, err := client.Dial(client.Options{HostPort: gateway.URL})
	must(t, err)
	t.Cleanup(c.Close)
	return c
}

// 网关把请求重定向到登录页（POST 变成 GET），或直接以 200 应答 HTML：请求没有到达 Server，调用返回错误。
func TestGatewayLoginPageIsNotSuccess(t *testing.T) {
	t.Parallel()
	loginPage := func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = io.WriteString(w, "<html>please sign in</html>")
	}
	gateways := map[string]http.HandlerFunc{"200": func(w http.ResponseWriter, r *http.Request) { loginPage(w) }}
	for _, status := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther} {
		gateways[fmt.Sprint(status)] = func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/login" {
				http.Redirect(w, r, "/login", status)
				return
			}
			loginPage(w)
		}
	}
	for name, handler := range gateways {
		t.Run(name, func(t *testing.T) {
			for call, run := range callsWithoutResponse(dialGateway(t, handler)) {
				if err := run(context.Background()); err == nil {
					t.Errorf("%s reported success", call)
				}
			}
		})
	}
}

// 307、308 保留方法与请求体，经重定向的调用照常生效。
func TestPreservingRedirectsStillReachTheServer(t *testing.T) {
	t.Parallel()
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			env := newTestEnv(t, false)
			env.register("waiting", waitingSrc)
			env.execute("waiting", "w")
			c := dialGateway(t, func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, env.url+r.URL.Path, status)
			})
			ctx := context.Background()
			must(t, c.SignalWorkflow(ctx, "w", "", "s", map[string]any{}))
			must(t, c.TerminateWorkflow(ctx, "w", "", "done"))
			description, err := env.client.DescribeWorkflowExecution(ctx, "w", "")
			must(t, err)
			if description.Status != client.WorkflowExecutionStatusTerminated {
				t.Fatalf("status = %s", description.Status)
			}
		})
	}
}
