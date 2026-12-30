package worker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"math/big"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/internal/runtimectx"
	"github.com/donutnomad/tenuto/protocol/runtimeapi"
	"github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/sdk/apperror"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/worker"
)

const userValuesWorkflowSrc = `package orders

import (
	"time"

	workflow "github.com/donutnomad/tenuto/sdk/workflow"
	"example.com/orders"
)

type Input struct {
	Method map[string]any
}

func Pay(ctx workflow.Context, in Input) error {
	options := workflow.ActivityOptions{StartToCloseTimeout: 5 * time.Second}
	if err := workflow.ExecuteActivity(ctx, orders.Charge, in, options).Get(ctx, nil); err != nil {
		return err
	}
	return workflow.ExecuteActivity(ctx, orders.Reject, in, options).Get(ctx, nil)
}
`

const (
	wideInteger  = "123456789012345678901234567890"
	longFraction = "0.1234567890123456789012345"
)

type payMethod interface{ last4() string }

type payCard struct{ Last4 string }

func (c payCard) last4() string { return c.Last4 }

// MarshalJSON 写出类型字段，解码函数按它选择实现。
func (c payCard) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]string{"type": "card", "last4": c.Last4})
}

var payMethodUnmarshalers = jsonv2.UnmarshalFromFunc(func(decoder *jsontext.Decoder, method *payMethod) error {
	var wire *struct{ Type, Last4 string }
	if err := jsonv2.UnmarshalDecode(decoder, &wire); err != nil {
		return err
	}
	switch {
	case wire == nil:
		*method = nil
	case wire.Type == "card":
		*method = payCard{Last4: wire.Last4}
	default:
		return errors.New("unknown payment method " + wire.Type)
	}
	return nil
})

type rejectInput struct{ Method map[string]any }

type rejection struct {
	Amount big.Int
	Rate   json.Number
	Method payMethod
	Extra  any
}

// 超过 64 位的整数、25 位小数与接口值经 HTTP Client、Server、History 与 Worker 往返不变。
func TestUserValuesRoundTripE2E(t *testing.T) {
	t.Parallel()
	hostPort, stop := startExampleServer()
	t.Cleanup(stop)
	c, err := client.Dial(client.Options{HostPort: hostPort, JSONUnmarshalers: payMethodUnmarshalers})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	amount, _ := new(big.Int).SetString(wideInteger, 10)

	registry := activity.NewRegistry()
	charged := make(chan string, 1)
	for _, err := range []error{
		registry.Register("orders.Charge", func(ctx context.Context, in map[string]any) (map[string]any, error) {
			// 契约还不接受接口字段，这里只核对 Worker 把 Client 的解码函数带给了 Activity 的解码代码。
			if runtimectx.JSONUnmarshalersFrom(ctx) != payMethodUnmarshalers {
				return nil, apperror.NewNonRetryable("the worker lost the client's unmarshalers", "Lost", nil)
			}
			method, _ := in["Method"].(map[string]any)
			last4, _ := method["last4"].(string)
			charged <- last4
			return map[string]any{"Amount": *amount, "Balance": amount, "Rate": json.Number(longFraction)}, nil
		}),
		activity.RegisterActivityOnQueue(registry, "orders", "orders.Reject", func(_ context.Context, in rejectInput) (struct{}, error) {
			last4, _ := in.Method["last4"].(string)
			return struct{}{}, apperror.NewNonRetryable("rejected", "Rejected", nil,
				rejection{Amount: *amount, Rate: longFraction, Method: payCard{Last4: last4}, Extra: amount})
		}),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	startE2EWorker(t, ctx, c, worker.Options{
		Workflows:  []registration.Definition{e2eDefinition(t, "userValues", "Pay", userValuesWorkflowSrc)},
		Activities: registry, BuildID: "user-values", ActivityTaskQueues: []string{"orders"},
	})

	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "user-values"}, "userValues", struct {
		Method payMethod
		Total  big.Int
	}{Method: payCard{Last4: "1234"}, Total: *amount})
	if err != nil {
		t.Fatal(err)
	}
	err = run.Get(ctx, nil)
	var appErr *apperror.Error
	if !errors.As(err, &appErr) {
		t.Fatalf("Get = %v, want the Activity's application error", err)
	}
	for appErr.Type() != "Rejected" {
		if !errors.As(appErr.Unwrap(), &appErr) {
			t.Fatalf("Get = %v, want a Rejected cause", err)
		}
	}
	var details rejection
	if err := appErr.Details(&details); err != nil {
		t.Fatal(err)
	}
	if details.Amount.String() != wideInteger || details.Rate != longFraction || details.Method != (payCard{Last4: "1234"}) || details.Extra != float64(1.2345678901234568e29) {
		t.Fatalf("details = %v %s %#v %#v", &details.Amount, details.Rate, details.Method, details.Extra)
	}
	if last4 := <-charged; last4 != "1234" {
		t.Fatalf("activity input method = %q", last4)
	}

	// History 保存原文；经 Client 读到的 map 里是 float64。
	body, err := json.Marshal(runtimeapi.WorkflowRuntimeHistoryPageRequest{
		WorkflowID: run.GetID(), HistoryPageRequest: runtimeapi.HistoryPageRequest{RunID: run.GetRunID(), PageSize: 100},
	})
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, hostPort+runtimeapi.WorkflowRuntimeHistoryPagePath, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"Total":` + wideInteger, `"Amount":` + wideInteger, `"Balance":` + wideInteger, `"Rate":` + longFraction} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("history lacks %s: %s", want, raw)
		}
	}
	events := c.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID())
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		if started := event.WorkflowStarted; started != nil && started.Input["Total"] != float64(1.2345678901234568e29) {
			t.Errorf("history input = %#v", started.Input)
		}
	}
}
