package typed_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/actor/typed"
	"github.com/viethoangcr/go-durable-objects/client"
)

func counterManager(t *testing.T) *actor.Manager {
	t.Helper()
	m, err := actor.NewManager(actor.Registry{"counter": counterDefinition()}, actor.NewVolatile(8<<20), actor.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	return m
}

func dial(t *testing.T, handler http.Handler, retry client.RetryOptions) typed.ClientInvoker {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	c, err := client.New(client.Config{BaseURL: srv.URL, Retry: retry})
	if err != nil {
		t.Fatal(err)
	}
	return typed.NewClientInvoker(c)
}

func TestClientInvokerEndToEnd(t *testing.T) {
	inv := dial(t, actor.Server{Manager: counterManager(t)}.HTTP(), client.RetryOptions{})
	for range 2 { // the second call replays
		if got, err := addMethod.Call(t.Context(), inv, "room/1", "k1", addReq{Delta: 7}); err != nil || got.Value != 7 {
			t.Fatalf("add = %+v, %v; want 7", got, err)
		}
	}
	if got, err := getMethod.Call(t.Context(), inv, "room/1", struct{}{}); err != nil || got.Value != 7 {
		t.Fatalf("get = %+v, %v; want 7", got, err)
	}

	request := func(namespace, method, key, payload string) *actor.Request {
		return &actor.Request{Namespace: namespace, ActorId: "room/1", Method: method, IdempotencyKey: key, Payload: []byte(payload)}
	}
	withMetadata := request("counter", "get", "", "")
	withMetadata.Metadata = map[string]string{"a": "b"}
	for name, tc := range map[string]struct {
		req        *actor.Request
		want, kind error
	}{
		"reused key":         {request("counter", "add", "k1", `{"delta":9}`), actor.ErrConflict, client.ErrConflict},
		"malformed payload":  {request("counter", "add", "k2", `{`), actor.ErrInvalid, client.ErrInvalid},
		"empty payload":      {request("counter", "add", "k2", ""), actor.ErrInvalid, client.ErrInvalid},
		"oversized payload":  {request("counter", "add", "k2", string(make([]byte, 65))), actor.ErrInvalid, client.ErrInvalid},
		"payload on a query": {request("counter", "get", "", "{}"), actor.ErrInvalid, client.ErrInvalid},
		"unsafe key":         {request("counter", "add", " k2", `{"delta":1}`), actor.ErrInvalid, client.ErrInvalid},
		"mutation, no key":   {request("counter", "add", "", `{"delta":1}`), actor.ErrInvalid, client.ErrInvalid},
		"unknown method":     {request("counter", "missing", "", ""), actor.ErrNotFound, client.ErrNotFound},
		"unknown namespace":  {request("missing", "get", "", ""), actor.ErrNotFound, client.ErrNotFound},
		"metadata":           {withMetadata, actor.ErrInvalid, nil},
		"nil request":        {nil, actor.ErrInvalid, nil},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := inv.Invoke(t.Context(), tc.req)
			if !errors.Is(err, tc.want) || tc.kind != nil && !errors.Is(err, tc.kind) || errors.Is(err, client.ErrUnknownOutcome) {
				t.Fatalf("err = %v, want %v and %v", err, tc.want, tc.kind)
			}
		})
	}
	if _, err := getMethod.Call(t.Context(), typed.NewClientInvoker(nil), "a", struct{}{}); !errors.Is(err, actor.ErrInvalid) {
		t.Fatalf("nil client = %v, want ErrInvalid", err)
	}
}

func TestClientInvokerKeepsUnknownOutcome(t *testing.T) {
	const drop = 0 // commit, then lose the response
	for name, tc := range map[string]struct {
		statuses  []int
		want, not error
		unknown   bool
	}{
		"dropped then overloaded":     {[]int{drop, 429}, actor.ErrUnavailable, actor.ErrOverloaded, true},
		"unavailable then overloaded": {[]int{503, 429}, actor.ErrUnavailable, actor.ErrOverloaded, true},
		"unavailable then invalid":    {[]int{503, 400}, actor.ErrUnavailable, actor.ErrInvalid, true},
		"timeout then conflict":       {[]int{504, 409}, actor.ErrUnavailable, actor.ErrConflict, true},
		"timeouts exhausted":          {[]int{504, 504}, context.DeadlineExceeded, actor.ErrOverloaded, true},
		"overloaded only":             {[]int{429, 429}, actor.ErrOverloaded, actor.ErrUnavailable, false},
		"overloaded then invalid":     {[]int{429, 400}, actor.ErrInvalid, actor.ErrUnavailable, false},
		"unauthenticated":             {[]int{401}, actor.ErrUnauthenticated, actor.ErrInvalid, false},
		"forbidden":                   {[]int{403}, actor.ErrForbidden, actor.ErrInvalid, false},
		"too large":                   {[]int{413}, client.ErrTooLarge, actor.ErrInvalid, false},
		"handler failed":              {[]int{500}, client.ErrHandlerFailed, actor.ErrUnavailable, false},
	} {
		t.Run(name, func(t *testing.T) {
			m := counterManager(t)
			api := actor.Server{Manager: m}.HTTP()
			var attempts atomic.Int32
			inv := dial(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				status := tc.statuses[attempts.Add(1)-1]
				if status == drop {
					api.ServeHTTP(httptest.NewRecorder(), r)
					panic(http.ErrAbortHandler)
				}
				http.Error(w, "rejected", status)
			}), client.RetryOptions{MaxAttempts: len(tc.statuses), BaseDelay: time.Millisecond})

			_, err := addMethod.Call(t.Context(), inv, "a", "k1", addReq{Delta: 7})
			var failure *client.Error
			if !errors.Is(err, tc.want) || errors.Is(err, tc.not) || !errors.As(err, &failure) {
				t.Fatalf("err = %v, want %v and not %v", err, tc.want, tc.not)
			}
			if errors.Is(err, client.ErrUnknownOutcome) != tc.unknown || tc.unknown && !errors.Is(err, actor.ErrUnavailable) {
				t.Fatalf("err = %v, want unknown = %v", err, tc.unknown)
			}
			if failure.Attempts != len(tc.statuses) {
				t.Fatalf("attempts = %d, want %d", failure.Attempts, len(tc.statuses))
			}
			if tc.statuses[0] == drop {
				if got, err := getMethod.Call(t.Context(), m, "a", struct{}{}); err != nil || got.Value != 7 {
					t.Fatalf("committed state = %+v, %v; want 7", got, err)
				}
			}
		})
	}
}

func TestClientInvokerContextErrors(t *testing.T) {
	inv := dial(t, http.NotFoundHandler(), client.RetryOptions{})
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, cancel := context.WithTimeout(t.Context(), 0)
	defer cancel()
	for want, ctx := range map[error]context.Context{context.Canceled: canceled, context.DeadlineExceeded: expired} {
		if _, err := addMethod.Call(ctx, inv, "a", "k1", addReq{Delta: 1}); !errors.Is(err, want) || errors.Is(err, actor.ErrUnavailable) {
			t.Errorf("err = %v, want %v", err, want)
		}
	}
}

func TestClientInvokerReportsProvisional(t *testing.T) {
	for _, provisional := range []string{"true", ""} {
		inv := dial(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("X-Actor-Provisional", provisional)
			w.Write([]byte(`{"value":42}`))
		}), client.RetryOptions{})
		res, err := inv.Invoke(t.Context(), &actor.Request{Namespace: "counter", ActorId: "a", Method: "add", IdempotencyKey: "k1"})
		if err != nil || string(res.GetPayload()) != `{"value":42}` || res.GetMetadata()["provisional"] != provisional {
			t.Fatalf("Invoke = %v, %v; want provisional %q", res, err, provisional)
		}
	}
}
