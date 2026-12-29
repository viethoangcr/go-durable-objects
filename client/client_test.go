package client

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

var mutation = Operation{Namespace: "inventory", ActorID: "acme:widget", Method: "reserve", Key: "order-1", Payload: []byte("{\"quantity\": 3}\x00\xff")}

func newClient(t *testing.T, cfg Config) *Client {
	t.Helper()
	if cfg.Retry.BaseDelay == 0 {
		cfg.Retry.BaseDelay = time.Millisecond
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

type recorded struct {
	path, key, body string
	header          http.Header
}

// backend answers attempt n with the nth handler, then repeats the last one.
func backend(t *testing.T, handlers ...http.HandlerFunc) (string, func() []recorded) {
	t.Helper()
	var mu sync.Mutex
	var requests []recorded
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		requests = append(requests, recorded{r.URL.EscapedPath(), r.Header.Get("Idempotency-Key"), string(body), r.Header})
		handle := handlers[min(len(requests), len(handlers))-1]
		mu.Unlock()
		handle(w, r)
	}))
	t.Cleanup(server.Close)
	return server.URL, func() []recorded {
		mu.Lock()
		defer mu.Unlock()
		return requests
	}
}

func reply(status int) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		io.WriteString(w, "ok")
	}
}

func drop(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }

func truncated(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Length", "10")
	io.WriteString(w, "ok")
}

func hang(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }

func TestRetriesKeepTheRequest(t *testing.T) {
	var tokens atomic.Int32
	url, requests := backend(t, reply(429), reply(503), drop, truncated, reply(200))
	c := newClient(t, Config{
		BaseURL: url + "/prefix/",
		Headers: func(_ context.Context, h http.Header) error {
			h.Set("Authorization", "Bearer "+strconv.Itoa(int(tokens.Add(1))))
			h.Set("Idempotency-Key", "from-hook")
			return nil
		},
		StickyRouting: true,
		Propagator:    propagation.TraceContext{},
	})
	ctx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}}))
	res, err := c.Call(ctx, mutation)
	if err != nil || string(res.Payload) != "ok" || res.Provisional || res.Attempts != 5 {
		t.Fatalf("Call = %+v, %v", res, err)
	}
	for i, r := range requests() {
		if r.path != "/prefix/v1/actors/inventory/acme%3Awidget/reserve" || r.key != mutation.Key || r.body != string(mutation.Payload) {
			t.Errorf("attempt %d changed the request: %+v", i+1, r)
		}
		ms, _ := strconv.Atoi(r.header.Get("X-Request-Timeout-Ms"))
		if r.header.Get("Authorization") != "Bearer "+strconv.Itoa(i+1) || r.header.Get("Traceparent") == "" || r.header.Get("X-Actor-Key") != "inventory/acme%3Awidget" || ms < 1 || ms > 5000 {
			t.Errorf("attempt %d headers: %v", i+1, r.header)
		}
	}
}

func TestOutcomes(t *testing.T) {
	for _, tt := range []struct {
		name     string
		handlers []http.HandlerFunc
		kind     error
		unknown  bool
		attempts int
	}{
		{"invalid", []http.HandlerFunc{reply(400)}, ErrInvalid, false, 1},
		{"unauthenticated", []http.HandlerFunc{reply(401)}, ErrUnauthenticated, false, 1},
		{"forbidden", []http.HandlerFunc{reply(403)}, ErrForbidden, false, 1},
		{"not found", []http.HandlerFunc{reply(404)}, ErrNotFound, false, 1},
		{"conflict", []http.HandlerFunc{reply(409)}, ErrConflict, false, 1},
		{"too large", []http.HandlerFunc{reply(413)}, ErrTooLarge, false, 1},
		{"handler", []http.HandlerFunc{reply(500)}, ErrHandlerFailed, false, 1},
		{"storage full", []http.HandlerFunc{reply(507)}, ErrStorageFull, false, 1},
		{"redirect", []http.HandlerFunc{http.RedirectHandler("/elsewhere", http.StatusFound).ServeHTTP}, ErrUnavailable, true, 1},
		{"overloaded", []http.HandlerFunc{reply(429)}, ErrOverloaded, false, 3},
		{"server timeout", []http.HandlerFunc{reply(504)}, context.DeadlineExceeded, true, 3},
		{"lost reply", []http.HandlerFunc{drop}, ErrUnavailable, true, 3},
		{"overload does not settle a lost reply", []http.HandlerFunc{drop, reply(429)}, ErrOverloaded, true, 3},
		{"conflict does not settle a lost reply", []http.HandlerFunc{drop, reply(409)}, ErrConflict, true, 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			url, requests := backend(t, tt.handlers...)
			c := newClient(t, Config{BaseURL: url, Retry: RetryOptions{MaxAttempts: 3}})
			_, err := c.Call(t.Context(), mutation)
			var e *Error
			if !errors.As(err, &e) || !errors.Is(err, tt.kind) || e.Unknown != tt.unknown || errors.Is(err, ErrUnknownOutcome) != tt.unknown {
				t.Fatalf("error = %v", err)
			}
			if e.Attempts != tt.attempts || len(requests()) != tt.attempts {
				t.Errorf("attempts = %d, requests = %d, want %d", e.Attempts, len(requests()), tt.attempts)
			}
			read := Operation{Namespace: "inventory", ActorID: "a", Method: "get", ReadOnly: true}
			if _, err := c.Call(t.Context(), read); errors.Is(err, ErrUnknownOutcome) {
				t.Errorf("a read has an unknown outcome: %v", err)
			}
		})
	}
}

func TestDeadlinesAndCancellation(t *testing.T) {
	url, _ := backend(t, hang, reply(200))
	c := newClient(t, Config{BaseURL: url, Retry: RetryOptions{AttemptTimeout: 50 * time.Millisecond}})
	if res, err := c.Call(t.Context(), mutation); err != nil || res.Attempts != 2 {
		t.Errorf("a timed-out attempt was not retried: %+v, %v", res, err)
	}

	url, _ = backend(t, hang)
	c = newClient(t, Config{BaseURL: url, Retry: RetryOptions{Budget: 50 * time.Millisecond}})
	if _, err := c.Call(t.Context(), mutation); !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ErrUnknownOutcome) {
		t.Errorf("budget error = %v", err)
	}

	// The backoff is an hour, so only a budget check can end this call quickly.
	url, requests := backend(t, reply(503))
	c = newClient(t, Config{BaseURL: url, Retry: RetryOptions{BaseDelay: 1000 * time.Hour, MaxDelay: 1000 * time.Hour}})
	if _, err := c.Call(t.Context(), mutation); !errors.Is(err, ErrUnavailable) || len(requests()) != 1 {
		t.Errorf("wait beyond the budget = %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	url, _ = backend(t, func(w http.ResponseWriter, r *http.Request) { cancel(); hang(w, r) })
	c = newClient(t, Config{BaseURL: url})
	if _, err := c.Call(ctx, mutation); !errors.Is(err, context.Canceled) || !errors.Is(err, ErrUnknownOutcome) {
		t.Errorf("canceled during a request = %v", err)
	}
	if _, err := c.Call(ctx, mutation); !errors.Is(err, context.Canceled) || errors.Is(err, ErrUnknownOutcome) {
		t.Errorf("canceled before a request = %v", err)
	}
}

// net/http replays requests that carry an Idempotency-Key when a reused
// connection fails, which would hide the unknown outcome from Call.
func TestTransportDoesNotRetry(t *testing.T) {
	for _, payload := range []string{"", "x"} {
		url, requests := backend(t, reply(200), drop, reply(429))
		c := newClient(t, Config{BaseURL: url, Retry: RetryOptions{MaxAttempts: 2}})
		op := mutation
		op.Payload = []byte(payload)
		if _, err := c.Call(t.Context(), op); err != nil {
			t.Fatal(err)
		}
		_, err := c.Call(t.Context(), op)
		if !errors.Is(err, ErrOverloaded) || !errors.Is(err, ErrUnknownOutcome) || len(requests()) != 3 {
			t.Errorf("payload %q: %v after %d requests", payload, err, len(requests()))
		}
	}
}

func TestResults(t *testing.T) {
	url, _ := backend(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Actor-Provisional", "true")
		io.WriteString(w, "four")
	})
	if res, err := newClient(t, Config{BaseURL: url}).Call(t.Context(), mutation); err != nil || !res.Provisional {
		t.Errorf("Call = %+v, %v", res, err)
	}
	c := newClient(t, Config{BaseURL: url, MaxResponseBytes: 3})
	if _, err := c.Call(t.Context(), mutation); !errors.Is(err, ErrTooLarge) || !errors.Is(err, ErrUnknownOutcome) {
		t.Errorf("oversized result = %v", err)
	}
}

func TestInvalidInputSendsNothing(t *testing.T) {
	for _, base := range []string{"", "localhost:8080", "ftp://a", "http://u:p@a", "http://a?q=1", "http://a#f"} {
		if _, err := New(Config{BaseURL: base}); !errors.Is(err, ErrInvalid) {
			t.Errorf("New(%q) = %v", base, err)
		}
	}
	url, requests := backend(t, reply(200))
	c := newClient(t, Config{BaseURL: url})
	for name, change := range map[string]func(*Operation){
		"no key":          func(op *Operation) { op.Key = "" },
		"padded key":      func(op *Operation) { op.Key = "a " },
		"non-ASCII key":   func(op *Operation) { op.Key = "é" },
		"no actor":        func(op *Operation) { op.ActorID = "" },
		"dot actor":       func(op *Operation) { op.ActorID = ".." },
		"non-UTF-8 actor": func(op *Operation) { op.ActorID = "\xff" },
	} {
		op := mutation
		change(&op)
		if _, err := c.Call(t.Context(), op); !errors.Is(err, ErrInvalid) || errors.Is(err, ErrUnknownOutcome) {
			t.Errorf("%s: %v", name, err)
		}
	}
	errToken := errors.New("no token")
	c = newClient(t, Config{BaseURL: url, Headers: func(context.Context, http.Header) error { return errToken }})
	if _, err := c.Call(t.Context(), mutation); !errors.Is(err, errToken) || errors.Is(err, ErrUnknownOutcome) {
		t.Errorf("header error = %v", err)
	}
	if n := len(requests()); n != 0 {
		t.Errorf("%d requests were sent", n)
	}
}

func TestConnectionReuse(t *testing.T) {
	var connections atomic.Int32
	server := httptest.NewUnstartedServer(reply(503))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.Start()
	t.Cleanup(server.Close)
	c := newClient(t, Config{BaseURL: server.URL, Retry: RetryOptions{MaxAttempts: 5}})
	c.Call(t.Context(), mutation)
	if n := connections.Load(); n != 1 {
		t.Errorf("five attempts used %d connections", n)
	}
}

// docs/guides/clients.md tells callers in other languages to send the same key.
func TestRoutingKeyEncoding(t *testing.T) {
	var key, path string
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		key, path = r.Header.Get("x-actor-key"), r.URL.EscapedPath()
	}))
	defer server.Close()
	c, err := New(Config{BaseURL: server.URL, StickyRouting: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Call(t.Context(), Operation{Namespace: "a b", ActorID: "Az09-_.~!'()*@+=$&,;:/é", Method: "get", ReadOnly: true}); err != nil {
		t.Fatal(err)
	}
	const want = "a%20b/Az09-_.~%21%27%28%29%2A%40%2B%3D%24%26%2C%3B%3A%2F%C3%A9"
	if key != want || path != "/v1/actors/"+want+"/get" {
		t.Errorf("key = %s, path = %s; want %s in both", key, path, want)
	}
}
