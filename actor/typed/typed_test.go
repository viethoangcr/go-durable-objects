package typed_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/actor/typed"
)

type addReq struct {
	Delta int64 `json:"delta"`
}

type countResp struct {
	Value int64 `json:"value"`
}

var (
	addMethod = typed.Mutation[addReq, countResp]("counter", "add", typed.WithRetryable(), typed.WithRequireDurable(), typed.WithMaxInputBytes(64))
	getMethod = typed.Query[struct{}, countResp]("counter", "get", typed.WithLeaseBoundedRead())
)

func counterDefinition() actor.Definition {
	return actor.Definition{
		Migrations: []string{"CREATE TABLE counter(n INTEGER NOT NULL); INSERT INTO counter VALUES(0)"},
		Methods: typed.Methods(
			addMethod.Bind(func(ctx context.Context, sql actor.SQL, req addReq) (countResp, error) {
				if req.Delta <= 0 {
					return countResp{}, actor.ErrInvalid
				}
				var n int64
				if err := sql.QueryRowContext(ctx, "UPDATE counter SET n=n+? RETURNING n", req.Delta).Scan(&n); err != nil {
					return countResp{}, err
				}
				return countResp{Value: n}, nil
			}),
			getMethod.Bind(func(ctx context.Context, sql actor.SQL, _ struct{}) (countResp, error) {
				var n int64
				if err := sql.QueryRowContext(ctx, "SELECT n FROM counter").Scan(&n); err != nil {
					return countResp{}, err
				}
				return countResp{Value: n}, nil
			}),
		),
	}
}

func TestSpecsAndInProcessManager(t *testing.T) {
	if addMethod.Namespace() != "counter" || addMethod.Name() != "add" {
		t.Fatalf("unexpected spec metadata: %q/%q", addMethod.Namespace(), addMethod.Name())
	}
	if getMethod.Namespace() != "counter" || getMethod.Name() != "get" {
		t.Fatalf("unexpected query metadata: %q/%q", getMethod.Namespace(), getMethod.Name())
	}

	def := counterDefinition()
	if !def.Methods["get"].ReadOnly || !def.Methods["get"].LeaseBoundedRead {
		t.Fatalf("get flags = %+v, want ReadOnly+LeaseBoundedRead", def.Methods["get"])
	}
	if def.Methods["add"].ReadOnly || !def.Methods["add"].Retryable || !def.Methods["add"].RequireDurable {
		t.Fatalf("add flags = %+v, want !ReadOnly+Retryable+RequireDurable", def.Methods["add"])
	}

	m, err := actor.NewManager(actor.Registry{"counter": def}, actor.NewVolatile(8<<20), actor.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)

	got, err := addMethod.Call(t.Context(), m, "a", "k1", addReq{Delta: 5})
	if err != nil || got.Value != 5 {
		t.Fatalf("add = %+v, %v; want 5", got, err)
	}
	// Replay with same key returns same value without double-applying.
	got, err = addMethod.Call(t.Context(), m, "a", "k1", addReq{Delta: 5})
	if err != nil || got.Value != 5 {
		t.Fatalf("replay = %+v, %v; want 5", got, err)
	}
	// Reusing key with different payload fails with ErrConflict.
	if _, err := addMethod.Call(t.Context(), m, "a", "k1", addReq{Delta: 6}); !errors.Is(err, actor.ErrConflict) {
		t.Fatalf("conflict = %v, want ErrConflict", err)
	}
	// Empty idempotency key fails fast client-side.
	if _, err := addMethod.Call(t.Context(), m, "a", "", addReq{Delta: 1}); !errors.Is(err, actor.ErrInvalid) {
		t.Fatalf("empty key = %v, want ErrInvalid", err)
	}
	// Query works via typed Call and via empty raw payload.
	got, err = getMethod.Call(t.Context(), m, "a", struct{}{})
	if err != nil || got.Value != 5 {
		t.Fatalf("get = %+v, %v; want 5", got, err)
	}
	raw, err := m.Invoke(t.Context(), &actor.Request{Namespace: "counter", ActorId: "a", Method: "get"})
	if err != nil || string(raw.GetPayload()) != `{"value":5}` {
		t.Fatalf("raw empty-body get = %q, %v", raw.GetPayload(), err)
	}
	// Invalid JSON payload maps to ErrInvalid.
	if _, err := m.Invoke(t.Context(), &actor.Request{
		Namespace: "counter", ActorId: "a", Method: "add", IdempotencyKey: "bad-json", Payload: []byte("{bad"),
	}); !errors.Is(err, actor.ErrInvalid) {
		t.Fatalf("bad json = %v, want ErrInvalid", err)
	}
	// Oversized payload maps to ErrInvalid via WithMaxInputBytes.
	oversized := make([]byte, 65)
	if _, err := m.Invoke(t.Context(), &actor.Request{
		Namespace: "counter", ActorId: "a", Method: "add", IdempotencyKey: "too-big", Payload: oversized,
	}); !errors.Is(err, actor.ErrInvalid) {
		t.Fatalf("oversized = %v, want ErrInvalid", err)
	}
	// Non-empty payload on struct{} query maps to ErrInvalid.
	if _, err := m.Invoke(t.Context(), &actor.Request{
		Namespace: "counter", ActorId: "a", Method: "get", Payload: []byte("{}"),
	}); !errors.Is(err, actor.ErrInvalid) {
		t.Fatalf("non-empty struct{} query = %v, want ErrInvalid", err)
	}
}

func TestBindTurnAfterCommit(t *testing.T) {
	var ran atomic.Bool
	spec := typed.Mutation[struct{}, countResp]("hooks", "ping")
	def := actor.Definition{
		Methods: typed.Methods(
			spec.BindTurn(func(_ context.Context, turn *actor.Turn, _ struct{}) (countResp, error) {
				turn.AfterCommit(func(context.Context) error {
					ran.Store(true)
					return nil
				})
				return countResp{Value: 1}, nil
			}),
		),
	}
	m, err := actor.NewManager(actor.Registry{"hooks": def}, actor.NewVolatile(8<<20), actor.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)

	got, err := spec.Call(t.Context(), typed.InvokerFunc(m.Invoke), "x", "k1", struct{}{})
	if err != nil || got.Value != 1 || !ran.Load() {
		t.Fatalf("BindTurn = %+v, %v, ran=%v", got, err, ran.Load())
	}
}

func TestMethodsPanicsOnDuplicateOrInvalid(t *testing.T) {
	b := getMethod.Bind(func(context.Context, actor.SQL, struct{}) (countResp, error) { return countResp{}, nil })
	for name, fn := range map[string]func(){
		"duplicate": func() { typed.Methods(b, b) },
		"empty":     func() { typed.Methods(typed.Binding{}) },
		"nil query": func() { typed.Methods(getMethod.Bind(nil)) },
		"nil mutation variable": func() {
			var fn func(context.Context, actor.SQL, addReq) (countResp, error)
			typed.Methods(addMethod.Bind(fn))
		},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatalf("expected panic for %s", name)
				}
			}()
			fn()
		})
	}
}

func TestHTTPClientEndToEnd(t *testing.T) {
	m, err := actor.NewManager(actor.Registry{"counter": counterDefinition()}, actor.NewVolatile(8<<20), actor.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)

	srv := httptest.NewServer((actor.Server{Manager: m}).HTTP())
	t.Cleanup(srv.Close)

	client, err := typed.NewHTTPClient(srv.URL, typed.ClientOptions{
		HTTPClient:     srv.Client(),
		RequestTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	got, err := addMethod.Call(t.Context(), client, "room/1", "k1", addReq{Delta: 7})
	if err != nil || got.Value != 7 {
		t.Fatalf("http add = %+v, %v; want 7", got, err)
	}
	got, err = getMethod.Call(t.Context(), client, "room/1", struct{}{})
	if err != nil || got.Value != 7 {
		t.Fatalf("http get = %+v, %v; want 7", got, err)
	}
	if _, err := addMethod.Call(t.Context(), client, "room/1", "k1", addReq{Delta: 9}); !errors.Is(err, actor.ErrConflict) {
		t.Fatalf("http conflict = %v, want ErrConflict", err)
	}
	missing := typed.Query[struct{}, countResp]("missing", "get")
	if _, err := missing.Call(t.Context(), client, "room/1", struct{}{}); !errors.Is(err, actor.ErrNotFound) {
		t.Fatalf("http missing = %v, want ErrNotFound", err)
	}
}

func TestHTTPClientRetriesTransientAndPropagatesProvisional(t *testing.T) {
	var attempts atomic.Int32
	var seenKeys []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenKeys = append(seenKeys, r.Header.Get("Idempotency-Key"))
		n := attempts.Add(1)
		if n == 1 {
			http.Error(w, "busy", http.StatusTooManyRequests)
			return
		}
		if n == 2 {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("X-Actor-Provisional", "true")
		w.Write([]byte(`{"value":42}`))
	}))
	t.Cleanup(srv.Close)

	client, err := typed.NewHTTPClient(srv.URL, typed.ClientOptions{
		HTTPClient:  srv.Client(),
		MaxRetries:  3,
		BaseBackoff: time.Millisecond,
		MaxBackoff:  5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	res, err := client.Invoke(t.Context(), &actor.Request{
		Namespace: "counter", ActorId: "a", Method: "add", IdempotencyKey: "retry-key", Payload: []byte(`{"delta":1}`),
	})
	if err != nil {
		t.Fatalf("Invoke = %v, want nil", err)
	}
	if attempts.Load() != 3 {
		t.Fatalf("attempts = %d, want 3", attempts.Load())
	}
	for i, k := range seenKeys {
		if k != "retry-key" {
			t.Fatalf("attempt %d key = %q, want retry-key", i, k)
		}
	}
	if res.GetMetadata()["provisional"] != "true" {
		t.Fatalf("provisional metadata = %v, want true", res.GetMetadata())
	}
}

func TestHTTPClientURLValidationAndExhaustion(t *testing.T) {
	for _, bad := range []string{"", "ftp://example.com", "http://example.com?a=1", "http://example.com#frag"} {
		if _, err := typed.NewHTTPClient(bad); err == nil {
			t.Fatalf("NewHTTPClient(%q) succeeded, want error", bad)
		}
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "overloaded", http.StatusTooManyRequests)
	}))
	t.Cleanup(srv.Close)

	client, err := typed.NewHTTPClient(srv.URL, typed.ClientOptions{
		HTTPClient:  srv.Client(),
		MaxRetries:  -1,
		BaseBackoff: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := getMethod.Call(t.Context(), client, "a", struct{}{}); !errors.Is(err, actor.ErrOverloaded) {
		t.Fatalf("exhausted 429 = %v, want ErrOverloaded", err)
	}
}

func TestEmptyPayloadRejectedForStructInput(t *testing.T) {
	type noteReq struct{ Note string }
	spec := typed.Mutation[noteReq, countResp]("notes", "set")
	def := actor.Definition{Methods: typed.Methods(
		spec.Bind(func(context.Context, actor.SQL, noteReq) (countResp, error) { return countResp{Value: 1}, nil }),
	)}
	m, err := actor.NewManager(actor.Registry{"notes": def}, actor.NewVolatile(8<<20), actor.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)

	if _, err := m.Invoke(t.Context(), &actor.Request{
		Namespace: "notes", ActorId: "a", Method: "set", IdempotencyKey: "k1",
	}); !errors.Is(err, actor.ErrInvalid) {
		t.Fatalf("empty payload = %v, want ErrInvalid", err)
	}
	if got, err := spec.Call(t.Context(), m, "a", "k1", noteReq{}); err != nil || got.Value != 1 {
		t.Fatalf("zero value = %+v, %v; want 1", got, err)
	}
}

func TestHTTPClientKeepsUnknownOutcome(t *testing.T) {
	const drop = 0 // commit, then lose the response
	for name, tc := range map[string]struct {
		statuses []int
		want     error
		not      error
	}{
		"dropped then overloaded":    {[]int{drop, 429}, actor.ErrUnavailable, actor.ErrOverloaded},
		"unavailable then invalid":   {[]int{503, 400}, actor.ErrUnavailable, actor.ErrInvalid},
		"timeout then conflict":      {[]int{504, 409}, actor.ErrUnavailable, actor.ErrConflict},
		"unknown survives overload":  {[]int{502, 429, 404}, actor.ErrUnavailable, actor.ErrNotFound},
		"timeouts exhausted":         {[]int{504, 504}, context.DeadlineExceeded, actor.ErrOverloaded},
		"overloaded only":            {[]int{429, 429}, actor.ErrOverloaded, actor.ErrUnavailable},
		"overloaded without retries": {[]int{429}, actor.ErrOverloaded, actor.ErrUnavailable},
		"overloaded then invalid":    {[]int{429, 400}, actor.ErrInvalid, actor.ErrUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			m, err := actor.NewManager(actor.Registry{"counter": counterDefinition()}, actor.NewVolatile(8<<20), actor.Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(m.Close)
			api := actor.Server{Manager: m}.HTTP()
			var attempts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				status := tc.statuses[attempts.Add(1)-1]
				if status == drop {
					api.ServeHTTP(httptest.NewRecorder(), r)
					panic(http.ErrAbortHandler)
				}
				http.Error(w, "rejected", status)
			}))
			t.Cleanup(srv.Close)

			retries := len(tc.statuses) - 1
			if retries == 0 {
				retries = -1
			}
			client, err := typed.NewHTTPClient(srv.URL, typed.ClientOptions{MaxRetries: retries, BaseBackoff: time.Millisecond})
			if err != nil {
				t.Fatal(err)
			}
			_, err = addMethod.Call(t.Context(), client, "a", "k1", addReq{Delta: 7})
			if !errors.Is(err, tc.want) || errors.Is(err, tc.not) {
				t.Fatalf("err = %v, want %v and not %v", err, tc.want, tc.not)
			}
			if got := int(attempts.Load()); got != len(tc.statuses) {
				t.Fatalf("attempts = %d, want %d", got, len(tc.statuses))
			}
			if tc.statuses[0] == drop {
				if got, err := getMethod.Call(t.Context(), m, "a", struct{}{}); err != nil || got.Value != 7 {
					t.Fatalf("committed state = %+v, %v; want 7", got, err)
				}
			}
		})
	}
}

func TestHTTPClientRejectsUnsafeIdempotencyKeys(t *testing.T) {
	var requests atomic.Int32
	keys := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		keys <- r.Header.Get("Idempotency-Key")
		w.Write([]byte(`{"value":1}`))
	}))
	t.Cleanup(srv.Close)
	client, err := typed.NewHTTPClient(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{" order-1", "order-1 ", "\torder-1", "order\r\n1", "order\x00", "order\x7f"} {
		if _, err := addMethod.Call(t.Context(), client, "a", key, addReq{Delta: 1}); !errors.Is(err, actor.ErrInvalid) {
			t.Errorf("key %q = %v, want ErrInvalid", key, err)
		}
	}
	if got := requests.Load(); got != 0 {
		t.Fatalf("unsafe keys sent %d requests, want 0", got)
	}
	for _, key := range []string{"order-1", "order 1"} {
		if _, err := addMethod.Call(t.Context(), client, "a", key, addReq{Delta: 1}); err != nil {
			t.Fatalf("key %q = %v, want success", key, err)
		}
		if got := <-keys; got != key {
			t.Fatalf("server received key %q, want %q", got, key)
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestHTTPClientWaitsLongerThanServerTimeout(t *testing.T) {
	client, err := typed.NewHTTPClient("http://example.com", typed.ClientOptions{
		RequestTimeout: time.Minute,
		HTTPClient: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if got := r.Header.Get("X-Request-Timeout-Ms"); got != "60000" {
				t.Errorf("X-Request-Timeout-Ms = %q, want 60000", got)
			}
			if deadline, ok := r.Context().Deadline(); !ok || time.Until(deadline) <= time.Minute {
				t.Errorf("client deadline = %v, %v; want more than a minute away", deadline, ok)
			}
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		})},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := getMethod.Call(t.Context(), client, "a", struct{}{}); err != nil {
		t.Fatal(err)
	}
}

func TestHTTPClientBoundsAttempts(t *testing.T) {
	for name, tc := range map[string]struct {
		requestTimeout, budget time.Duration
		maxRetries             int
		want                   error
	}{
		"request timeout without caller deadline": {50 * time.Millisecond, 0, 1, actor.ErrUnavailable},
		"caller deadline without request timeout": {0, 200 * time.Millisecond, 5, context.DeadlineExceeded},
		"caller deadline below request timeout":   {time.Minute, 200 * time.Millisecond, 5, context.DeadlineExceeded},
	} {
		t.Run(name, func(t *testing.T) {
			headers := make(chan string, 10)
			var attempts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body) // lets the server notice a disconnect
				headers <- r.Header.Get("X-Request-Timeout-Ms")
				if attempts.Add(1) == 1 {
					time.Sleep(10 * time.Millisecond)
					http.Error(w, "unavailable", http.StatusServiceUnavailable)
					return
				}
				<-r.Context().Done()
			}))
			t.Cleanup(srv.Close)
			client, err := typed.NewHTTPClient(srv.URL, typed.ClientOptions{
				MaxRetries: tc.maxRetries, BaseBackoff: time.Millisecond, RequestTimeout: tc.requestTimeout,
			})
			if err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			limit := tc.requestTimeout
			if tc.budget > 0 {
				limit = tc.budget
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tc.budget)
				defer cancel()
			}
			start := time.Now()
			if _, err := getMethod.Call(ctx, client, "a", struct{}{}); !errors.Is(err, tc.want) {
				t.Fatalf("hung handler = %v, want %v", err, tc.want)
			}
			if elapsed := time.Since(start); elapsed > 5*time.Second {
				t.Fatalf("hung handler blocked for %v", elapsed)
			}
			var sent [2]int64
			for i := range sent {
				ms, err := strconv.ParseInt(<-headers, 10, 64)
				if err != nil || ms < 1 || ms > limit.Milliseconds() {
					t.Fatalf("attempt %d timeout = %d, %v; want 1..%d", i, ms, err, limit.Milliseconds())
				}
				sent[i] = ms
			}
			if tc.budget > 0 && sent[1] >= sent[0] {
				t.Fatalf("timeouts = %v, want the second to shrink with the budget", sent)
			}
		})
	}
}

func TestNewHTTPClientRejectsExtraOptions(t *testing.T) {
	if _, err := typed.NewHTTPClient("http://example.com", typed.ClientOptions{}, typed.ClientOptions{}); err == nil {
		t.Fatal("two ClientOptions succeeded, want error")
	}
}
