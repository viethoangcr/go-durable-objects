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
