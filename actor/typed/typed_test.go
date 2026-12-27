package typed_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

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
