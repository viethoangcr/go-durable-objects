package durable

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

type countedStore struct {
	*storetest.Memory
	calls atomic.Int64
}

func (s *countedStore) Get(ctx context.Context, key string) ([]byte, string, error) {
	s.calls.Add(1)
	return s.Memory.Get(ctx, key)
}

func (s *countedStore) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	s.calls.Add(1)
	return s.Memory.PutIfAbsent(ctx, key, body)
}

func (s *countedStore) PutIfMatch(ctx context.Context, key string, body []byte, version string) (string, bool, error) {
	s.calls.Add(1)
	return s.Memory.PutIfMatch(ctx, key, body, version)
}

func ephemeralManager(t *testing.T, p *Publisher) *actor.Manager {
	t.Helper()
	m, err := actor.NewManager(actor.Registry{testKey.Namespace: {
		Ephemeral: true,
		NewState:  func(actor.Key) any { return new(int) },
		Methods: map[string]actor.Method{"add": {Handle: func(_ context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
			n := turn.State().(*int)
			*n++
			return &actor.Response{Payload: []byte(strconv.Itoa(*n))}, nil
		}}},
	}}, p, actor.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	return m
}

func TestEphemeralClaim(t *testing.T) {
	data := &countedStore{Memory: storetest.New(time.Now)}
	control := storetest.New(time.Now) // keeps heartbeats out of the count
	open := func() *Publisher {
		p, err := start(t.Context(), data, control, "v1/", 15*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(p.Close)
		return p
	}
	first, second := ephemeralManager(t, open()), ephemeralManager(t, open())
	add := func(m *actor.Manager) (string, error) {
		r, err := m.Invoke(t.Context(), &actor.Request{Namespace: testKey.Namespace, ActorId: testKey.ID, Method: "add"})
		return string(r.GetPayload()), err
	}
	if got, err := add(first); err != nil || got != "1" {
		t.Fatalf("first turn = %q, %v", got, err)
	}
	before := data.calls.Load()
	for i := 2; i <= 20; i++ {
		if got, err := add(first); err != nil || got != strconv.Itoa(i) {
			t.Fatalf("turn %d = %q, %v", i, got, err)
		}
	}
	if n := data.calls.Load() - before; n != 0 {
		t.Fatalf("warm turns made %d storage calls", n)
	}
	if _, err := add(second); !errors.Is(err, actor.ErrMoved) {
		t.Fatalf("second node ran an owned actor: %v", err)
	}
	epoch, _ := first.LocalEpoch(testKey)
	first.Close()
	if got, err := add(second); err != nil || got != "1" {
		t.Fatalf("after release = %q, %v", got, err)
	}
	if next, _ := second.LocalEpoch(testKey); next <= epoch {
		t.Fatalf("epoch went from %d to %d", epoch, next)
	}
	objects, err := data.List(t.Context(), "data/")
	if err != nil || len(objects) != 0 {
		t.Fatalf("stored actor data: %v, %v", objects, err)
	}
}

func TestEphemeralRefusesDurableHistory(t *testing.T) {
	mem := storetest.New(time.Now)
	request := &actor.Request{Namespace: testKey.Namespace, ActorId: testKey.ID, Method: "add", IdempotencyKey: "once"}
	invoke := func(m *actor.Manager) error {
		defer m.Close()
		_, err := m.Invoke(t.Context(), request)
		return err
	}
	if err := invoke(manager(t, node(t, mem, 15*time.Second), 1)); err != nil {
		t.Fatal(err)
	}
	p := node(t, mem, 15*time.Second)
	if _, err := p.AcquireEphemeral(t.Context(), testKey); err == nil {
		t.Fatal("claimed an actor with durable history")
	}
	if err := invoke(ephemeralManager(t, p)); !errors.Is(err, actor.ErrUnavailable) {
		t.Fatalf("invoke = %v", err)
	}
	// The refusal released the claim and left the history intact.
	request.IdempotencyKey = "twice"
	if err := invoke(manager(t, node(t, mem, 15*time.Second), 1)); err != nil {
		t.Fatalf("durable actor after refusal: %v", err)
	}
}

func TestEphemeralSchemaCompatibility(t *testing.T) {
	durable := RegistrySchemas(actor.Registry{"n": {}})["n"]
	ephemeral := RegistrySchemas(actor.Registry{"n": {Ephemeral: true}})["n"]
	if durable.Equal(ephemeral) || durable.CompatibleWith(0, ephemeral) || ephemeral.CompatibleWith(0, durable) {
		t.Fatal("peers must not mix ephemeral and durable copies of a namespace")
	}
	if !ephemeral.CompatibleWith(0, ephemeral) {
		t.Fatal("matching ephemeral namespaces must be compatible")
	}
}
