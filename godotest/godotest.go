// Package godotest runs actor definitions in tests: real SQLite turns over
// in-memory storage, with no network, cloud account or cleanup code.
//
// [New] starts a manager for an explicit registry and drains it when the test
// ends. [Store] keeps committed state in this process only. To test recovery
// after a process restart, serve a [Bucket] to a durable publisher instead.
//
// Helpers that take no error result fail the test with Fatal, so call them from
// the test goroutine. A harness reports to the test it was created with: in a
// subtest, create a new one. Harness.Invoke is safe from any goroutine.
package godotest

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/seal"
)

const neverIdle = 100 * 365 * 24 * time.Hour

// Options configures a Harness. The zero value is a fresh in-memory store.
type Options struct {
	// Publisher holds committed state. It defaults to NewStore. Pass the same
	// *Store to consecutive harnesses to keep state between them, or a
	// *durable.Publisher to test durable storage. The caller closes a publisher
	// it supplies, after the harness.
	Publisher actor.Publisher
	// Actor tunes the manager. Dir defaults to t.TempDir and metrics go to a
	// private registry, so parallel tests share nothing. Unless Cache.IdleDBClose
	// or Cache.IdleEvict is set, actors do not go idle on their own: a synctest
	// clock jump would otherwise race idle eviction against the next call. Use
	// Harness.Reactivate to test eviction. GroupWindow defaults to no delay.
	Actor actor.Options
}

// Harness runs one manager for a test.
type Harness struct {
	// Manager is the runtime under test, for calls the harness does not wrap.
	Manager *actor.Manager

	t     testing.TB
	store *Store // nil with a caller-supplied durable publisher
	close func()
}

// New starts a manager for registry and drains it in t.Cleanup.
func New(t testing.TB, registry actor.Registry, opts Options) *Harness {
	t.Helper()
	if opts.Publisher == nil {
		opts.Publisher = NewStore()
	}
	if opts.Actor.Dir == "" {
		opts.Actor.Dir = t.TempDir()
	}
	if opts.Actor.Observability.MetricsRegisterer == nil {
		opts.Actor.Observability.MetricsRegisterer = prometheus.NewRegistry()
	}
	if c := &opts.Actor.Cache; c.IdleDBClose == 0 && c.IdleEvict == 0 {
		c.IdleDBClose = neverIdle // IdleEvict defaults to twice this
	}
	if opts.Actor.GroupWindow == 0 {
		opts.Actor.GroupWindow = -1
	}
	m, err := actor.NewManager(registry, opts.Publisher, opts.Actor)
	if err != nil {
		t.Fatalf("godotest: start manager: %v", err)
	}
	h := &Harness{Manager: m, t: t}
	h.store, _ = opts.Publisher.(*Store)
	h.close = sync.OnceFunc(func() {
		if err := m.Drain(nil); err != nil {
			t.Errorf("godotest: drain: %v", err)
		}
	})
	t.Cleanup(h.Close)
	return h
}

// Close drains admitted calls and stops the manager. Call it early to reopen the
// same store with another definition; otherwise t.Cleanup does.
func (h *Harness) Close() { h.close() }

// Invoke runs one request. It returns when ctx ends, which leaves the outcome of
// a started mutation unknown.
func (h *Harness) Invoke(ctx context.Context, req *actor.Request) (*actor.Response, error) {
	return h.Manager.Invoke(ctx, req)
}

// MustInvoke runs one request and fails the test on any error.
func (h *Harness) MustInvoke(ctx context.Context, req *actor.Request) *actor.Response {
	h.t.Helper()
	res, err := h.Invoke(ctx, req)
	if err != nil {
		h.t.Fatalf("godotest: %s: %v", describe(req), err)
	}
	return res
}

// WantError runs one request and fails the test unless its error matches target.
func (h *Harness) WantError(ctx context.Context, req *actor.Request, target error) {
	h.t.Helper()
	if res, err := h.Invoke(ctx, req); !errors.Is(err, target) {
		h.t.Fatalf("godotest: %s = %q, %v; want error %v", describe(req), res.GetPayload(), err, target)
	}
}

func describe(req *actor.Request) string {
	return req.GetNamespace() + "/" + req.GetActorId() + "." + req.GetMethod()
}

// Reactivate evicts an idle actor and restores it from its publisher, as after
// idle eviction. It proves that a definition keeps no state outside SQLite. It
// does not test recovery from a crash: the process, manager and publisher live
// on. Close the actor's streams first, because they keep it resident.
func (h *Harness) Reactivate(ctx context.Context, key actor.Key) {
	h.t.Helper()
	if !h.Manager.Evict(key) {
		h.t.Fatalf("godotest: reactivate %v: actor is not resident or still busy", key)
	}
	h.warm(ctx, key)
}

func (h *Harness) warm(ctx context.Context, key actor.Key) {
	h.t.Helper()
	if err := h.Manager.Warm(ctx, key); err != nil {
		h.t.Fatalf("godotest: activate %v: %v", key, err)
	}
}

func (h *Harness) needStore() *Store {
	h.t.Helper()
	if h.store == nil {
		h.t.Fatal("godotest: this helper needs a harness backed by *Store")
	}
	return h.store
}

// NextAlarm returns the actor's committed alarm time, and false when none is
// scheduled. It needs a harness backed by *Store.
func (h *Harness) NextAlarm(key actor.Key) (time.Time, bool) {
	h.t.Helper()
	at, _, ok := h.needStore().alarm(key)
	return at, ok
}

// DeliverAlarm waits until the actor's alarm is due and delivers it once,
// failing the test if none is scheduled. As in production, a failing handler
// schedules a retry and returns nil here: check NextAlarm, then deliver again.
//
// Run the test in a testing/synctest bubble to skip the wait. It needs a harness
// backed by *Store; a durable publisher delivers alarms with RunAlarms.
func (h *Harness) DeliverAlarm(ctx context.Context, key actor.Key) error {
	h.t.Helper()
	at, hint, ok := h.needStore().alarm(key)
	if !ok {
		h.t.Fatalf("godotest: no alarm scheduled for %v", key)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Until(at)):
	}
	return h.Manager.Cluster(seal.Token{}).TriggerAlarm(ctx, key, 0, hint)
}

// LoseNextResponse commits the actor's next mutation but reports it as
// actor.ErrUnavailable, like a storage response lost on the network. Retrying
// the identical request must replay the committed result. It needs a harness
// backed by *Store.
func (h *Harness) LoseNextResponse(ctx context.Context, key actor.Key) {
	h.t.Helper()
	h.InterceptPublish(ctx, key, func(commit func() error) error {
		return errors.Join(actor.ErrUnavailable, commit())
	})
}

// InterceptPublish replaces the actor's next publication, the step after its
// SQLite commit and before its reply. Call commit to store the turn. Returning
// an error, or not committing, makes the outcome unknown to the caller and
// discards the working copy. fn runs once, on a runtime goroutine, and must
// return promptly. It needs a harness backed by *Store.
func (h *Harness) InterceptPublish(ctx context.Context, key actor.Key, fn func(commit func() error) error) {
	h.t.Helper()
	s := h.needStore()
	// Report a failing activation here, not as an uncertain write.
	h.warm(ctx, key)
	s.intercept(key, fn)
}
