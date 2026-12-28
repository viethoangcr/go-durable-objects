package actor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

type countingPub struct {
	onAcquire func()
}

func (p countingPub) Acquire(context.Context, Key, string, uint32) (Session, Head, error) {
	if p.onAcquire != nil {
		p.onAcquire()
	}
	return nil, Head{}, errors.New("publisher must not be called for ephemeral namespaces")
}

func TestEphemeralDefinitionValidation(t *testing.T) {
	pub := NewVolatile(1 << 20)
	cases := []struct {
		name string
		def  Definition
	}{
		{
			name: "alarm",
			def: Definition{
				Ephemeral: true,
				Alarm:     func(context.Context, AlarmInfo) (AlarmTurn, error) { return nil, nil },
			},
		},
		{
			name: "write_behind",
			def: Definition{
				Ephemeral:         true,
				WriteBehindWindow: time.Second,
			},
		},
		{
			name: "idempotency_window",
			def: Definition{
				Ephemeral:         true,
				IdempotencyWindow: time.Minute,
			},
		},
		{
			name: "snapshot_without_restore",
			def: Definition{
				Ephemeral: true,
				Snapshot:  func(any) ([]byte, error) { return nil, nil },
			},
		},
		{
			name: "durable_method_flag",
			def: Definition{
				Ephemeral: true,
				Methods: map[string]Method{
					"m": {RequireDurable: true, Handle: func(context.Context, *Turn, *Request) (*Response, error) { return nil, nil }},
				},
			},
		},
		{
			name: "lease_bounded_flag",
			def: Definition{
				Ephemeral: true,
				Methods: map[string]Method{
					"m": {ReadOnly: true, LeaseBoundedRead: true, Handle: func(context.Context, *Turn, *Request) (*Response, error) { return nil, nil }},
				},
			},
		},
		{
			name: "negative_idle_ttl",
			def: Definition{
				Ephemeral: true,
				IdleTTL:   -time.Second,
			},
		},
		{
			name: "durable_with_snapshot",
			def: Definition{
				Snapshot: func(any) ([]byte, error) { return nil, nil },
				Restore:  func(Key, []byte) (any, error) { return nil, nil },
			},
		},
		{
			name: "durable_with_rendezvous_routing",
			def: Definition{
				RendezvousRouting: true,
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewManager(Registry{"ns": tc.def}, pub, Options{Dir: t.TempDir()}); err == nil {
				t.Fatalf("expected NewManager to reject %s", tc.name)
			}
		})
	}
}

func TestEphemeralPureRAMZeroSQLiteZeroPublisherAndIdleTTL(t *testing.T) {
	var acquires, activates, deactivates atomic.Int32
	dir := t.TempDir()
	type roomState struct{ count int }

	reg := Registry{
		"presence": {
			Ephemeral: true,
			IdleTTL:   80 * time.Millisecond,
			Streams:   &StreamConfig{},
			NewState:  func(Key) any { return &roomState{} },
			OnActivate: func(_ context.Context, lc LifecycleContext) error {
				activates.Add(1)
				if lc.Key.Namespace != "presence" || lc.State == nil {
					return errors.New("missing lifecycle context")
				}
				return nil
			},
			OnDeactivate: func(_ context.Context, lc LifecycleContext) {
				deactivates.Add(1)
			},
			Methods: map[string]Method{
				"bump": {
					Handle: func(ctx context.Context, tr *Turn, req *Request) (*Response, error) {
						if _, err := tr.EmitBroadcast(ctx, "", "x", []byte("no")); !errors.Is(err, ErrInvalid) {
							return nil, fmt.Errorf("EmitBroadcast on ephemeral = %v, want ErrInvalid", err)
						}
						if err := tr.RequireDurable(); !errors.Is(err, ErrInvalid) {
							return nil, fmt.Errorf("RequireDurable on ephemeral = %v, want ErrInvalid", err)
						}
						st, ok := StateAs[*roomState](tr)
						if !ok {
							return nil, errors.New("missing state")
						}
						st.count++
						if err := tr.EmitEphemeral("online", "presence.update", []byte(strconv.Itoa(st.count))); err != nil {
							return nil, err
						}
						return &Response{Payload: []byte(strconv.Itoa(st.count))}, nil
					},
				},
			},
		},
	}

	m, err := NewManager(reg, countingPub{onAcquire: func() { acquires.Add(1) }}, Options{
		Dir: dir,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	// Subscribe with AfterSeq > 0 must be rejected on ephemeral namespaces.
	if _, err := m.subscribe(t.Context(), &Frame{Namespace: "presence", ActorId: "r1", Type: "subscribe", AfterSeq: 1}, 0); !errors.Is(err, ErrInvalid) {
		t.Fatalf("ephemeral subscribe AfterSeq=1 = %v, want ErrInvalid", err)
	}

	// Open live subscription (HeadSeq == 0).
	sub, err := m.subscribe(t.Context(), &Frame{
		Namespace: "presence", ActorId: "r1", Type: "subscribe", Tags: []string{"online"},
	}, 0)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	first, err := sub.Recv()
	if err != nil || first.Type != "subscribed" || first.HeadSeq != 0 {
		t.Fatalf("first frame = %v, %v", first, err)
	}

	// IdempotencyKey is optional on ephemeral mutations.
	resp, err := m.Invoke(t.Context(), &Request{Namespace: "presence", ActorId: "r1", Method: "bump"})
	if err != nil || string(resp.Payload) != "1" {
		t.Fatalf("bump 1 = %v, %v", resp, err)
	}
	f, err := sub.Recv()
	if err != nil || f.Type != "presence.update" || f.Seq != 0 || string(f.Payload) != "1" {
		t.Fatalf("ephemeral event = %v, %v", f, err)
	}

	// Manager.BroadcastEphemeral pushes directly without mailbox or SQLite.
	if err := m.BroadcastEphemeral(Key{"presence", "r1"}, "online", "ping.direct", []byte("hi")); err != nil {
		t.Fatalf("BroadcastEphemeral: %v", err)
	}
	f2, err := sub.Recv()
	if err != nil || f2.Type != "ping.direct" || f2.Seq != 0 || string(f2.Payload) != "hi" {
		t.Fatalf("direct ephemeral frame = %v, %v", f2, err)
	}

	// Sync and WithRequireDurable must be rejected on ephemeral namespaces.
	if err := m.Sync(t.Context(), Key{"presence", "r1"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("Sync on ephemeral = %v, want ErrInvalid", err)
	}
	if _, err := m.Invoke(WithRequireDurable(t.Context()), &Request{Namespace: "presence", ActorId: "r1", Method: "bump"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("WithRequireDurable on ephemeral = %v, want ErrInvalid", err)
	}
	if err := m.Warm(t.Context(), Key{"presence", "r1"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("Warm on ephemeral = %v, want ErrInvalid", err)
	}

	// 0 Publisher calls, 0 disk dirs, 0 open DBs.
	if acquires.Load() != 0 {
		t.Fatalf("acquires = %d, want 0", acquires.Load())
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("expected 0 disk dirs for pure-RAM ephemeral, got %d (err=%v)", len(entries), err)
	}

	// Close stream and wait for IdleTTL eviction -> OnDeactivate runs -> next invoke starts fresh at 1.
	sub.Close()
	deadline := time.Now().Add(2 * time.Second)
	for deactivates.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if deactivates.Load() != 1 {
		t.Fatalf("expected OnDeactivate after IdleTTL, got %d", deactivates.Load())
	}
	resp2, err := m.Invoke(t.Context(), &Request{Namespace: "presence", ActorId: "r1", Method: "bump"})
	if err != nil || string(resp2.Payload) != "1" {
		t.Fatalf("after IdleTTL reset, bump = %v, %v (want 1)", resp2, err)
	}
	if activates.Load() != 2 {
		t.Fatalf("activates = %d, want 2", activates.Load())
	}
}

func TestEphemeralSQLiteDiskModeTier1CloseAndHandoffInstall(t *testing.T) {
	var acquires atomic.Int32
	reg := Registry{
		"scratch": {
			Ephemeral:  true,
			IdleTTL:    5 * time.Second,
			Migrations: []string{"CREATE TABLE notes(id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL)"},
			Methods: map[string]Method{
				"add": {Handle: func(ctx context.Context, tr *Turn, req *Request) (*Response, error) {
					var id int64
					if err := tr.SQL.QueryRowContext(ctx, "INSERT INTO notes(body) VALUES(?) RETURNING id", string(req.Payload)).Scan(&id); err != nil {
						return nil, err
					}
					return &Response{Payload: []byte(strconv.FormatInt(id, 10))}, nil
				}},
				"count": {ReadOnly: true, Handle: func(ctx context.Context, tr *Turn, _ *Request) (*Response, error) {
					var n int64
					if err := tr.SQL.QueryRowContext(ctx, "SELECT count(*) FROM notes").Scan(&n); err != nil {
						return nil, err
					}
					return &Response{Payload: []byte(strconv.FormatInt(n, 10))}, nil
				}},
			},
		},
	}

	m1, err := NewManager(reg, countingPub{onAcquire: func() { acquires.Add(1) }}, Options{
		Dir: t.TempDir(),
		Cache: CacheOptions{
			IdleDBClose: 40 * time.Millisecond,
			IdleEvict:   5 * time.Second,
		},
		Eviction: EvictionConfig{Policy: "static"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m1.Close()

	// Preview read before any write works without creating state.
	r0, err := m1.Invoke(t.Context(), &Request{Namespace: "scratch", ActorId: "s1", Method: "count"})
	if err != nil || string(r0.Payload) != "0" {
		t.Fatalf("initial count = %v, %v", r0, err)
	}
	if _, err := m1.Invoke(t.Context(), &Request{Namespace: "scratch", ActorId: "s1", Method: "add", Payload: []byte("one")}); err != nil {
		t.Fatal(err)
	}
	if _, err := m1.Invoke(t.Context(), &Request{Namespace: "scratch", ActorId: "s1", Method: "add", Payload: []byte("two")}); err != nil {
		t.Fatal(err)
	}

	// Wait for Tier-1 IdleDBClose (handle closed, actor stays resident with file on emptyDir).
	deadline := time.Now().Add(2 * time.Second)
	closedHandle := false
	for time.Now().Before(deadline) {
		m1.mu.Lock()
		a := m1.actors[Key{"scratch", "s1"}]
		closedHandle = a != nil && !a.open
		m1.mu.Unlock()
		if closedHandle {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !closedHandle {
		t.Fatal("expected Tier-1 IdleDBClose to close SQLite handle on idle SQL-backed ephemeral actor")
	}

	// Warm reopen from local disk preserves data.
	r2, err := m1.Invoke(t.Context(), &Request{Namespace: "scratch", ActorId: "s1", Method: "count"})
	if err != nil || string(r2.Payload) != "2" {
		t.Fatalf("count after Tier-1 reopen = %v, %v", r2, err)
	}

	// DrainEphemeral exports SQLite snapshot bytes; InstallEphemeral restores on m2!
	var exported []byte
	var exportedSchema uint32
	m1.DrainEphemeral(func(k Key, data []byte, schema uint32) {
		if k == (Key{"scratch", "s1"}) {
			exported = bytes.Clone(data)
			exportedSchema = schema
		}
	})
	if len(exported) == 0 || exportedSchema != 1 {
		t.Fatalf("expected exported SQLite snapshot at schema 1, got len=%d schema=%d", len(exported), exportedSchema)
	}

	m2, err := NewManager(reg, countingPub{onAcquire: func() { acquires.Add(1) }}, Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer m2.Close()

	if err := m2.InstallEphemeral(t.Context(), Key{"scratch", "s1"}, exported, exportedSchema); err != nil {
		t.Fatalf("InstallEphemeral: %v", err)
	}
	// Installing again while active must return ErrConflict.
	if err := m2.InstallEphemeral(t.Context(), Key{"scratch", "s1"}, exported, exportedSchema); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate InstallEphemeral = %v, want ErrConflict", err)
	}
	r3, err := m2.Invoke(t.Context(), &Request{Namespace: "scratch", ActorId: "s1", Method: "count"})
	if err != nil || string(r3.Payload) != "2" {
		t.Fatalf("count on restored m2 = %v, %v", r3, err)
	}
	if acquires.Load() != 0 {
		t.Fatalf("expected 0 publisher acquires, got %d", acquires.Load())
	}
}

type fakeEphemSession struct {
	epoch     uint64
	publishes atomic.Int32
	validates atomic.Int32
	closes    atomic.Int32
	closed    atomic.Bool
}

func (s *fakeEphemSession) Epoch() uint64 { return s.epoch }
func (s *fakeEphemSession) Publish(context.Context, Head, Head, []byte) error {
	s.publishes.Add(1)
	return errors.New("Publish must not be called on ephemeral session")
}
func (s *fakeEphemSession) Validate(context.Context, Head) error {
	s.validates.Add(1)
	return errors.New("Validate must not be called on ephemeral session")
}
func (s *fakeEphemSession) ValidateLocal(Head) error {
	if s.closed.Load() {
		return ErrUnavailable
	}
	return nil
}
func (s *fakeEphemSession) Close(context.Context) error {
	s.closed.Store(true)
	s.closes.Add(1)
	return nil
}

type fakeEphemPub struct {
	countingPub
	nextEpoch atomic.Uint64
	claims    atomic.Int32
	lastSess  atomic.Pointer[fakeEphemSession]
}

func (p *fakeEphemPub) AcquireEphemeral(context.Context, Key, uint32) (Session, error) {
	p.claims.Add(1)
	s := &fakeEphemSession{epoch: p.nextEpoch.Add(1)}
	p.lastSess.Store(s)
	return s, nil
}

func TestEphemeralDefaultLazyClaimVsOptInRendezvous(t *testing.T) {
	type st struct{ n int }
	pub := &fakeEphemPub{}
	reg := Registry{
		"lazy": {
			Ephemeral: true,
			NewState:  func(Key) any { return &st{} },
			Methods: map[string]Method{
				"inc": {Handle: func(_ context.Context, tr *Turn, _ *Request) (*Response, error) {
					s, _ := StateAs[*st](tr)
					s.n++
					return &Response{Payload: []byte(strconv.Itoa(s.n))}, nil
				}},
			},
		},
		"hrw": {
			Ephemeral:         true,
			RendezvousRouting: true,
			NewState:          func(Key) any { return &st{} },
			Methods: map[string]Method{
				"inc": {Handle: func(_ context.Context, tr *Turn, _ *Request) (*Response, error) {
					s, _ := StateAs[*st](tr)
					s.n++
					return &Response{Payload: []byte(strconv.Itoa(s.n))}, nil
				}},
			},
		},
	}
	m, err := NewManager(reg, pub, Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	// Default ephemeral claims once via AcquireEphemeral, sets epoch=1, 0 Publish/Validate across 10 turns.
	for i := 1; i <= 10; i++ {
		r, err := m.Invoke(t.Context(), &Request{Namespace: "lazy", ActorId: "a1", Method: "inc"})
		if err != nil || string(r.Payload) != strconv.Itoa(i) {
			t.Fatalf("lazy inc %d = %v, %v", i, r, err)
		}
	}
	if pub.claims.Load() != 1 {
		t.Fatalf("lazy claims = %d, want 1", pub.claims.Load())
	}
	if ep, ok := m.LocalEpoch(Key{"lazy", "a1"}); !ok || ep != 1 {
		t.Fatalf("LocalEpoch(lazy) = (%d, %v), want (1, true)", ep, ok)
	}
	sess := pub.lastSess.Load()
	if sess.publishes.Load() != 0 || sess.validates.Load() != 0 {
		t.Fatalf("expected 0 Publish/Validate on ephemeral session, got pub=%d val=%d", sess.publishes.Load(), sess.validates.Load())
	}

	// Opt-in Rendezvous ephemeral makes 0 AcquireEphemeral calls and keeps epoch=0.
	for i := 1; i <= 5; i++ {
		r, err := m.Invoke(t.Context(), &Request{Namespace: "hrw", ActorId: "h1", Method: "inc"})
		if err != nil || string(r.Payload) != strconv.Itoa(i) {
			t.Fatalf("hrw inc %d = %v, %v", i, r, err)
		}
	}
	if pub.claims.Load() != 1 {
		t.Fatalf("hrw must not call AcquireEphemeral, claims=%d", pub.claims.Load())
	}
	if ep, ok := m.LocalEpoch(Key{"hrw", "h1"}); ok || ep != 0 {
		t.Fatalf("LocalEpoch(hrw) = (%d, %v), want (0, false)", ep, ok)
	}

	// Evicting default ephemeral releases its session once.
	if !m.Evict(Key{"lazy", "a1"}) {
		t.Fatal("expected lazy actor to evict")
	}
	if sess.closes.Load() != 1 {
		t.Fatalf("expected session.Close called once on evict, got %d", sess.closes.Load())
	}
}

func TestDurableEmitEphemeralAndWriteBehindManualSync(t *testing.T) {
	sess := &wbSession{}
	reg := Registry{
		"agent": {
			WriteBehindWindow: 5 * time.Second,
			Streams:           &StreamConfig{},
			Migrations:        []string{"CREATE TABLE steps(id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL)"},
			Methods: map[string]Method{
				"step": {Retryable: true, Handle: func(ctx context.Context, tr *Turn, req *Request) (*Response, error) {
					if string(req.Payload) == "fail" {
						_ = tr.EmitEphemeral("ui", "token", []byte("should-not-deliver"))
						return nil, errors.New("boom")
					}
					if _, err := tr.SQL.ExecContext(ctx, "INSERT INTO steps(body) VALUES(?)", string(req.Payload)); err != nil {
						return nil, err
					}
					if err := tr.EmitEphemeral("ui", "token", req.Payload); err != nil {
						return nil, err
					}
					if string(req.Payload) == "final-dynamic" {
						if err := tr.RequireDurable(); err != nil {
							return nil, err
						}
					}
					return &Response{Payload: req.Payload}, nil
				}},
				"has_events_table": {ReadOnly: true, Handle: func(ctx context.Context, tr *Turn, _ *Request) (*Response, error) {
					var exists int
					if err := tr.SQL.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='_do_events')").Scan(&exists); err != nil {
						return nil, err
					}
					return &Response{Payload: []byte(strconv.Itoa(exists))}, nil
				}},
			},
		},
	}

	m, err := NewManager(reg, wbPub{sess: sess}, Options{
		Dir:        t.TempDir(),
		Durability: DurabilityOptions{OpenFresh: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	// Clean/absent Sync costs 0 publishes.
	if err := m.Sync(t.Context(), Key{"agent", "s1"}); err != nil {
		t.Fatalf("absent Sync: %v", err)
	}
	if sess.publishes.Load() != 0 {
		t.Fatalf("absent Sync published %d times", sess.publishes.Load())
	}

	// Open stream subscriber to receive live ephemeral token frames.
	sub, err := m.subscribe(t.Context(), &Frame{
		Namespace: "agent", ActorId: "s1", Type: "subscribe", Tags: []string{"ui"},
	}, 0)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer sub.Close()
	if _, err := sub.Recv(); err != nil {
		t.Fatal(err)
	}

	// First write migrates schema (durable publish #1).
	if _, err := m.Invoke(t.Context(), &Request{
		Namespace: "agent", ActorId: "s1", Method: "step", IdempotencyKey: "k0", Payload: []byte("init"),
	}); err != nil {
		t.Fatal(err)
	}
	if f, err := sub.Recv(); err != nil || f.Seq != 0 || string(f.Payload) != "init" {
		t.Fatalf("init ephemeral frame = %v, %v", f, err)
	}
	pubsAfterInit := sess.publishes.Load()

	// 5 intermediate steps: provisional SQLite updates + EmitEphemeral with 0 R2 publishes!
	for i := 1; i <= 5; i++ {
		body := fmt.Sprintf("tok-%d", i)
		resp, err := m.Invoke(t.Context(), &Request{
			Namespace: "agent", ActorId: "s1", Method: "step", IdempotencyKey: fmt.Sprintf("k%d", i), Payload: []byte(body),
		})
		if err != nil || resp.GetMetadata()["provisional"] != "true" {
			t.Fatalf("step %d: resp=%v err=%v", i, resp, err)
		}
		f, err := sub.Recv()
		if err != nil || f.Seq != 0 || f.Type != "token" || string(f.Payload) != body {
			t.Fatalf("ephemeral frame %d = %v, %v", i, f, err)
		}
	}
	if sess.publishes.Load() != pubsAfterInit {
		t.Fatalf("expected 0 publishes during provisional EmitEphemeral steps, got %d", sess.publishes.Load()-pubsAfterInit)
	}

	// Rolled-back turn must NOT emit its ephemeral frame.
	if _, err := m.Invoke(t.Context(), &Request{
		Namespace: "agent", ActorId: "s1", Method: "step", IdempotencyKey: "k-fail", Payload: []byte("fail"),
	}); err == nil {
		t.Fatal("expected error from failing turn")
	}

	// Manual Manager.Sync flushes all 5 buffered provisional steps in 1 CAS publish!
	if err := m.Sync(t.Context(), Key{"agent", "s1"}); err != nil {
		t.Fatalf("Manager.Sync: %v", err)
	}
	if got := sess.publishes.Load() - pubsAfterInit; got != 1 {
		t.Fatalf("expected exactly 1 publish after Manager.Sync, got %d", got)
	}
	// Second Sync when clean must do 0 publishes.
	if err := m.Sync(t.Context(), Key{"agent", "s1"}); err != nil {
		t.Fatalf("second Manager.Sync: %v", err)
	}
	if got := sess.publishes.Load() - pubsAfterInit; got != 1 {
		t.Fatalf("clean Manager.Sync published again: %d", got)
	}

	// Dynamic Turn.RequireDurable() flushes intermediate turns + final turn in 1 publish!
	if _, err := m.Invoke(t.Context(), &Request{
		Namespace: "agent", ActorId: "s1", Method: "step", IdempotencyKey: "k-mid", Payload: []byte("mid"),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := sub.Recv(); err != nil {
		t.Fatal(err)
	}
	respFinal, err := m.Invoke(t.Context(), &Request{
		Namespace: "agent", ActorId: "s1", Method: "step", IdempotencyKey: "k-fin", Payload: []byte("final-dynamic"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if respFinal.GetMetadata()["provisional"] == "true" {
		t.Fatal("dynamic Turn.RequireDurable must not return provisional=true")
	}
	if f, err := sub.Recv(); err != nil || string(f.Payload) != "final-dynamic" {
		t.Fatalf("final ephemeral frame = %v, %v", f, err)
	}
	if got := sess.publishes.Load() - pubsAfterInit; got != 2 {
		t.Fatalf("expected 2 total publishes after dynamic RequireDurable, got %d", got)
	}

	// HTTP X-Actor-Sync: true forces durable flush without changing idempotency fingerprint!
	srv := Server{Manager: m}.HTTP()
	req := httptest.NewRequest(http.MethodPost, "/v1/actors/agent/s1/step", bytes.NewReader([]byte("http-sync")))
	req.Header.Set("Idempotency-Key", "k-http-sync")
	req.Header.Set("X-Actor-Sync", "true")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	if w.Code != http.StatusOK || w.Header().Get("X-Actor-Provisional") == "true" {
		t.Fatalf("X-Actor-Sync HTTP = %d provisional=%q", w.Code, w.Header().Get("X-Actor-Provisional"))
	}
	if got := sess.publishes.Load() - pubsAfterInit; got != 3 {
		t.Fatalf("expected 3 total publishes after X-Actor-Sync, got %d", got)
	}
	// Replaying the same key WITHOUT X-Actor-Sync must match fingerprint (no ErrConflict).
	reqReplay := httptest.NewRequest(http.MethodPost, "/v1/actors/agent/s1/step", bytes.NewReader([]byte("http-sync")))
	reqReplay.Header.Set("Idempotency-Key", "k-http-sync")
	wReplay := httptest.NewRecorder()
	srv.ServeHTTP(wReplay, reqReplay)
	if wReplay.Code != http.StatusOK || wReplay.Body.String() != "http-sync" {
		t.Fatalf("replay without X-Actor-Sync = %d body=%q", wReplay.Code, wReplay.Body.String())
	}

	// Verify EmitEphemeral never created _do_events in SQLite.
	hasEv, err := m.Invoke(t.Context(), &Request{Namespace: "agent", ActorId: "s1", Method: "has_events_table"})
	if err != nil || string(hasEv.Payload) != "0" {
		t.Fatalf("expected _do_events to not exist, got %q (err=%v)", hasEv.GetPayload(), err)
	}
}

func BenchmarkEphemeralRAMBroadcast(b *testing.B) {
	reg := Registry{
		"relay": {
			Ephemeral: true,
			Streams:   &StreamConfig{},
			Methods: map[string]Method{
				"push": {Handle: func(_ context.Context, tr *Turn, req *Request) (*Response, error) {
					return nil, tr.EmitEphemeral("", "msg", req.Payload)
				}},
			},
		},
	}
	m, err := NewManager(reg, countingPub{}, Options{Dir: b.TempDir()})
	if err != nil {
		b.Fatal(err)
	}
	defer m.Close()
	req := &Request{Namespace: "relay", ActorId: "r1", Method: "push", Payload: []byte("hello")}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := m.Invoke(b.Context(), req); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEphemeralSQLiteTurn(b *testing.B) {
	reg := Registry{
		"esql": {
			Ephemeral:  true,
			Migrations: []string{"CREATE TABLE c(n INTEGER NOT NULL); INSERT INTO c VALUES(0)"},
			Methods: map[string]Method{
				"inc": {Handle: func(ctx context.Context, tr *Turn, _ *Request) (*Response, error) {
					var v int64
					if err := tr.SQL.QueryRowContext(ctx, "UPDATE c SET n=n+1 RETURNING n").Scan(&v); err != nil {
						return nil, err
					}
					return &Response{Payload: []byte(strconv.FormatInt(v, 10))}, nil
				}},
			},
		},
	}
	m, err := NewManager(reg, countingPub{}, Options{Dir: b.TempDir()})
	if err != nil {
		b.Fatal(err)
	}
	defer m.Close()
	req := &Request{Namespace: "esql", ActorId: "a1", Method: "inc"}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := m.Invoke(b.Context(), req); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDurableBroadcast(b *testing.B) {
	reg := Registry{
		"room": {
			Streams: &StreamConfig{},
			Methods: map[string]Method{
				"push": {Handle: func(ctx context.Context, tr *Turn, req *Request) (*Response, error) {
					_, err := tr.EmitBroadcast(ctx, "", "msg", req.Payload)
					return nil, err
				}},
			},
		},
	}
	m, err := NewManager(reg, NewVolatile(64<<20), Options{Dir: b.TempDir()})
	if err != nil {
		b.Fatal(err)
	}
	defer m.Close()
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		i++
		req := &Request{Namespace: "room", ActorId: "r1", Method: "push", Payload: []byte("hello"), IdempotencyKey: strconv.Itoa(i)}
		if _, err := m.Invoke(b.Context(), req); err != nil {
			b.Fatal(err)
		}
	}
}
