package actor

import (
	"context"
	"errors"
	"os"
	"strconv"
	"testing"
	"testing/synctest"
	"time"
)

// ephemeralFixture counts in RAM. "add" also emits the new count, and its
// payload selects a failure after the change.
func ephemeralFixture() Registry {
	return Registry{"test": {
		Ephemeral: true,
		IdleTTL:   time.Hour,
		Streams:   &StreamConfig{},
		NewState:  func(Key) any { return new(int) },
		Methods: map[string]Method{
			"get": {ReadOnly: true, Handle: func(_ context.Context, t *Turn, _ *Request) (*Response, error) {
				return &Response{Payload: []byte(strconv.Itoa(*t.State().(*int)))}, nil
			}},
			"add": {Handle: func(_ context.Context, t *Turn, req *Request) (*Response, error) {
				n := t.State().(*int)
				*n++
				payload := []byte(strconv.Itoa(*n))
				if err := t.EmitEphemeral("", "count", payload); err != nil {
					return nil, err
				}
				switch string(req.Payload) {
				case "fail":
					return nil, ErrInvalid
				case "abort":
					t.Abort()
				case "panic":
					panic("test")
				}
				return &Response{Payload: payload}, nil
			}},
		},
	}}
}

type noAcquire struct{ t *testing.T }

func (p noAcquire) Acquire(context.Context, Key, string, uint32) (Session, Head, error) {
	p.t.Error("ephemeral actor restored durable state")
	return nil, Head{}, ErrUnavailable
}

func TestEphemeralValidation(t *testing.T) {
	handler := func(context.Context, *Turn, *Request) (*Response, error) { return nil, nil }
	for name, def := range map[string]Definition{
		"migrations":            {Ephemeral: true, Migrations: []string{"CREATE TABLE t(n)"}},
		"alarm":                 {Ephemeral: true, Alarm: func(context.Context, AlarmInfo) (AlarmTurn, error) { return nil, nil }},
		"write-behind":          {Ephemeral: true, WriteBehindWindow: time.Second},
		"idempotency window":    {Ephemeral: true, IdempotencyWindow: time.Second},
		"negative TTL":          {Ephemeral: true, IdleTTL: -1},
		"require durable":       {Ephemeral: true, Methods: map[string]Method{"m": {RequireDurable: true, Handle: handler}}},
		"lease-bounded read":    {Ephemeral: true, Methods: map[string]Method{"m": {LeaseBoundedRead: true, Handle: handler}}},
		"TTL when durable":      {IdleTTL: time.Second},
		"hook when durable":     {OnDeactivate: func(context.Context, Key, any) {}},
		"NewState when durable": {NewState: func(Key) any { return nil }},
	} {
		if m, err := NewManager(Registry{"test": def}, NewVolatile(1<<20), Options{Dir: t.TempDir()}); err == nil {
			m.Close()
			t.Errorf("accepted %s", name)
		}
	}
}

func TestEphemeralKeepsStateInRAMOnly(t *testing.T) {
	m := manager(t, ephemeralFixture(), noAcquire{t}, Options{})
	expect(t, m, "add", "", "1")
	expect(t, m, "add", "same", "2")
	expect(t, m, "add", "same", "3") // keys are ignored
	expect(t, m, "get", "", "3")
	if files, err := os.ReadDir(m.opts.Dir); err != nil || len(files) != 0 {
		t.Fatalf("ephemeral actor used disk: %v, %v", files, err)
	}
	if m.open != 0 || m.disk != 0 {
		t.Fatalf("reserved %d databases and %d bytes", m.open, m.disk)
	}
	if err := m.Warm(t.Context(), Key{"test", "one"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("Warm = %v", err)
	}
	if !m.Evict(Key{"test", "one"}) {
		t.Fatal("actor not evictable")
	}
	expect(t, m, "get", "", "0")
}

func TestEphemeralIdleTTL(t *testing.T) {
	for _, tc := range []struct {
		policy string
		ttl    time.Duration
	}{{"static", 5 * time.Second}, {"static", 3 * time.Hour}, {"adaptive", 5 * time.Second}, {"adaptive", 3 * time.Hour}} {
		t.Run(tc.policy+"/"+tc.ttl.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reg := ephemeralFixture()
				def := reg["test"]
				def.IdleTTL = tc.ttl
				reg["test"] = def
				m := manager(t, reg, noAcquire{t}, Options{Eviction: EvictionConfig{Policy: tc.policy}})
				expect(t, m, "add", "", "1")
				time.Sleep(tc.ttl - 2*time.Second)
				synctest.Wait()
				expect(t, m, "get", "", "1")
				time.Sleep(tc.ttl + 2*time.Second)
				synctest.Wait()
				expect(t, m, "get", "", "0")
				m.Close()
			})
		})
	}
}

func TestEphemeralHandlerFailures(t *testing.T) {
	m := manager(t, ephemeralFixture(), noAcquire{t}, Options{})
	add := func(payload string) error {
		_, err := m.Invoke(t.Context(), &Request{Namespace: "test", ActorId: "one", Method: "add", Payload: []byte(payload)})
		return err
	}
	if err := add("fail"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("fail = %v", err)
	}
	expect(t, m, "get", "", "1") // RAM changes are not rolled back
	for _, mode := range []string{"abort", "panic"} {
		if err := add(mode); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("%s = %v", mode, err)
		}
		expect(t, m, "get", "", "0") // the incarnation was discarded
	}

	reg := ephemeralFixture()
	def := reg["test"]
	def.NewState = func(Key) any { panic("test") }
	reg["test"] = def
	m = manager(t, reg, noAcquire{t}, Options{})
	if _, err := m.Invoke(t.Context(), request("get", "")); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("panicking NewState = %v", err)
	}
}

type ephemeralLease struct {
	noAcquire
	lost chan struct{}
}

func (p ephemeralLease) AcquireEphemeral(context.Context, Key) (Session, error) { return p, nil }
func (p ephemeralLease) Epoch() uint64                                          { return 7 }
func (p ephemeralLease) Close(context.Context) error                            { return nil }
func (p ephemeralLease) Publish(context.Context, Head, Head, []byte) error {
	p.t.Error("ephemeral actor published")
	return nil
}
func (p ephemeralLease) Validate(context.Context, Head) error {
	p.t.Error("ephemeral actor read the manifest")
	return nil
}
func (p ephemeralLease) ValidateLocal(Head) error {
	select {
	case <-p.lost:
		return ErrUnavailable
	default:
		return nil
	}
}

func TestEphemeralLostLeaseWithholdsReply(t *testing.T) {
	lease := ephemeralLease{noAcquire{t}, make(chan struct{})}
	m := manager(t, ephemeralFixture(), lease, Options{})
	expect(t, m, "add", "", "1")
	if epoch, ok := m.LocalEpoch(Key{"test", "one"}); !ok || epoch != 7 {
		t.Fatalf("epoch = %d, %v", epoch, ok)
	}
	s := subscribe(t, m, 0, "")
	close(lease.lost)
	if _, err := m.Invoke(t.Context(), request("add", "")); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("reply after lost lease: %v", err)
	}
	if f, err := s.Recv(); err == nil {
		t.Fatalf("frame after lost lease: %v", f)
	}
}

func TestEmitEphemeral(t *testing.T) {
	m := manager(t, ephemeralFixture(), noAcquire{t}, Options{})
	if _, err := m.subscribe(t.Context(), &Frame{Namespace: "test", ActorId: "one", AfterSeq: 1}, 0); !errors.Is(err, ErrInvalid) {
		t.Fatalf("replay from an ephemeral actor = %v", err)
	}
	s := subscribe(t, m, 0, "")
	expect(t, m, "add", "", "1")
	receive(t, s, "count", 0, "1")
	if _, err := m.Invoke(t.Context(), &Request{Namespace: "test", ActorId: "one", Method: "add", Payload: []byte("fail")}); err == nil {
		t.Fatal("want error")
	}
	expect(t, m, "add", "", "3")
	receive(t, s, "count", 0, "3") // nothing from the failed turn
}

// Durable turns send ephemeral frames only once their reply is due, and leave
// no trace of them in the database.
func TestEmitEphemeralFromDurableTurns(t *testing.T) {
	reg := func(window time.Duration) Registry {
		def := fixture()["test"]
		def.Streams = &StreamConfig{}
		def.WriteBehindWindow = window
		add := def.Methods["add"].Handle
		def.Methods["add"] = Method{Handle: func(ctx context.Context, turn *Turn, req *Request) (*Response, error) {
			r, err := add(ctx, turn, req)
			if err == nil {
				err = turn.EmitEphemeral("", "count", r.Payload)
			}
			if req.IdempotencyKey == "rollback" {
				return nil, ErrInvalid
			}
			return r, err
		}}
		def.Methods["events"] = Method{ReadOnly: true, Handle: func(ctx context.Context, turn *Turn, _ *Request) (*Response, error) {
			var n int
			err := turn.SQL.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_schema WHERE name='_do_events'").Scan(&n)
			return &Response{Payload: []byte(strconv.Itoa(n))}, err
		}}
		return Registry{"test": def}
	}

	t.Run("published", func(t *testing.T) {
		entered, release := make(chan struct{}, 8), make(chan struct{}, 8)
		sess := &wbSession{}
		m := manager(t, reg(0), wbPub{sess}, Options{})
		s := subscribe(t, m, 0, "")
		sess.onPublish = func() { entered <- struct{}{}; <-release }
		done := invokeAsync(t.Context(), m, request("add", "a"))
		await(t, entered)
		s.actor.hub.mu.Lock()
		queued := len(s.out)
		s.actor.hub.mu.Unlock()
		if queued != 0 {
			t.Fatal("frame sent before publication")
		}
		close(release)
		if r := await(t, done); r.err != nil {
			t.Fatal(r.err)
		}
		receive(t, s, "count", 0, "1")
		if _, err := m.Invoke(t.Context(), request("add", "rollback")); err == nil {
			t.Fatal("want error")
		}
		expect(t, m, "add", "a", "1") // a replay sends nothing
		expect(t, m, "add", "b", "2")
		receive(t, s, "count", 0, "2")
		expect(t, m, "events", "", "0")
	})

	t.Run("provisional", func(t *testing.T) {
		sess := &wbSession{}
		m := manager(t, reg(time.Minute), wbPub{sess}, Options{})
		s := subscribe(t, m, 0, "")
		expect(t, m, "add", "a", "1") // migrates, so it is durable
		receive(t, s, "count", 0, "1")
		before := sess.publishes.Load()
		r, err := m.Invoke(t.Context(), request("add", "b"))
		if err != nil || r.Metadata["provisional"] != "true" {
			t.Fatalf("want a provisional reply, got %v, %v", r, err)
		}
		receive(t, s, "count", 0, "2")
		if n := sess.publishes.Load(); n != before {
			t.Fatalf("EmitEphemeral forced %d publications", n-before)
		}
	})
}
