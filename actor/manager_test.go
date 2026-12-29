package actor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"
)

func fixture() Registry {
	method := func(query string, readOnly bool) Method {
		return Method{ReadOnly: readOnly, Handle: func(ctx context.Context, turn *Turn, _ *Request) (*Response, error) {
			var n int
			if err := turn.SQL.QueryRowContext(ctx, query).Scan(&n); err != nil {
				return nil, err
			}
			return &Response{Payload: []byte(strconv.Itoa(n)), Metadata: map[string]string{"source": "sql"}}, nil
		}}
	}
	return Registry{"test": {
		Migrations: []string{"CREATE TABLE counter(n INTEGER); INSERT INTO counter VALUES(0)"},
		Methods: map[string]Method{
			"get":    method("SELECT n FROM counter", true),
			"add":    method("UPDATE counter SET n=n+1 RETURNING n", false),
			"badget": method("UPDATE counter SET n=-1 RETURNING n", true),
		},
	}}
}

func request(method, key string) *Request {
	return &Request{Namespace: "test", ActorId: "one", Method: method, IdempotencyKey: key}
}

type delayedEpoch struct {
	Session
	entered, resume chan struct{}
}

func (s delayedEpoch) Epoch() uint64 {
	close(s.entered)
	<-s.resume
	return 1
}

func (delayedEpoch) AlarmGeneration() [16]byte { return [16]byte{} }

type delayedOwner struct {
	Publisher
	entered, resume chan struct{}
}

func (p delayedOwner) Acquire(ctx context.Context, key Key, path string, schema uint32) (Session, Head, error) {
	s, h, err := p.Publisher.Acquire(ctx, key, path, schema)
	if err == nil && key.ID == "one" {
		s = delayedEpoch{s, p.entered, p.resume}
	}
	return s, h, err
}

func TestActivationEpochDoesNotBlockOtherActors(t *testing.T) {
	p := delayedOwner{NewVolatile(16 << 20), make(chan struct{}), make(chan struct{})}
	m := manager(t, fixture(), p, Options{})
	resume := sync.OnceFunc(func() { close(p.resume) })
	defer resume()
	first := invokeAsync(t.Context(), m, request("add", "a"))
	select {
	case <-p.entered:
	case r := <-first:
		t.Fatal(r.err)
	}
	other := request("add", "b")
	other.ActorId = "two"
	select {
	case r := <-invokeAsync(t.Context(), m, other):
		if r.err != nil || string(r.response.GetPayload()) != "1" {
			t.Fatal(r)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("epoch lookup blocked unrelated actor")
	}
	resume()
	if r := <-first; r.err != nil {
		t.Fatal(r.err)
	}
}

func TestWarmRejectsBeforeActivation(t *testing.T) {
	pub := &instrumented{Publisher: NewVolatile(16 << 20)}
	m := manager(t, fixture(), pub, Options{})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := m.Warm(ctx, Key{"test", "one"}); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled warm: %v", err)
	}
	for _, id := range []string{"", strings.Repeat("a", 1024)} {
		if err := m.Warm(t.Context(), Key{"test", id}); !errors.Is(err, ErrInvalid) {
			t.Errorf("invalid warm: %v", err)
		}
	}
	m.Close()
	if pub.acquisitions.Load() != 0 {
		t.Fatalf("invalid warm triggered %d acquisitions", pub.acquisitions.Load())
	}
}

func manager(t testing.TB, defs Registry, pub Publisher, opts Options) *Manager {
	t.Helper()
	opts.Dir = t.TempDir()
	m, err := NewManager(defs, pub, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	return m
}

func expect(t testing.TB, m *Manager, method, key, value string) {
	t.Helper()
	r, err := m.Invoke(t.Context(), request(method, key))
	if err != nil || string(r.GetPayload()) != value {
		t.Fatalf("%s %s: %q, %v (want %s)", method, key, r.GetPayload(), err, value)
	}
}

type instrumented struct {
	Publisher
	acquisitions atomic.Int32
	publish      func(context.Context, Head, Head) error
	loseReply    atomic.Bool
	onAcquire    func(string)
	validate     func(context.Context, Head) error
}

func (p *instrumented) Acquire(ctx context.Context, k Key, path string, maxSchema uint32) (Session, Head, error) {
	p.acquisitions.Add(1)
	if p.onAcquire != nil {
		p.onAcquire(path)
	}
	s, h, err := p.Publisher.Acquire(ctx, k, path, maxSchema)
	return &observed{s, p}, h, err
}

type observed struct {
	Session
	p *instrumented
}

func (s *observed) Publish(ctx context.Context, base, next Head, data []byte) error {
	if s.p.publish != nil {
		if err := s.p.publish(ctx, base, next); err != nil {
			return err
		}
	}
	if err := s.Session.Publish(ctx, base, next, data); err != nil {
		return err
	}
	if !base.Pos.IsZero() && s.p.loseReply.Swap(false) {
		return context.DeadlineExceeded
	}
	return nil
}

func (s *observed) Validate(ctx context.Context, head Head) error {
	if s.p.validate != nil {
		if err := s.p.validate(ctx, head); err != nil {
			return err
		}
	}
	return s.Session.Validate(ctx, head)
}

func invokeAsync(ctx context.Context, m *Manager, req *Request) <-chan result {
	done := make(chan result, 1)
	go func() {
		r, err := m.Invoke(ctx, req)
		done <- result{response: r, err: err}
	}()
	return done
}

func await[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for actor")
		var zero T
		return zero
	}
}

func TestSingleflightAndIdempotency(t *testing.T) {
	p := &instrumented{Publisher: NewVolatile(16 << 20)}
	m := manager(t, fixture(), p, Options{GroupWindow: 2 * time.Millisecond})
	req := request("add", "same")
	req.Metadata = map[string]string{"b": "2", "a": "1"}
	var calls []<-chan result
	for range 24 {
		calls = append(calls, invokeAsync(t.Context(), m, req))
	}
	for _, done := range calls {
		r := await(t, done)
		if r.err != nil || string(r.response.GetPayload()) != "1" || r.response.GetMetadata()["source"] != "sql" {
			t.Fatalf("duplicate: %v, %v", r.response, r.err)
		}
	}
	if p.acquisitions.Load() != 1 || !m.Evict(Key{"test", "one"}) {
		t.Fatal("expected one idle activation")
	}
	req.Metadata = map[string]string{"a": "1", "b": "2"}
	if r, err := m.Invoke(t.Context(), req); err != nil || string(r.GetPayload()) != "1" {
		t.Fatalf("restored replay: %v, %v", r, err)
	}
	req.Payload = []byte("other")
	if _, err := m.Invoke(t.Context(), req); !errors.Is(err, ErrConflict) {
		t.Fatalf("fingerprint mismatch: %v", err)
	}
	if _, err := m.Invoke(t.Context(), request("badget", "")); err == nil {
		t.Fatal("read-only write succeeded")
	}
	expect(t, m, "get", "", "1")
}

type expiringPublisher struct {
	*instrumented
	expired atomic.Bool
}

func (p *expiringPublisher) Live() bool          { return !p.expired.Load() }
func (*expiringPublisher) Done() <-chan struct{} { return nil }

func TestLeaseExpiresDuringPublication(t *testing.T) {
	store := NewVolatile(16 << 20)
	p := &expiringPublisher{instrumented: &instrumented{Publisher: store}}
	p.publish = func(_ context.Context, base, _ Head) error {
		if !base.Pos.IsZero() {
			p.expired.Store(true) // keeper blocked; no Done notification
		}
		return nil
	}
	defs := fixture()
	methods := defs["test"].Methods
	add := methods["add"]
	var effects atomic.Int32
	methods["add"] = Method{Handle: func(ctx context.Context, turn *Turn, req *Request) (*Response, error) {
		turn.AfterCommit(func(context.Context) error { effects.Add(1); return nil })
		return add.Handle(ctx, turn, req)
	}}
	m := manager(t, defs, p, Options{})
	for _, key := range []string{"committed", "stale"} {
		if r, err := m.Invoke(t.Context(), request("add", key)); !errors.Is(err, ErrUnavailable) || r != nil {
			t.Fatalf("%s: %v, %v", key, r, err)
		}
	}
	m.Close()
	if effects.Load() != 0 || p.acquisitions.Load() != 1 {
		t.Fatal("released an effect or admitted another activation after expiry")
	}
	fresh := manager(t, defs, store, Options{})
	expect(t, fresh, "get", "", "1")
	expect(t, fresh, "add", "committed", "1")
}

func TestLeaseExpiresDuringEffect(t *testing.T) {
	for _, count := range []int{1, 2} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			store := NewVolatile(16 << 20)
			p := &expiringPublisher{instrumented: &instrumented{Publisher: store}}
			defs := fixture()
			methods := defs["test"].Methods
			add := methods["add"]
			calls := 0
			methods["add"] = Method{Handle: func(ctx context.Context, turn *Turn, req *Request) (*Response, error) {
				for range count {
					turn.AfterCommit(func(context.Context) error {
						calls++
						p.expired.Store(true)
						return nil
					})
				}
				return add.Handle(ctx, turn, req)
			}}
			m := manager(t, defs, p, Options{})
			r, err := m.Invoke(t.Context(), request("add", "committed"))
			if r != nil || !errors.Is(err, ErrUnavailable) || calls != 1 {
				t.Errorf("after expiry: response=%v err=%v effects=%d", r, err, calls)
			}
			m.Close()
			fresh := manager(t, defs, store, Options{})
			expect(t, fresh, "add", "committed", "1")
			expect(t, fresh, "get", "", "1")
			if calls != 1 {
				t.Fatal("unexpected effect count after retry", calls)
			}
		})
	}
}

func TestOutputGate(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("failed=%t", fail), func(t *testing.T) {
			ctx := t.Context()
			started, release := make(chan struct{}), make(chan struct{})
			entered := make(chan string, 4)
			effects := make(chan string, 2)
			defs := fixture()
			methods := defs["test"].Methods
			handlerErr := errors.New("handler saw speculative state")
			methods["error"] = Method{ReadOnly: true, Handle: func(context.Context, *Turn, *Request) (*Response, error) {
				entered <- "error"
				return nil, handlerErr
			}}
			for _, name := range []string{"get", "add"} {
				orig := methods[name]
				methods[name] = Method{ReadOnly: orig.ReadOnly, Handle: func(ctx context.Context, turn *Turn, req *Request) (*Response, error) {
					r, err := orig.Handle(ctx, turn, req)
					if name == "add" {
						turn.AfterCommit(func(context.Context) error { effects <- req.IdempotencyKey; return nil })
					}
					entered <- name
					return r, err
				}}
			}
			p := &instrumented{Publisher: NewVolatile(16 << 20)}
			var blocked atomic.Bool
			p.publish = func(ctx context.Context, base, _ Head) error {
				if !base.Pos.IsZero() && blocked.CompareAndSwap(false, true) {
					close(started)
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-release:
					}
					if fail {
						return errors.New("unknown publication result")
					}
				}
				return nil
			}
			m := manager(t, defs, p, Options{})
			first := invokeAsync(ctx, m, request("add", "first"))
			await(t, started)
			await(t, entered)
			second := invokeAsync(ctx, m, request("add", "second"))
			await(t, entered)
			read := invokeAsync(ctx, m, request("get", ""))
			await(t, entered)
			bad := invokeAsync(ctx, m, request("error", ""))
			await(t, entered)
			for _, ch := range []<-chan result{first, second, read, bad} {
				select {
				case <-ch:
					t.Fatal("response escaped the gate")
				default:
				}
			}
			if len(effects) != 0 {
				t.Fatal("effect escaped the gate")
			}
			close(release)
			if fail {
				for _, ch := range []<-chan result{first, second, read, bad} {
					if r := await(t, ch); !errors.Is(r.err, ErrUnavailable) || r.response != nil {
						t.Fatalf("leaked speculative output: %+v", r)
					}
				}
				expect(t, m, "get", "", "0")
				if len(effects) != 0 || p.acquisitions.Load() != 2 {
					t.Fatal("failed flush ran effects or retained incarnation")
				}
				return
			}
			for ch, want := range map[<-chan result]string{first: "1", second: "2", read: "2"} {
				if r := await(t, ch); r.err != nil || string(r.response.GetPayload()) != want {
					t.Fatalf("unexpected response: %v, %v", r.response, r.err)
				}
			}
			if r := await(t, bad); !errors.Is(r.err, handlerErr) || len(effects) != 2 {
				t.Fatalf("missing error or effects: %v, %d", r.err, len(effects))
			}
			expect(t, m, "add", "first", "1")
			if len(effects) != 2 {
				t.Fatal("replay repeated effect")
			}
		})
	}
}

func TestPanicAndAbort(t *testing.T) {
	defs := fixture()
	methods := defs["test"].Methods
	for _, name := range []string{"panic", "abort"} {
		methods[name] = Method{Handle: func(ctx context.Context, turn *Turn, _ *Request) (*Response, error) {
			if _, err := turn.SQL.ExecContext(ctx, "DELETE FROM counter"); err != nil {
				return nil, err
			}
			if name == "abort" {
				turn.Abort()
			}
			panic("handler panic")
		}}
	}
	p := &instrumented{Publisher: NewVolatile(16 << 20)}
	m := manager(t, defs, p, Options{})
	expect(t, m, "add", "one", "1")
	for _, name := range []string{"panic", "abort"} {
		if _, err := m.Invoke(t.Context(), request(name, name)); !errors.Is(err, ErrUnavailable) {
			t.Fatal(err)
		}
		expect(t, m, "get", "", "1")
	}
	if p.acquisitions.Load() != 3 {
		t.Fatal("actor was not restored after each fault")
	}
}

func TestMigrationDoesNotFenceRollbackUntilMutation(t *testing.T) {
	pub := NewVolatile(16 << 20)
	old := manager(t, fixture(), pub, Options{})
	expect(t, old, "add", "one", "1")
	old.Close()
	defs := fixture()
	def := defs["test"]
	def.Migrations = append(def.Migrations, "ALTER TABLE counter ADD COLUMN tag TEXT")
	defs["test"] = def
	canary := manager(t, defs, pub, Options{})
	expect(t, canary, "get", "", "1")
	expect(t, canary, "add", "one", "1")
	canary.Close()
	old = manager(t, fixture(), pub, Options{})
	expect(t, old, "get", "", "1")
	old.Close()
	newer := manager(t, defs, pub, Options{})
	expect(t, newer, "add", "two", "2")
	newer.Close()
	old = manager(t, fixture(), pub, Options{})
	if _, err := old.Invoke(t.Context(), request("get", "")); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("incompatible schema admitted: %v", err)
	}
	expect(t, manager(t, defs, pub, Options{}), "get", "", "2")
}

// withMigration returns the fixture with one more migration.
func withMigration(script string) Registry {
	defs := fixture()
	def := defs["test"]
	def.Migrations = append(def.Migrations, script)
	defs["test"] = def
	return defs
}

func TestReadPreviewsPendingMigrations(t *testing.T) {
	pub := NewVolatile(16 << 20)
	old := manager(t, fixture(), pub, Options{})
	expect(t, old, "add", "one", "1")
	old.Close()
	defs := withMigration("ALTER TABLE counter ADD COLUMN tag INTEGER DEFAULT 7")
	defs["test"].Methods["tag"] = Method{ReadOnly: true, Handle: func(ctx context.Context, turn *Turn, _ *Request) (*Response, error) {
		var tag string
		err := turn.SQL.QueryRowContext(ctx, "SELECT tag FROM counter").Scan(&tag)
		return &Response{Payload: []byte(tag)}, err
	}}
	newer := manager(t, defs, pub, Options{})
	expect(t, newer, "tag", "", "7")
	expect(t, newer, "tag", "", "7")
	newer.Close()
	expect(t, manager(t, fixture(), pub, Options{}), "add", "two", "2")
}

// endless never finishes on its own.
const endless = `CREATE TABLE z(n); WITH RECURSIVE c(n) AS
	(SELECT 1 UNION ALL SELECT n+1 FROM c) INSERT INTO z SELECT max(n) FROM c`

// SQLite rolls back the transaction of an interrupted write, which breaks the
// database, so a caller's deadline must not reach a migration.
func TestAbandonedCallKeepsActor(t *testing.T) {
	pub := &instrumented{Publisher: NewVolatile(16 << 20)}
	old := manager(t, fixture(), pub, Options{})
	expect(t, old, "add", "one", "1")
	old.Close()
	slow := manager(t, withMigration(strings.Replace(endless, "FROM c)", "FROM c WHERE n<1000000)", 1)), pub, Options{})
	if err := slow.Warm(t.Context(), Key{"test", request("get", "").ActorId}); err != nil {
		t.Fatal(err)
	}
	before := pub.acquisitions.Load()
	for _, req := range []*Request{request("get", ""), request("add", "abandoned")} {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		_, err := slow.Invoke(ctx, req)
		cancel()
		if err == nil {
			t.Skip("the migration finished before the deadline")
		}
		expect(t, slow, "get", "", "1")
	}
	expect(t, slow, "add", "two", "2")
	if n := pub.acquisitions.Load() - before; n != 0 {
		t.Fatalf("abandoned calls restarted the actor %d times", n)
	}
}

// Operators find the actor to repair by the metric and the log.
func TestMigrationFailureIsReported(t *testing.T) {
	for name, tc := range map[string]struct {
		script string
		want   error
	}{
		"error":    {"SELECT missing", ErrMigration},
		"too slow": {endless, ErrUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			var log bytes.Buffer
			metrics := prometheus.NewRegistry()
			m := manager(t, withMigration(tc.script), NewVolatile(1<<20), Options{
				Admission: AdmissionOptions{MaxPendingAge: 200 * time.Millisecond},
				Observability: ObservabilityOptions{
					Logger:            slog.New(slog.NewTextHandler(&log, nil)),
					MetricsRegisterer: metrics,
				},
			})
			for _, req := range []*Request{request("get", ""), request("add", "once")} {
				if _, err := m.Invoke(t.Context(), req); !errors.Is(err, tc.want) {
					t.Fatalf("%s: %v", req.Method, err)
				}
			}
			m.Close()
			families, err := metrics.Gather()
			if err != nil {
				t.Fatal(err)
			}
			var failures float64
			for _, f := range families {
				if f.GetName() == "godo_migration_failures_total" {
					failures = f.GetMetric()[0].GetCounter().GetValue()
				}
			}
			if failures != 2 {
				t.Fatalf("counted %v failures, want 2", failures)
			}
			if !strings.Contains(log.String(), "actor="+request("get", "").ActorId) {
				t.Fatalf("log: %s", log.String())
			}
		})
	}
}

func TestMigrationFailureKeepsActor(t *testing.T) {
	pub := &instrumented{Publisher: NewVolatile(16 << 20)}
	old := manager(t, fixture(), pub, Options{})
	expect(t, old, "add", "one", "1")
	old.Close()
	// Fails only for actors that have counted.
	broken := manager(t, withMigration("CREATE TABLE z(n CHECK(n<1)); INSERT INTO z SELECT n FROM counter"), pub, Options{})
	before := pub.acquisitions.Load()
	for range 2 {
		for _, req := range []*Request{request("add", "two"), request("get", "")} {
			if _, err := broken.Invoke(t.Context(), req); !errors.Is(err, ErrMigration) {
				t.Fatalf("%s: %v", req.Method, err)
			}
		}
	}
	// Internal reads of godo's own tables do not need the migration.
	if err := broken.Warm(t.Context(), Key{"test", request("get", "").ActorId}); err != nil {
		t.Fatal(err)
	}
	if n := pub.acquisitions.Load() - before; n != 1 {
		t.Fatalf("activated %d times, want 1", n)
	}
	healthy := request("add", "one")
	healthy.ActorId = "empty"
	if _, err := broken.Invoke(t.Context(), healthy); err != nil {
		t.Fatalf("unaffected actor: %v", err)
	}
	broken.Close()
	expect(t, manager(t, withMigration("CREATE TABLE z(n)"), pub, Options{}), "add", "two", "2")
}

func TestInputGateAndQueueLimits(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	p := &instrumented{Publisher: NewVolatile(16 << 20)}
	p.publish = func(ctx context.Context, base, _ Head) error {
		if !base.Pos.IsZero() {
			return nil
		}
		close(started)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	m := manager(t, fixture(), p, Options{Cache: CacheOptions{MaxActors: 1}, Admission: AdmissionOptions{MaxRequests: 1, MaxWait: 100 * time.Millisecond}})
	ctx := t.Context()
	queued := invokeAsync(ctx, m, request("add", "one"))
	await(t, started)
	if m.Evict(Key{"test", "one"}) {
		t.Fatal("evicted loading actor")
	}
	if _, err := m.Invoke(ctx, request("get", "")); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("count limit: %v", err)
	}
	another := request("get", "")
	another.ActorId = "other"
	if _, err := m.Invoke(ctx, another); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("activation limit: %v", err)
	}
	if r := await(t, queued); !errors.Is(r.err, ErrOverloaded) {
		t.Fatalf("queue wait: %v", r.err)
	}
	close(release)
	m.Close()
	// The timed-out call must not mutate the actor when activation completes.
	expect(t, manager(t, fixture(), p, Options{}), "get", "", "0")
	for _, opts := range []Options{{Admission: AdmissionOptions{MaxBytes: 32}}, {Admission: AdmissionOptions{MaxTotalBytes: 32}}} {
		limited := manager(t, fixture(), p, opts)
		req := request("add", "key")
		req.Payload = make([]byte, 100)
		if _, err := limited.Invoke(ctx, req); !errors.Is(err, ErrOverloaded) {
			t.Fatalf("bytes limit: %v", err)
		}
	}
}

func TestFailedStrongRead(t *testing.T) {
	p := &instrumented{Publisher: NewVolatile(16 << 20)}
	var fail atomic.Bool
	p.validate = func(context.Context, Head) error {
		if fail.Load() {
			return errors.New("owner moved")
		}
		return nil
	}
	m := manager(t, fixture(), p, Options{})
	expect(t, m, "add", "key", "1")
	fail.Store(true)
	if r, err := m.Invoke(t.Context(), request("get", "")); r != nil || !errors.Is(err, ErrUnavailable) {
		t.Fatalf("served unfenced read: %v %v", r, err)
	}
	fail.Store(false)
	expect(t, m, "get", "", "1")
}

func TestLostPublicationReplyRestoresIdempotency(t *testing.T) {
	p := &instrumented{Publisher: NewVolatile(16 << 20)}
	p.loseReply.Store(true)
	m := manager(t, fixture(), p, Options{})
	if r, err := m.Invoke(t.Context(), request("add", "one")); r != nil || !errors.Is(err, ErrUnavailable) {
		t.Fatalf("acknowledged ambiguous outcome: %v %v", r, err)
	}
	expect(t, m, "add", "one", "1")
	expect(t, m, "add", "two", "2")
	if p.acquisitions.Load() != 2 {
		t.Fatal("did not restore the committed history")
	}
}

func TestPendingAgeBreaksGate(t *testing.T) {
	p := &instrumented{Publisher: NewVolatile(16 << 20)}
	p.publish = func(ctx context.Context, base, _ Head) error {
		if base.Pos.IsZero() {
			return nil
		}
		<-ctx.Done()
		return ctx.Err()
	}
	m := manager(t, fixture(), p, Options{Admission: AdmissionOptions{MaxPendingAge: 50 * time.Millisecond}})
	c := invokeAsync(t.Context(), m, request("add", "one"))
	if r := await(t, c); !errors.Is(r.err, ErrUnavailable) {
		t.Fatalf("expired publication: %+v", r)
	}
	expect(t, m, "get", "", "0")
}

func TestAbortBreaksEarlierWaiters(t *testing.T) {
	p := &instrumented{Publisher: NewVolatile(16 << 20)}
	started := make(chan struct{})
	p.publish = func(ctx context.Context, base, _ Head) error {
		if !base.Pos.IsZero() {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}
	defs := fixture()
	defs["test"].Methods["abort"] = Method{Handle: func(_ context.Context, turn *Turn, _ *Request) (*Response, error) {
		turn.Abort()
		return nil, nil
	}}
	m := manager(t, defs, p, Options{})
	first := invokeAsync(t.Context(), m, request("add", "one"))
	await(t, started)
	abort := invokeAsync(t.Context(), m, request("abort", "two"))
	for _, done := range []<-chan result{first, abort} {
		if r := await(t, done); !errors.Is(r.err, ErrUnavailable) {
			t.Fatalf("released uncommitted response: %v", r.err)
		}
	}
	expect(t, m, "get", "", "0")
}

func TestEffectsRunOutsideTurnAndPinActor(t *testing.T) {
	defs := fixture()
	var m *Manager
	add := defs["test"].Methods["add"].Handle
	defs["test"].Methods["withEffect"] = Method{Handle: func(ctx context.Context, turn *Turn, req *Request) (*Response, error) {
		turn.AfterCommit(func(ctx context.Context) error {
			if m.Evict(Key{"test", "one"}) {
				return errors.New("evicted during effect")
			}
			// A nested call to the same actor must not deadlock the turn loop.
			_, err := m.Invoke(ctx, request("get", ""))
			return err
		})
		return add(ctx, turn, req)
	}}
	effectErrors := make(chan error, 1)
	m = manager(t, defs, NewVolatile(16<<20), Options{
		Admission:     AdmissionOptions{MaxRequests: 1},
		OnEffectError: func(_ Key, err error) { effectErrors <- err },
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if _, err := m.Invoke(ctx, request("withEffect", "one")); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-effectErrors:
		t.Fatal(err)
	default:
	}
}

func TestEffectsCannotChangeCommittedResponse(t *testing.T) {
	defs := fixture()
	add := defs["test"].Methods["add"].Handle
	defs["test"].Methods["effect"] = Method{Handle: func(ctx context.Context, turn *Turn, req *Request) (*Response, error) {
		r, err := add(ctx, turn, req)
		turn.AfterCommit(func(context.Context) error {
			r.Metadata["source"] = "after"
			r.Payload[0] = '9'
			return ErrOverloaded
		})
		return r, err
	}}
	var failures []error
	m := manager(t, defs, NewVolatile(16<<20), Options{
		OnEffectError: func(_ Key, err error) { failures = append(failures, err) },
	})
	req := request("effect", "one")
	first, err := m.Invoke(t.Context(), req)
	if err != nil || first.GetMetadata()["source"] != "sql" || string(first.GetPayload()) != "1" {
		t.Fatalf("response changed by effect: %v %v", first, err)
	}
	replay, err := m.Invoke(t.Context(), req)
	if err != nil || !proto.Equal(first, replay) || len(failures) != 1 || failures[0] != ErrOverloaded {
		t.Fatalf("replay: %v %v, effect errors: %v", replay, err, failures)
	}
}

func TestHandlerCannotChangeRecordedKey(t *testing.T) {
	defs := fixture()
	methods := defs["test"].Methods
	add := methods["add"].Handle
	methods["add"] = Method{Handle: func(ctx context.Context, turn *Turn, req *Request) (*Response, error) {
		req.IdempotencyKey = "rewritten"
		return add(ctx, turn, req)
	}}
	m := manager(t, defs, NewVolatile(16<<20), Options{})
	expect(t, m, "add", "one", "1")
	expect(t, m, "add", "one", "1")
}

func TestBurstCoalescesAndRestores(t *testing.T) {
	p := &instrumented{Publisher: NewVolatile(16 << 20)}
	var grouped atomic.Bool
	p.publish = func(_ context.Context, from, to Head) error {
		if to.Pos.TXID-from.Pos.TXID > 1 {
			grouped.Store(true)
		}
		return nil
	}
	m := manager(t, fixture(), p, Options{GroupWindow: 20 * time.Millisecond})
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := m.Invoke(t.Context(), request("add", strconv.Itoa(i))); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if !grouped.Load() || !m.Evict(Key{"test", "one"}) {
		t.Fatal("no grouped publication or idle release")
	}
	expect(t, m, "get", "", "32")
}

func BenchmarkBurst(b *testing.B) {
	m := manager(b, fixture(), NewVolatile(256<<20), Options{GroupWindow: 2 * time.Millisecond, Admission: AdmissionOptions{MaxRequests: 512}})
	expect(b, m, "get", "", "0")
	var id atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := m.Invoke(b.Context(), request("add", strconv.FormatInt(id.Add(1), 10))); err != nil {
				b.Error(err)
				return
			}
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "turns/s")
	expect(b, m, "get", "", strconv.Itoa(b.N))
}
