package actor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func streamFixture() Registry {
	def := fixture()["test"]
	def.Streams = &StreamConfig{Ping: "hello", Pong: "world"}
	add := def.Methods["add"]
	def.Methods["add"] = Method{Handle: func(ctx context.Context, turn *Turn, req *Request) (*Response, error) {
		r, err := add.Handle(ctx, turn, req)
		if err != nil {
			return nil, err
		}
		_, err = turn.EmitBroadcast(ctx, req.Metadata["tag"], "changed", r.Payload)
		if req.IdempotencyKey == "rollback" {
			return nil, ErrInvalid
		}
		return r, err
	}}
	return Registry{"test": def}
}

func TestCursorSurvivesGapAndFailedApply(t *testing.T) {
	var cursor Cursor
	var applied []uint64
	apply := func(f *Frame) error {
		applied = append(applied, f.Seq)
		return nil
	}
	for _, n := range []uint64{1, 0, 1, 3} {
		err := cursor.Apply(&Frame{Seq: n}, apply)
		if (n == 3) != errors.Is(err, ErrUnavailable) || cursor != 1 {
			t.Fatalf("seq=%d cursor=%d err=%v", n, cursor, err)
		}
	}
	if err := cursor.Apply(&Frame{Seq: 2}, func(*Frame) error { return io.ErrShortWrite }); !errors.Is(err, io.ErrShortWrite) || cursor != 1 {
		t.Fatal("advanced past failed client update")
	}
	for _, n := range []uint64{1, 2, 3} {
		if err := cursor.Apply(&Frame{Seq: n}, apply); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(applied, []uint64{1, 2, 3}) || cursor != 3 {
		t.Fatal(applied, cursor)
	}
}

type fencedPublisher struct {
	Publisher
	done chan struct{}
}

func (p *fencedPublisher) Done() <-chan struct{} { return p.done }
func (*fencedPublisher) Live() bool              { return true }

type testWire struct {
	in  chan *Frame
	out chan *Frame
}

func (w testWire) Send(f *Frame) error {
	w.out <- f
	return nil
}

func (w testWire) Recv() (*Frame, error) {
	f, ok := <-w.in
	if !ok {
		return nil, io.EOF
	}
	return f, nil
}

func TestFenceInterruptsHalfClosedStreamAndPendingHandshake(t *testing.T) {
	pub := &fencedPublisher{NewVolatile(1 << 20), make(chan struct{})}
	m := manager(t, streamFixture(), pub, Options{Admission: AdmissionOptions{MaxStreams: 2}})
	w := testWire{make(chan *Frame, 1), make(chan *Frame, 1)}
	w.in <- &Frame{Namespace: "test", ActorId: "one", Type: "subscribe"}
	close(w.in)
	done := make(chan error, 2)
	go func() { done <- m.ServeStream(t.Context(), w, nil) }()
	if f := await(t, w.out); f.Type != "subscribed" {
		t.Fatal(f)
	}
	idle := testWire{in: make(chan *Frame)}
	defer close(idle.in)
	go func() { done <- m.ServeStream(t.Context(), idle, nil) }()
	until(t, m, func() bool { return len(m.streams) == 2 })
	if err := m.ServeStream(t.Context(), w, nil); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("stream limit: %v", err)
	}
	close(pub.done)
	for range 2 {
		if err := await(t, done); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("fenced: %v", err)
		}
	}
	if !m.Evict(Key{"test", "one"}) {
		t.Fatal("fenced stream pinned actor")
	}
}

func subscribe(t *testing.T, m *Manager, after uint64, tag string) *subscription {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	e, err := m.subscribe(ctx, &Frame{Namespace: "test", ActorId: "one", AfterSeq: after, Tag: tag}, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.Close)
	if f, err := e.Recv(); err != nil || f.Type != "subscribed" {
		t.Fatalf("handshake %v: %v", f, err)
	}
	return e.(*subscription)
}

func receive(t *testing.T, s Endpoint, kind string, seq int, payload string) {
	t.Helper()
	f, err := s.Recv()
	if err != nil || f.Type != kind || f.Seq != uint64(seq) || string(f.Payload) != payload {
		t.Fatalf("want %s #%d %q, got %v: %v", kind, seq, payload, f, err)
	}
}

func TestEventPublicationGate(t *testing.T) {
	for _, mode := range []string{"commit", "reject", "lost-reply"} {
		t.Run(mode, func(t *testing.T) {
			start, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			pub := &instrumented{Publisher: NewVolatile(4 << 20)}
			var once atomic.Bool
			pub.publish = func(ctx context.Context, base, next Head) error {
				if base.Pos.IsZero() || once.Swap(true) {
					return nil
				}
				close(start)
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-release:
				}
				if mode == "reject" {
					return ErrUnavailable
				}
				return nil
			}
			m := manager(t, streamFixture(), pub, Options{})
			s := subscribe(t, m, 0, "")
			if _, err := m.Invoke(t.Context(), request("add", "rollback")); !errors.Is(err, ErrInvalid) {
				t.Fatal(err)
			}
			pub.loseReply.Store(mode == "lost-reply")
			write := invokeAsync(t.Context(), m, request("add", "once"))
			await(t, start)
			// Admit a second subscription while SQLite contains the speculative row.
			type opening struct {
				e   Endpoint
				err error
			}
			open := make(chan opening, 1)
			go func() {
				e, err := m.subscribe(t.Context(), &Frame{Namespace: "test", ActorId: "one"}, 0)
				open <- opening{e, err}
			}()
			until(t, m, func() bool {
				for c := range s.actor.calls {
					if c.stream != nil && c.claimed.Load() {
						return true
					}
				}
				return false
			})
			select {
			case f := <-s.out:
				t.Fatalf("speculative live event %v", f)
			case r := <-open:
				t.Fatalf("speculative replay %v", r)
			case <-time.After(20 * time.Millisecond):
			}
			unblock()
			w, join := await(t, write), await(t, open)
			if mode != "commit" {
				if w.err == nil || join.err == nil || len(s.out) != 0 {
					t.Fatalf("failed gate leaked output: %v %v %v", w.err, join.err, s.out)
				}
				await(t, s.Done())
				want := "0"
				if mode == "lost-reply" {
					want = "1"
				}
				expect(t, m, "get", "", want)
			} else {
				if w.err != nil || join.err != nil {
					t.Fatalf("commit: %v %v", w.err, join.err)
				}
				defer join.e.Close()
				receive(t, join.e, "subscribed", 0, "")
				receive(t, join.e, "changed", 1, "1")
				receive(t, s, "changed", 1, "1")
				expect(t, m, "add", "two", "2")
				receive(t, join.e, "changed", 2, "2")
			}
			expect(t, m, "add", "once", "1")
			restored := subscribe(t, m, 0, "")
			receive(t, restored, "changed", 1, "1")
			if restored.head != 1 && mode != "commit" {
				t.Fatal("duplicate retry")
			}
		})
	}
}

func TestSlowStreamPagedResumeAndGroupOrder(t *testing.T) {
	m := manager(t, streamFixture(), NewVolatile(16<<20), Options{GroupWindow: 3 * time.Millisecond})
	slow := subscribe(t, m, 0, "")
	fast := subscribe(t, m, 0, "")
	for base := 0; base < 80; base += 8 {
		var calls []<-chan result
		for i := range 8 {
			calls = append(calls, invokeAsync(t.Context(), m, request("add", fmt.Sprint(base+i))))
		}
		for i, ch := range calls {
			if r := await(t, ch); r.err != nil {
				t.Fatal(r.err)
			}
			n := base + i + 1
			receive(t, fast, "changed", n, strconv.Itoa(n))
		}
	}
	await(t, slow.Done())
	if len(slow.out) != 64 || len(m.GetStreams(fast.key, "")) != 1 {
		t.Fatal("slow reader was not isolated at the queue bound")
	}
	fast.Close()
	if !m.Evict(fast.key) {
		t.Fatal("stream pin leaked")
	}
	if _, err := m.subscribe(t.Context(), &Frame{Namespace: "test", ActorId: "one", AfterSeq: 81}, 0); !errors.Is(err, ErrInvalid) {
		t.Fatalf("future cursor: %v", err)
	}
	resumed := subscribe(t, m, 7, "")
	expect(t, m, "add", "live", "81")
	for n := 8; n <= 81; n++ {
		receive(t, resumed, "changed", n, strconv.Itoa(n))
	}
}

func TestReplayIgnoresFailingMigration(t *testing.T) {
	pub := NewVolatile(4 << 20)
	old := manager(t, streamFixture(), pub, Options{})
	expect(t, old, "add", "one", "1")
	old.Close()
	defs := streamFixture()
	def := defs["test"]
	def.Migrations = append(def.Migrations, "SELECT missing")
	defs["test"] = def
	receive(t, subscribe(t, manager(t, defs, pub, Options{}), 0, ""), "changed", 1, "1")
}

func TestHibernationAndTagIsolation(t *testing.T) {
	var reads atomic.Int32
	pub := &instrumented{Publisher: NewVolatile(4 << 20), validate: func(context.Context, Head) error {
		reads.Add(1)
		return nil
	}}
	m := manager(t, streamFixture(), pub, Options{Cache: CacheOptions{IdleDBClose: 10 * time.Millisecond, IdleEvict: 30 * time.Millisecond}, Eviction: EvictionConfig{Policy: "static"}})
	a, b := subscribe(t, m, 0, "blue"), subscribe(t, m, 0, "green")
	until(t, m, func() bool { return m.open == 0 && time.Since(a.actor.last) > m.opts.Cache.IdleEvict })
	if m.Evict(a.key) {
		t.Fatal("evicted connected room")
	}
	for _, f := range []*Frame{{Type: "hello"}, {Type: "attach", Attachment: []byte("user")}, {Type: "ephemeral.broadcast", Tag: "blue", Payload: []byte("typing")}} {
		if err := a.Send(f); err != nil {
			t.Fatal(err)
		}
	}
	receive(t, a, "world", 0, "")
	receive(t, a, "attached", 0, "")
	receive(t, a, "ephemeral.broadcast", 0, "typing")
	info := m.GetStreams(a.key, "blue")
	if len(info) != 1 || string(info[0].Attachment) != "user" || len(b.out) != 0 || reads.Load() != 2 {
		t.Fatal("unexpected delivery, attachment or read")
	}
	m.mu.Lock()
	open := m.open
	m.mu.Unlock()
	if open != 0 {
		t.Fatal("control frames woke SQLite")
	}
	req := request("add", "tagged")
	req.Metadata = map[string]string{"tag": "blue"}
	if _, err := m.Invoke(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	receive(t, a, "changed", 1, "1")
	if len(b.out) != 0 || pub.acquisitions.Load() != 1 {
		t.Fatal("tag leak or ownership changed")
	}
	receive(t, subscribe(t, m, 0, "blue"), "changed", 1, "1")
}

// Ephemeral frames leave with the reply that carries them, and only then.
func TestEmitEphemeral(t *testing.T) {
	open := func(t *testing.T, window time.Duration) (*Manager, *wbSession, *subscription) {
		def := fixture()["test"]
		def.Streams = &StreamConfig{}
		def.WriteBehindWindow = window
		for _, name := range []string{"add", "get"} {
			method := def.Methods[name]
			handle := method.Handle
			method.Handle = func(ctx context.Context, turn *Turn, req *Request) (*Response, error) {
				r, err := handle(ctx, turn, req)
				if err == nil {
					err = turn.EmitEphemeral("", name, r.Payload)
				}
				if req.IdempotencyKey == "rollback" {
					return nil, ErrInvalid
				}
				return r, err
			}
			def.Methods[name] = method
		}
		sess := &wbSession{}
		m := manager(t, Registry{"test": def}, wbPub{sess}, Options{})
		return m, sess, subscribe(t, m, 0, "")
	}
	idle := func(t *testing.T, s *subscription) {
		t.Helper()
		if n := len(s.out); n != 0 {
			t.Fatalf("%d unexpected frames", n)
		}
	}

	t.Run("published", func(t *testing.T) {
		m, sess, s := open(t, 0)
		entered, release := make(chan struct{}, 8), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		sess.onPublish = func() { entered <- struct{}{}; <-release }
		done := invokeAsync(t.Context(), m, request("add", "a"))
		await(t, entered)
		idle(t, s)
		unblock()
		if r := await(t, done); r.err != nil {
			t.Fatal(r.err)
		}
		receive(t, s, "add", 0, "1")
		if _, err := m.Invoke(t.Context(), request("add", "rollback")); !errors.Is(err, ErrInvalid) {
			t.Fatal(err)
		}
		expect(t, m, "add", "a", "1") // a replay
		idle(t, s)
	})

	t.Run("provisional", func(t *testing.T) {
		m, sess, s := open(t, time.Minute)
		expect(t, m, "add", "a", "1") // migrates, so it is durable
		receive(t, s, "add", 0, "1")
		before := sess.publishes.Load()
		for _, method := range []string{"add", "get"} {
			r, err := m.Invoke(t.Context(), request(method, "b"))
			if err != nil || r.Metadata["provisional"] != "true" {
				t.Fatalf("want a provisional %s, got %v, %v", method, r, err)
			}
			receive(t, s, method, 0, "2")
		}
		if n := sess.publishes.Load(); n != before {
			t.Fatalf("ephemeral frames forced %d publications", n-before)
		}
	})
}

// Presence lives in stream attachments. A read can list it and tell the others,
// even on the lease-bounded path, without publishing anything.
func TestTurnStreams(t *testing.T) {
	def := fixture()["test"]
	def.Methods["who"] = Method{ReadOnly: true, Handle: func(_ context.Context, turn *Turn, req *Request) (*Response, error) {
		var names []string
		for _, s := range turn.Streams(string(req.Payload)) {
			names = append(names, string(s.Attachment))
		}
		slices.Sort(names)
		return &Response{Payload: []byte(strings.Join(names, ","))}, turn.EmitEphemeral("", "looked", nil)
	}}
	who := func(m *Manager, tag string) (string, error) {
		r, err := m.Invoke(t.Context(), &Request{Namespace: "test", ActorId: "one", Method: "who", Payload: []byte(tag)})
		return string(r.GetPayload()), err
	}
	if _, err := who(manager(t, Registry{"test": def}, NewVolatile(1<<20), Options{}), ""); !errors.Is(err, ErrInvalid) {
		t.Fatalf("without StreamConfig: %v", err)
	}

	def.Streams = &StreamConfig{}
	sess := &wbSession{}
	m := manager(t, Registry{"test": def}, wbPub{sess}, Options{Durability: DurabilityOptions{OpenFresh: true, LeaseBoundedReads: true}})
	want := func(tag, names string) {
		t.Helper()
		if got, err := who(m, tag); err != nil || got != names {
			t.Fatalf("who(%q) = %q, %v; want %q", tag, got, err, names)
		}
	}
	ann, bob := subscribe(t, m, 0, "editors"), subscribe(t, m, 0, "viewers")
	for name, s := range map[string]*subscription{"ann": ann, "bob": bob} {
		if err := s.Send(&Frame{Type: "attach", Attachment: []byte(name)}); err != nil {
			t.Fatal(err)
		}
		receive(t, s, "attached", 0, "")
	}
	want("", "ann,bob")
	receive(t, ann, "looked", 0, "")
	want("viewers", "bob")
	bob.Close()
	want("", "ann")
	if n := sess.publishes.Load(); n != 0 {
		t.Fatalf("presence made %d publications", n)
	}
}
