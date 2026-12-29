package actor

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

type wbSession struct {
	publishes atomic.Int32
	releases  atomic.Int32
	head      Head
	onPublish func()
}

func (s *wbSession) Publish(_ context.Context, _, next Head, _ []byte) error {
	if s.onPublish != nil {
		s.onPublish()
	}
	s.publishes.Add(1)
	s.head = next
	return nil
}

func (s *wbSession) PublishAndRelease(ctx context.Context, base, next Head, data []byte) error {
	s.releases.Add(1)
	return s.Publish(ctx, base, next, data)
}

func (s *wbSession) Validate(context.Context, Head) error { return nil }
func (s *wbSession) Close(context.Context) error          { return nil }

type wbPub struct{ sess *wbSession }

func (p wbPub) Acquire(context.Context, Key, string, uint32) (Session, Head, error) {
	return p.sess, p.sess.head, nil
}

func TestWriteBehindProvisionalAndAtomicDrain(t *testing.T) {
	sess := &wbSession{}
	reg := Registry{"telemetry": {
		WriteBehindWindow: 250 * time.Millisecond,
		Migrations:        []string{"CREATE TABLE c(n INTEGER NOT NULL); INSERT INTO c VALUES(0)"},
		Methods: map[string]Method{
			"inc": {Retryable: true, Handle: func(ctx context.Context, tr *Turn, _ *Request) (*Response, error) {
				var v int64
				if err := tr.SQL.QueryRowContext(ctx, "UPDATE c SET n=n+1 RETURNING n").Scan(&v); err != nil {
					return nil, err
				}
				return &Response{Payload: []byte(fmt.Sprintf("%d", v))}, nil
			}},
			"sync_get": {ReadOnly: true, RequireDurable: true, Handle: func(ctx context.Context, tr *Turn, _ *Request) (*Response, error) {
				var v int64
				if err := tr.SQL.QueryRowContext(ctx, "SELECT n FROM c").Scan(&v); err != nil {
					return nil, err
				}
				return &Response{Payload: []byte(fmt.Sprintf("%d", v))}, nil
			}},
		},
	}}
	m, err := NewManager(reg, wbPub{sess: sess}, Options{
		Dir:        t.TempDir(),
		Durability: DurabilityOptions{OpenFresh: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	// First mutation with OpenFresh migrates schema so it goes durable.
	r1, err := m.Invoke(ctx, &Request{Namespace: "telemetry", ActorId: "a1", Method: "inc", IdempotencyKey: "k1"})
	if err != nil || string(r1.Payload) != "1" {
		t.Fatalf("first inc: %v %v", r1, err)
	}
	pubsBefore := sess.publishes.Load()
	// Next 5 mutations should return provisional immediately with 0 extra publishes.
	for i := 2; i <= 6; i++ {
		r, err := m.Invoke(ctx, &Request{Namespace: "telemetry", ActorId: "a1", Method: "inc", IdempotencyKey: fmt.Sprintf("k%d", i)})
		if err != nil || string(r.Payload) != fmt.Sprintf("%d", i) {
			t.Fatalf("inc %d: %v %v", i, r, err)
		}
		if r.GetMetadata()["provisional"] != "true" {
			t.Fatalf("expected provisional=true on inc %d, got %v", i, r.GetMetadata())
		}
	}
	if sess.publishes.Load() != pubsBefore {
		t.Fatalf("expected 0 flushes during accumulation, got %d", sess.publishes.Load()-pubsBefore)
	}
	// A durable read saves every earlier provisional write in one publication.
	r, err := m.Invoke(ctx, &Request{Namespace: "telemetry", ActorId: "a1", Method: "sync_get"})
	if err != nil || string(r.Payload) != "6" || r.GetMetadata()["provisional"] != "" {
		t.Fatalf("durable read: %v %v", r, err)
	}
	if n := sess.publishes.Load() - pubsBefore; n != 1 || sess.head.Pos.TXID < 6 {
		t.Fatalf("durable read made %d publications up to TXID %d", n, sess.head.Pos.TXID)
	}
	r, err = m.Invoke(ctx, &Request{Namespace: "telemetry", ActorId: "a1", Method: "inc", IdempotencyKey: "k7"})
	if err != nil || r.GetMetadata()["provisional"] != "true" {
		t.Fatalf("inc after durable read: %v %v", r, err)
	}
	// Clean drain must flush pending writes via atomic PublishAndRelease.
	if err := m.DrainErr(nil); err != nil {
		t.Fatalf("clean drain failed: %v", err)
	}
	if sess.releases.Load() == 0 {
		t.Fatal("expected PublishAndRelease on dirty drain")
	}
	if sess.head.Pos.TXID < 7 {
		t.Fatalf("expected durable head >= 7 after clean drain, got %d", sess.head.Pos.TXID)
	}
}

func TestWriteBehindStreamInvokeIsDurable(t *testing.T) {
	started := make(chan struct{}, 4)
	release := make(chan struct{})
	var gate atomic.Bool
	sess := &wbSession{
		onPublish: func() {
			if gate.Load() {
				started <- struct{}{}
				<-release
			}
		},
	}
	reg := Registry{"telemetry": {
		WriteBehindWindow: 10 * time.Second,
		Streams:           &StreamConfig{},
		Migrations:        []string{"CREATE TABLE c(n INTEGER NOT NULL); INSERT INTO c VALUES(0)"},
		Methods: map[string]Method{
			"inc": {Retryable: true, Handle: func(ctx context.Context, tr *Turn, _ *Request) (*Response, error) {
				var v int64
				if err := tr.SQL.QueryRowContext(ctx, "UPDATE c SET n=n+1 RETURNING n").Scan(&v); err != nil {
					return nil, err
				}
				return &Response{Payload: []byte(fmt.Sprintf("%d", v))}, nil
			}},
			"get": {ReadOnly: true, Handle: func(ctx context.Context, tr *Turn, _ *Request) (*Response, error) {
				var v int64
				if err := tr.SQL.QueryRowContext(ctx, "SELECT n FROM c").Scan(&v); err != nil {
					return nil, err
				}
				return &Response{Payload: []byte(fmt.Sprintf("%d", v))}, nil
			}},
		},
	}}
	m, err := NewManager(reg, wbPub{sess: sess}, Options{
		Dir:        t.TempDir(),
		Durability: DurabilityOptions{OpenFresh: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		gate.Store(false)
		select {
		case <-release:
		default:
			close(release)
		}
		m.Close()
	})
	ctx := t.Context()

	// Warm schema migration so subsequent calls are eligible for write-behind.
	if r, err := m.Invoke(ctx, &Request{Namespace: "telemetry", ActorId: "a1", Method: "inc", IdempotencyKey: "k1"}); err != nil || string(r.Payload) != "1" {
		t.Fatalf("warm inc: %v %v", r, err)
	}

	sub, err := m.subscribe(ctx, &Frame{Namespace: "telemetry", ActorId: "a1", Type: "subscribe"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	if f, err := sub.Recv(); err != nil || f.Type != "subscribed" {
		t.Fatalf("subscribed frame: %v %v", f, err)
	}

	// Stream write must wait for durable publication rather than answering provisionally.
	pubsBefore := sess.publishes.Load()
	gate.Store(true)
	done := make(chan error, 1)
	go func() {
		done <- sub.Send(&Frame{Type: "invoke", Method: "inc", IdempotencyKey: "k2"})
	}()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("stream invoke returned before Publish started (publishes=%d, err=%v)", sess.publishes.Load()-pubsBefore, err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for stream invoke Publish")
	}
	select {
	case err := <-done:
		t.Fatalf("stream invoke completed while Publish was still blocked: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	release <- struct{}{}
	gate.Store(false)
	if err := <-done; err != nil {
		t.Fatalf("stream invoke write: %v", err)
	}
	f, err := sub.Recv()
	if err != nil || f.Type != "result" || string(f.Payload) != "2" {
		t.Fatalf("stream write result: %v %v", f, err)
	}
	if sess.publishes.Load() != pubsBefore+1 || sess.head.Pos.TXID < 2 {
		t.Fatalf("stream write not durable: publishes=%d head=%+v", sess.publishes.Load()-pubsBefore, sess.head)
	}

	// Stream read while dirty must flush provisional writes before answering.
	r3, err := m.Invoke(ctx, &Request{Namespace: "telemetry", ActorId: "a1", Method: "inc", IdempotencyKey: "k3"})
	if err != nil || string(r3.Payload) != "3" || r3.GetMetadata()["provisional"] != "true" {
		t.Fatalf("direct provisional inc: %v %v", r3, err)
	}
	pubsBefore = sess.publishes.Load()
	gate.Store(true)
	go func() {
		done <- sub.Send(&Frame{Type: "invoke", Method: "get"})
	}()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("stream read on dirty actor returned before Publish started (publishes=%d, err=%v)", sess.publishes.Load()-pubsBefore, err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for stream read flush")
	}
	select {
	case err := <-done:
		t.Fatalf("stream read on dirty actor completed while Publish was blocked: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	release <- struct{}{}
	gate.Store(false)
	if err := <-done; err != nil {
		t.Fatalf("stream invoke read: %v", err)
	}
	f, err = sub.Recv()
	if err != nil || f.Type != "result" || string(f.Payload) != "3" {
		t.Fatalf("stream read result: %v %v", f, err)
	}
	if sess.publishes.Load() != pubsBefore+1 || sess.head.Pos.TXID < 3 {
		t.Fatalf("stream read did not flush dirty writes: publishes=%d head=%+v", sess.publishes.Load()-pubsBefore, sess.head)
	}
}

// A durable call that shares a group with a provisional write must not wait for
// the write-behind timer once the publication ahead of it finishes.
func TestWriteBehindDurableCallSkipsFlushTimer(t *testing.T) {
	for _, order := range [][]string{{"inc", "sync"}, {"sync", "inc"}} {
		t.Run(order[0]+"_first", func(t *testing.T) {
			var gate atomic.Bool
			started, release := make(chan struct{}), make(chan struct{})
			sess := &wbSession{onPublish: func() {
				if gate.CompareAndSwap(true, false) {
					close(started)
					<-release
				}
			}}
			ran := make(chan struct{}, 8)
			inc := func(ctx context.Context, tr *Turn, _ *Request) (*Response, error) {
				_, err := tr.SQL.ExecContext(ctx, "UPDATE c SET n=n+1")
				ran <- struct{}{}
				return nil, err
			}
			m, err := NewManager(Registry{"telemetry": {
				WriteBehindWindow: time.Minute,
				Migrations:        []string{"CREATE TABLE c(n INTEGER NOT NULL); INSERT INTO c VALUES(0)"},
				Methods: map[string]Method{
					"inc":  {Retryable: true, Handle: inc},
					"sync": {Retryable: true, RequireDurable: true, Handle: inc},
				},
			}}, wbPub{sess: sess}, Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			done := make(chan error, 8)
			invoke := func(method, key string) {
				go func() {
					_, err := m.Invoke(t.Context(), &Request{Namespace: "telemetry", ActorId: "a1", Method: method, IdempotencyKey: key})
					done <- err
				}()
				<-ran
			}
			// The first write also migrates, so it is durable.
			invoke("sync", "warm")
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			gate.Store(true)
			invoke("sync", "ahead")
			<-started
			// The loop runs one turn at a time, so both join the next group
			// before it can see the publication finish.
			invoke(order[0], "k1")
			invoke(order[1], "k2")
			close(release)
			for range 3 {
				select {
				case err := <-done:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("durable call waited for the write-behind timer")
				}
			}
		})
	}
}
