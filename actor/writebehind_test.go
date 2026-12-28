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
