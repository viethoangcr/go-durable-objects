package cluster

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	pb "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type blockedRestores struct {
	started chan string
	fail    chan struct{}
}

func (*blockedRestores) CachesImage() bool { return true }

func (p *blockedRestores) Acquire(ctx context.Context, key actor.Key, _ string, _ uint32) (actor.Session, actor.Head, error) {
	p.started <- key.ID
	select {
	case <-ctx.Done():
	case <-p.fail:
	}
	return nil, actor.Head{}, actor.ErrUnavailable
}

func TestWarmRestoresOutliveHandoffDeadlines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pub := &blockedRestores{make(chan string, 8), make(chan struct{}, 1)}
		get := actor.Method{ReadOnly: true, Handle: func(context.Context, *actor.Turn, *actor.Request) (*actor.Response, error) {
			panic("restore never succeeded")
		}}
		reg := actor.Registry{"counter": {Methods: map[string]actor.Method{"get": get}}}
		m, err := actor.NewManager(reg, pub, actor.Options{
			Dir:       t.TempDir(),
			Admission: actor.AdmissionOptions{MaxWait: 15 * time.Second, ActivationTimeout: 6 * time.Hour},
			Eviction:  actor.EvictionConfig{Policy: "static"}, // two warm restores at a time
		})
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		defer close(pub.fail)
		d := &staleDirectory{testDirectory: testDirectory{current: durable.Peer{Node: store.ID{2}, Address: "local", MaxSchema: 1}}}
		r, err := New(t.Context(), d, m, reg, insecure.NewCredentials(), time.Minute, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(nodeHeader, d.current.Node.String()))
		handoff := func(id string) error {
			call, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			_, err := r.Handoff(call, &pb.HandoffRequest{Namespace: "counter", ActorId: id})
			return err
		}
		for _, id := range []string{"first", "second", "third", "fourth"} {
			start := time.Now()
			if err := handoff(id); status.Code(err) != codes.DeadlineExceeded || time.Since(start) != 5*time.Second {
				t.Fatalf("%s after %s: %v", id, time.Since(start), err)
			}
		}
		if len(pub.started) != 2 || <-pub.started != "first" || <-pub.started != "second" {
			t.Fatal("expired RPCs released restore capacity")
		}
		for _, id := range []string{"first", "foreground"} {
			call, cancel := context.WithTimeout(ctx, time.Second)
			_, err := m.Invoke(call, &actor.Request{Namespace: "counter", ActorId: id, Method: "get"})
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("%s: %v", id, err)
			}
		}
		if len(pub.started) != 1 || <-pub.started != "foreground" {
			t.Fatal("foreground call did not share the first restore or lost its cold slot")
		}
		// Releasing any two of the three blocked calls frees at least one warm slot.
		pub.fail <- struct{}{}
		pub.fail <- struct{}{}
		synctest.Wait()
		if err := handoff("next"); status.Code(err) != codes.DeadlineExceeded || len(pub.started) != 1 || <-pub.started != "next" {
			t.Fatalf("failed activation did not return its slot: %v", err)
		}
	})
}
