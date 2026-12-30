package cluster

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/store"
)

type stubOwnerDir struct {
	ownerFn func(context.Context, actor.Key) (durable.NodeID, uint64, uint32, error)
}

func (s *stubOwnerDir) Self() durable.Peer { return durable.Peer{} }
func (s *stubOwnerDir) Ready() bool        { return true }
func (s *stubOwnerDir) Discover(context.Context, map[durable.NodeID]durable.Peer) (map[durable.NodeID]durable.Peer, error) {
	return nil, nil
}
func (s *stubOwnerDir) Owner(ctx context.Context, k actor.Key) (durable.NodeID, uint64, uint32, error) {
	return s.ownerFn(ctx, k)
}
func (s *stubOwnerDir) Observe(context.Context, durable.NodeID) (durable.Peer, bool, error) {
	return durable.Peer{}, false, nil
}
func (s *stubOwnerDir) AnnounceDrain(context.Context, bool) error { return nil }
func (s *stubOwnerDir) AnnounceCordon(context.Context) error      { return nil }

func TestOwnerSharedCancellationIsolationAndPanicRecovery(t *testing.T) {
	wantID := durable.NodeID(store.NewID())
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	var calls sync.WaitGroup
	r := &Router{
		pub: &stubOwnerDir{
			ownerFn: func(ctx context.Context, _ actor.Key) (durable.NodeID, uint64, uint32, error) {
				started <- struct{}{}
				select {
				case <-release:
					return wantID, 7, 1, nil
				case <-ctx.Done():
					return durable.NodeID{}, 0, 0, ctx.Err()
				}
			},
		},
		ownerCalls: make(map[actor.Key]*ownerFlight),
	}
	key := actor.Key{Namespace: "counter", ID: "shared-1"}
	ctxA, cancelA := context.WithCancel(t.Context())
	var errA, errB error
	var idB durable.NodeID
	var epB uint64
	calls.Add(2)
	go func() {
		defer calls.Done()
		_, _, _, errA = r.ownerShared(ctxA, key)
	}()
	<-started
	go func() {
		defer calls.Done()
		idB, epB, _, errB = r.ownerShared(t.Context(), key)
	}()
	time.Sleep(20 * time.Millisecond)
	cancelA()
	close(release)
	calls.Wait()
	if errA == nil {
		t.Fatal("expected caller A to observe cancellation")
	}
	if errB != nil || idB != wantID || epB != 7 {
		t.Fatalf("caller B must survive caller A cancel: id=%v ep=%d err=%v", idB, epB, errB)
	}

	panicOnce := true
	r.pub = &stubOwnerDir{
		ownerFn: func(context.Context, actor.Key) (durable.NodeID, uint64, uint32, error) {
			if panicOnce {
				panicOnce = false
				panic("boom")
			}
			return wantID, 8, 1, nil
		},
	}
	if _, _, _, err := r.ownerShared(t.Context(), key); err == nil {
		t.Fatal("expected panic to be returned as error")
	}
	id, ep, _, err := r.ownerShared(t.Context(), key)
	if err != nil || id != wantID || ep != 8 {
		t.Fatalf("expected post-panic recovery, got id=%v ep=%d err=%v", id, ep, err)
	}
}
