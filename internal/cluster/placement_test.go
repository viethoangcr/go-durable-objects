package cluster

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type placementDir struct {
	self      durable.Peer
	peers     map[store.ID]durable.Peer
	announced atomic.Int32
}

func (d *placementDir) Self() durable.Peer { return d.self }
func (d *placementDir) Ready() bool        { return true }
func (d *placementDir) Discover(context.Context, map[store.ID]durable.Peer) (map[store.ID]durable.Peer, error) {
	return d.peers, nil
}
func (d *placementDir) Owner(context.Context, actor.Key) (store.ID, uint64, uint32, error) {
	return store.ID{}, 0, 1, nil
}
func (d *placementDir) Observe(_ context.Context, id store.ID) (durable.Peer, bool, error) {
	p, ok := d.peers[id]
	return p, !ok, nil
}
func (d *placementDir) AnnounceDrain(context.Context, bool) error {
	d.announced.Add(1)
	return nil
}

func TestCordonRejectsColdButAllowsWarmAndDedupsAnnounce(t *testing.T) {
	self := durable.Peer{Node: store.ID{1}, Address: "127.0.0.1:1001", MaxSchema: 1}
	other := durable.Peer{Node: store.ID{2}, Address: "127.0.0.1:1002", MaxSchema: 1}
	dir := &placementDir{self: self, peers: map[store.ID]durable.Peer{self.Node: self, other.Node: other}}
	r := &Router{
		pub:          dir,
		peers:        dir.peers,
		routes:       make(map[actor.Key]route),
		ownerCalls:   make(map[actor.Key]*ownerFlight),
		wrong:        make(map[store.ID]bool),
		saturated:    make(map[store.ID]time.Time),
		saturatedTTL: 10 * time.Second,
	}

	r.Cordon(t.Context())
	r.BeginDrain(t.Context())
	if got := dir.announced.Load(); got != 1 {
		t.Fatalf("AnnounceDrain calls = %d, want 1", got)
	}

	// Cold admission (no epoch header) must be rejected with drain header.
	coldCtx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(nodeHeader, self.Node.String()))
	if _, err := r.admit(coldCtx); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("cold admit after Cordon: got %v, want FailedPrecondition", err)
	}

	// Warm admission (epoch != 0) must still succeed while cordoned before BeginDrain stops readiness.
	r.draining.Store(false)
	warmCtx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(nodeHeader, self.Node.String(), epochHeader, "7"))
	if ep, err := r.admit(warmCtx); err != nil || ep != 7 {
		t.Fatalf("warm admit while cordoned: ep=%d err=%v, want 7, nil", ep, err)
	}

	// Cold placement must exclude the cordoned self and select the healthy peer.
	r.mu.Lock()
	picked := r.pickColdPeerLocked(actor.Key{Namespace: "chat", ID: "room-1"}, store.ID{}, nil, 1, time.Now())
	r.mu.Unlock()
	if picked.Node != other.Node {
		t.Fatalf("pickColdPeerLocked while cordoned = %v, want %v", picked.Node, other.Node)
	}
}

func TestPressureSpilloverAndFallback(t *testing.T) {
	p1 := durable.Peer{Node: store.ID{1}, Address: "127.0.0.1:1001", MaxSchema: 1}
	p2 := durable.Peer{Node: store.ID{2}, Address: "127.0.0.1:1002", MaxSchema: 1}
	dir := &placementDir{self: p1, peers: map[store.ID]durable.Peer{p1.Node: p1, p2.Node: p2}}
	r := &Router{
		pub:          dir,
		peers:        dir.peers,
		routes:       make(map[actor.Key]route),
		ownerCalls:   make(map[actor.Key]*ownerFlight),
		wrong:        make(map[store.ID]bool),
		saturated:    make(map[store.ID]time.Time),
		saturatedTTL: 10 * time.Second,
	}

	// Mark p1 saturated via rejection trailer; cold placement must spill to p2.
	r.rejected(p1.Node, "NodeSaturated", metadata.Pairs(saturatedHeader, "1"))
	r.mu.Lock()
	picked := r.pickColdPeerLocked(actor.Key{Namespace: "chat", ID: "a"}, store.ID{}, nil, 1, time.Now())
	r.mu.Unlock()
	if picked.Node != p2.Node {
		t.Fatalf("cold placement with p1 saturated = %v, want %v", picked.Node, p2.Node)
	}

	// Mark p2 saturated too; fallback must still return a candidate instead of empty.
	r.rejected(p2.Node, "NodeSaturated", metadata.Pairs(saturatedHeader, "1"))
	r.mu.Lock()
	fallback := r.pickColdPeerLocked(actor.Key{Namespace: "chat", ID: "a"}, store.ID{}, nil, 1, time.Now())
	r.mu.Unlock()
	if fallback.Address == "" {
		t.Fatal("expected fallback candidate when all peers are saturated")
	}
}

func TestLocalFirstColdPlacement(t *testing.T) {
	// Pick a key that rendezvous hashing would normally NOT assign to self.
	p1 := durable.Peer{Node: store.ID{1}, Address: "127.0.0.1:1001", MaxSchema: 1}
	p2 := durable.Peer{Node: store.ID{2}, Address: "127.0.0.1:1002", MaxSchema: 1}
	p3 := durable.Peer{Node: store.ID{3}, Address: "127.0.0.1:1003", MaxSchema: 1}
	peers := map[store.ID]durable.Peer{p1.Node: p1, p2.Node: p2, p3.Node: p3}
	dir := &placementDir{self: p1, peers: peers}
	r := &Router{
		pub:          dir,
		peers:        peers,
		routes:       make(map[actor.Key]route),
		ownerCalls:   make(map[actor.Key]*ownerFlight),
		wrong:        make(map[store.ID]bool),
		saturated:    make(map[store.ID]time.Time),
		saturatedTTL: 10 * time.Second,
	}

	var remoteKey actor.Key
	for _, id := range []string{"k1", "k2", "k3", "k4", "k5", "k6", "k7", "k8", "k9", "k10"} {
		k := actor.Key{Namespace: "chat", ID: id}
		if preferred(k, peers, 1, store.ID{}).Node != p1.Node {
			remoteKey = k
			break
		}
	}
	if remoteKey.ID == "" {
		t.Fatal("failed to find key mapped to remote peer")
	}

	// Default off: follows rendezvous hash to remote peer.
	r.mu.Lock()
	gotDefault := r.pickColdPeerLocked(remoteKey, store.ID{}, nil, 1, time.Now())
	r.mu.Unlock()
	if gotDefault.Node == p1.Node {
		t.Fatalf("expected default placement to pick remote peer, got self")
	}

	// Opt-in on: healthy self claims cold actor locally.
	r.SetLocalFirstColdPlacement(true)
	r.mu.Lock()
	gotSticky := r.pickColdPeerLocked(remoteKey, store.ID{}, nil, 1, time.Now())
	r.mu.Unlock()
	if gotSticky.Node != p1.Node {
		t.Fatalf("expected local-first placement to pick self, got %v", gotSticky.Node)
	}

	// Cordoned self must defer to a healthy remote peer even with local-first enabled.
	r.cordoned.Store(true)
	r.mu.Lock()
	gotCordoned := r.pickColdPeerLocked(remoteKey, store.ID{}, nil, 1, time.Now())
	r.mu.Unlock()
	if gotCordoned.Node == p1.Node {
		t.Fatalf("expected cordoned self to defer cold placement, got self")
	}
}
