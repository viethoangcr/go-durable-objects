package cluster

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	pb "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type placementDir struct {
	self      durable.Peer
	peers     map[durable.NodeID]durable.Peer
	announced atomic.Int32
	owner     durable.NodeID
	epoch     uint64
}

func (d *placementDir) Self() durable.Peer { return d.self }
func (d *placementDir) Ready() bool        { return true }
func (d *placementDir) Discover(context.Context, map[durable.NodeID]durable.Peer) (map[durable.NodeID]durable.Peer, error) {
	return d.peers, nil
}
func (d *placementDir) Owner(context.Context, actor.Key) (durable.NodeID, uint64, uint32, error) {
	return d.owner, d.epoch, 1, nil
}
func (d *placementDir) Observe(_ context.Context, id durable.NodeID) (durable.Peer, bool, error) {
	p, ok := d.peers[id]
	return p, !ok, nil
}
func (d *placementDir) AnnounceDrain(context.Context, bool) error {
	d.announced.Add(1)
	return nil
}

func (d *placementDir) AnnounceCordon(context.Context) error {
	return errors.New("cordon write failed")
}

func TestCordonRejectsColdButAllowsWarm(t *testing.T) {
	self := durable.Peer{Node: durable.NodeID{1}, Address: "127.0.0.1:1001", MaxSchema: 1}
	other := durable.Peer{Node: durable.NodeID{2}, Address: "127.0.0.1:1002", MaxSchema: 1}
	dir := &placementDir{self: self, peers: map[durable.NodeID]durable.Peer{self.Node: self, other.Node: other}}
	r := &Router{
		pub:          dir,
		peers:        dir.peers,
		routes:       make(map[actor.Key]route),
		ownerCalls:   make(map[actor.Key]*ownerFlight),
		wrong:        make(map[durable.NodeID]bool),
		saturated:    make(map[durable.NodeID]time.Time),
		saturatedTTL: 10 * time.Second,
	}

	r.Cordon(t.Context())
	if got := dir.announced.Load(); got != 0 {
		t.Fatalf("AnnounceDrain calls during cordon = %d, want 0", got)
	}

	// Cold admission (no epoch header) must be rejected with drain header.
	coldCtx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(nodeHeader, self.Node.String()))
	if _, err := r.admit(coldCtx); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("cold admit after Cordon: got %v, want FailedPrecondition", err)
	}

	// Warm admission (epoch != 0) must still succeed until full drain.
	warmCtx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(nodeHeader, self.Node.String(), epochHeader, "7"))
	if ep, err := r.admit(warmCtx); err != nil || ep != 7 {
		t.Fatalf("warm admit while cordoned: ep=%d err=%v, want 7, nil", ep, err)
	}

	// Cold placement must exclude the cordoned self and select the healthy peer.
	r.mu.Lock()
	key := actor.Key{Namespace: "chat", ID: "room-1"}
	picked, _ := r.pickColdPeerLocked(key, durable.NodeID{}, nil, 1, time.Now())
	r.mu.Unlock()
	if picked.Node != other.Node {
		t.Fatalf("pickColdPeerLocked while cordoned = %v, want %v", picked.Node, other.Node)
	}
	r.rejected(other.Node, "RequestNotDelivered", metadata.Pairs(saturatedHeader, "1"))
	if _, err := r.resolve(t.Context(), key, false, nil); !errors.Is(err, actor.ErrOverloaded) {
		t.Fatalf("resolve with only a saturated successor = %v, want overload", err)
	}
	delete(r.peers, other.Node)
	if _, err := r.resolve(t.Context(), key, false, nil); !errors.Is(err, actor.ErrUnavailable) {
		t.Fatalf("resolve with only cordoned self = %v, want unavailable", err)
	}
	r.BeginDrain(t.Context())
	r.BeginDrain(t.Context())
	if got := dir.announced.Load(); got != 1 {
		t.Fatalf("AnnounceDrain calls after failed cordon and BeginDrain = %d, want 1", got)
	}
}

func TestPressureSpilloverAndFallback(t *testing.T) {
	p1 := durable.Peer{Node: durable.NodeID{1}, Address: "127.0.0.1:1001", MaxSchema: 1}
	p2 := durable.Peer{Node: durable.NodeID{2}, Address: "127.0.0.1:1002", MaxSchema: 1}
	dir := &placementDir{self: p1, peers: map[durable.NodeID]durable.Peer{p1.Node: p1, p2.Node: p2}}
	r := &Router{
		pub:          dir,
		peers:        dir.peers,
		routes:       make(map[actor.Key]route),
		ownerCalls:   make(map[actor.Key]*ownerFlight),
		wrong:        make(map[durable.NodeID]bool),
		saturated:    make(map[durable.NodeID]time.Time),
		saturatedTTL: 10 * time.Second,
	}

	// Mark p1 saturated via rejection trailer; cold placement must spill to p2.
	r.rejected(p1.Node, "NodeSaturated", metadata.Pairs(saturatedHeader, "1"))
	r.mu.Lock()
	picked, _ := r.pickColdPeerLocked(actor.Key{Namespace: "chat", ID: "a"}, durable.NodeID{}, nil, 1, time.Now())
	r.mu.Unlock()
	if picked.Node != p2.Node {
		t.Fatalf("cold placement with p1 saturated = %v, want %v", picked.Node, p2.Node)
	}

	// Mark p2 saturated too; placement must return overload rather than bypass pressure.
	r.rejected(p2.Node, "NodeSaturated", metadata.Pairs(saturatedHeader, "1"))
	r.mu.Lock()
	_, err := r.pickColdPeerLocked(actor.Key{Namespace: "chat", ID: "a"}, durable.NodeID{}, nil, 1, time.Now())
	r.mu.Unlock()
	if !errors.Is(err, actor.ErrOverloaded) {
		t.Fatalf("all saturated = %v, want overload", err)
	}
}

func TestLocalFirstColdPlacement(t *testing.T) {
	// Pick a key that rendezvous hashing would normally NOT assign to self.
	p1 := durable.Peer{Node: durable.NodeID{1}, Address: "127.0.0.1:1001", MaxSchema: 1}
	p2 := durable.Peer{Node: durable.NodeID{2}, Address: "127.0.0.1:1002", MaxSchema: 1}
	p3 := durable.Peer{Node: durable.NodeID{3}, Address: "127.0.0.1:1003", MaxSchema: 1}
	peers := map[durable.NodeID]durable.Peer{p1.Node: p1, p2.Node: p2, p3.Node: p3}
	dir := &placementDir{self: p1, peers: peers}
	r := &Router{
		pub:          dir,
		peers:        peers,
		routes:       make(map[actor.Key]route),
		ownerCalls:   make(map[actor.Key]*ownerFlight),
		wrong:        make(map[durable.NodeID]bool),
		saturated:    make(map[durable.NodeID]time.Time),
		saturatedTTL: 10 * time.Second,
	}

	var remoteKey actor.Key
	for _, id := range []string{"k1", "k2", "k3", "k4", "k5", "k6", "k7", "k8", "k9", "k10"} {
		k := actor.Key{Namespace: "chat", ID: id}
		if preferred(k, peers, 1, durable.NodeID{}).Node != p1.Node {
			remoteKey = k
			break
		}
	}
	if remoteKey.ID == "" {
		t.Fatal("failed to find key mapped to remote peer")
	}

	// Default off: follows rendezvous hash to remote peer.
	r.mu.Lock()
	gotDefault, _ := r.pickColdPeerLocked(remoteKey, durable.NodeID{}, nil, 1, time.Now())
	r.mu.Unlock()
	if gotDefault.Node == p1.Node {
		t.Fatalf("expected default placement to pick remote peer, got self")
	}

	// Opt-in on: healthy self claims cold actor locally.
	r.SetLocalFirstColdPlacement(true)
	r.mu.Lock()
	gotSticky, _ := r.pickColdPeerLocked(remoteKey, durable.NodeID{}, nil, 1, time.Now())
	r.mu.Unlock()
	if gotSticky.Node != p1.Node {
		t.Fatalf("expected local-first placement to pick self, got %v", gotSticky.Node)
	}

	// Cordoned self must defer to a healthy remote peer even with local-first enabled.
	r.cordoned.Store(true)
	r.mu.Lock()
	gotCordoned, _ := r.pickColdPeerLocked(remoteKey, durable.NodeID{}, nil, 1, time.Now())
	r.mu.Unlock()
	if gotCordoned.Node == p1.Node {
		t.Fatalf("expected cordoned self to defer cold placement, got self")
	}
}

type placementPeerServer struct {
	pb.UnimplementedInternalActorServiceServer
	healthy   durable.NodeID
	cordoned  durable.NodeID
	handedOff atomic.Int32
}

func (p *placementPeerServer) admit(ctx context.Context) error {
	node := metadata.ValueFromIncomingContext(ctx, nodeHeader)[0]
	if node == p.healthy.String() || len(metadata.ValueFromIncomingContext(ctx, epochHeader)) != 0 {
		return nil
	}
	header := saturatedHeader
	if node == p.cordoned.String() {
		header = cordonHeader
	}
	_ = grpc.SetTrailer(ctx, metadata.Pairs(header, "1"))
	return status.Error(codes.FailedPrecondition, "RequestNotDelivered")
}

func (p *placementPeerServer) ForwardInvoke(ctx context.Context, _ *actor.Request) (*actor.Response, error) {
	return &actor.Response{}, p.admit(ctx)
}

func (p *placementPeerServer) ForwardStream(s pb.InternalActorService_ForwardStreamServer) error {
	if err := p.admit(s.Context()); err != nil {
		return err
	}
	if _, err := s.Recv(); err != nil {
		return err
	}
	return s.Send(&actor.Frame{})
}

func (p *placementPeerServer) Handoff(ctx context.Context, _ *pb.HandoffRequest) (*actor.Response, error) {
	if err := p.admit(ctx); err != nil {
		return nil, err
	}
	p.handedOff.Add(1)
	return &actor.Response{}, nil
}

func TestPlacementSpillover(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	defer server.Stop()
	peerServer := &placementPeerServer{}
	pb.RegisterInternalActorServiceServer(server, peerServer)
	key := actor.Key{Namespace: "chat", ID: "room"}
	self := durable.Peer{Node: durable.NodeID{7}, Address: ln.Addr().String(), MaxSchema: 1}
	peers := make(map[durable.NodeID]durable.Peer)
	for i := byte(1); i <= 6; i++ {
		id := durable.NodeID{i}
		peers[id] = durable.Peer{Node: id, Address: self.Address, MaxSchema: 1}
	}
	// The healthy peer is last in rendezvous order. One of the first five is cordoned.
	for i := range 6 {
		p := preferred(key, peers, 1, durable.NodeID{})
		if i == 0 {
			peerServer.cordoned = p.Node
		}
		if i == 5 {
			peerServer.healthy = p.Node
		}
		delete(peers, p.Node)
	}
	go server.Serve(ln)
	for _, operation := range []string{"invoke", "stream", "handoff", "all-saturated", "warm-owner"} {
		t.Run(operation, func(t *testing.T) {
			members := map[durable.NodeID]durable.Peer{self.Node: self}
			for i := byte(1); i <= 6; i++ {
				id := durable.NodeID{i}
				if operation != "all-saturated" || id != peerServer.healthy {
					members[id] = durable.Peer{Node: id, Address: self.Address, MaxSchema: 1}
				}
			}
			dir := &placementDir{self: self, peers: members}
			if operation == "warm-owner" {
				dir.owner, dir.epoch = peerServer.cordoned, 7
			}
			reg := actor.Registry{key.Namespace: {Methods: map[string]actor.Method{"read": {ReadOnly: true, Handle: func(context.Context, *actor.Turn, *actor.Request) (*actor.Response, error) {
				panic("unexpected local dispatch")
			}}}}}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			r, err := New(ctx, dir, nil, reg, insecure.NewCredentials(), time.Hour, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			r.cordoned.Store(true)
			r.Jitter = func(time.Duration) time.Duration {
				t.Fatal("placement rejection used the transient retry path")
				return 0
			}
			req := &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "read"}
			switch operation {
			case "stream":
				stream, err := r.Stream(ctx, &actor.Frame{Namespace: key.Namespace, ActorId: key.ID}, nil)
				if err != nil {
					t.Fatal(err)
				}
				stream.Close()
			case "handoff":
				r.handoff(ctx, self, key)
				if peerServer.handedOff.Load() != 1 {
					t.Fatal("handoff did not reach the healthy successor")
				}
			case "all-saturated":
				if _, err := r.Invoke(ctx, req); !errors.Is(err, actor.ErrOverloaded) {
					t.Fatalf("Invoke = %v, want overload", err)
				}
				if _, err := r.Stream(ctx, &actor.Frame{Namespace: key.Namespace, ActorId: key.ID}, nil); !errors.Is(err, actor.ErrOverloaded) {
					t.Fatalf("Stream = %v, want overload", err)
				}
			default:
				if operation == "warm-owner" {
					r.rejected(dir.owner, "RequestNotDelivered", metadata.Pairs(cordonHeader, "1"))
				}
				if _, err := r.Invoke(ctx, req); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

type scriptedAcquire struct {
	actor.Publisher
	acquire func() error
}

func (p scriptedAcquire) Acquire(ctx context.Context, key actor.Key, path string, maxSchema uint32) (actor.Session, actor.Head, error) {
	if err := p.acquire(); err != nil {
		return nil, actor.Head{}, err
	}
	return p.Publisher.Acquire(ctx, key, path, maxSchema)
}

// Calls and streams share one retry loop but not one policy. The call side of
// the peer rules is in TestStoppedColdPeer, TestForwardingPolicy and
// TestProxyCommitAndWireLimits.
func TestCallAndStreamPoliciesAfterFailedColdPlacement(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	self, peer := durable.NodeID{2}, durable.NodeID{1}
	server := grpc.NewServer()
	defer server.Stop()
	pb.RegisterInternalActorServiceServer(server, &placementPeerServer{healthy: peer})
	go server.Serve(ln)
	rejected := errors.New("rejected")
	for _, tc := range []struct {
		name    string
		stream  bool
		first   durable.NodeID // the preferred cold placement
		address string         // of peer
		local   []error        // result of each attempt on self
		want    []string
		err     error
	}{
		{"call tries itself again", false, self, ln.Addr().String(), []error{actor.ErrMoved, nil}, []string{"self", "retry", "self"}, nil},
		{"stream skips itself", true, self, ln.Addr().String(), []error{actor.ErrMoved}, []string{"self", "retry"}, nil},
		// No heartbeat read, no Retryable check, and the later error is not hidden.
		{"stream leaves a lost peer", true, peer, "127.0.0.1:0", []error{rejected}, []string{"retry", "self"}, rejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var trace []string
			local := func() error {
				trace = append(trace, "self")
				if len(tc.local) == 0 {
					return errors.New("unexpected attempt on self")
				}
				err := tc.local[0]
				tc.local = tc.local[1:]
				return err
			}
			// Not Retryable: ErrMoved alone must allow the second attempt.
			reg := actor.Registry{"chat": {Methods: map[string]actor.Method{"read": {ReadOnly: true, Handle: func(context.Context, *actor.Turn, *actor.Request) (*actor.Response, error) {
				return &actor.Response{}, nil
			}}}}}
			m, err := actor.NewManager(reg, scriptedAcquire{actor.NewVolatile(16 << 20), local}, actor.Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			d := &staleDirectory{testDirectory: testDirectory{
				old:     durable.Peer{Node: peer, Address: tc.address, MaxSchema: 1},
				current: durable.Peer{Node: self, Address: "local", MaxSchema: 1},
			}}
			r, err := New(t.Context(), d, m, reg, insecure.NewCredentials(), time.Hour, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			r.Jitter = func(delay time.Duration) time.Duration {
				trace = append(trace, "retry")
				return -delay
			}
			key := actor.Key{Namespace: "chat", ID: "a"}
			for preferred(key, r.peers, 0, durable.NodeID{}).Node != tc.first {
				key.ID += "a"
			}
			if tc.stream {
				var stream actor.Endpoint
				stream, err = r.Stream(t.Context(), &actor.Frame{Namespace: key.Namespace, ActorId: key.ID}, func(uint64) (actor.Endpoint, error) { return nil, local() })
				if stream != nil {
					stream.Close()
				}
			} else {
				_, err = r.Invoke(t.Context(), &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "read"})
			}
			if !errors.Is(err, tc.err) || !slices.Equal(trace, tc.want) || d.observed != 0 {
				t.Fatalf("err = %v, attempts = %v, heartbeat reads = %d", err, trace, d.observed)
			}
		})
	}
}
