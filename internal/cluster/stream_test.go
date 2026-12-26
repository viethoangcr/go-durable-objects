package cluster

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	pb "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// Echo the transport observed by the receiving server, not a client pool index.
type socketPeer struct {
	pb.UnimplementedInternalActorServiceServer
}

func (socketPeer) ForwardInvoke(ctx context.Context, _ *actor.Request) (*actor.Response, error) {
	p, _ := peer.FromContext(ctx)
	return &actor.Response{Payload: []byte(p.Addr.String())}, nil
}

func (socketPeer) ForwardStream(s pb.InternalActorService_ForwardStreamServer) error {
	p, _ := peer.FromContext(s.Context())
	for {
		if _, err := s.Recv(); err != nil {
			return err
		}
		if err := s.Send(&actor.Frame{Type: "subscribed", Payload: []byte(p.Addr.String())}); err != nil {
			return err
		}
	}
}

func TestShardedLiveStreams(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	defer server.Stop()
	pb.RegisterInternalActorServiceServer(server, socketPeer{})
	go server.Serve(l)
	p := durable.Peer{Node: store.ID{1}, Address: l.Addr().String(), MaxSchema: 2}
	r, err := New(ctx, testDirectory{current: p}, nil, nil, insecure.NewCredentials(), time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	open := func(id int) (actor.Endpoint, string) {
		t.Helper()
		first := &actor.Frame{Namespace: "chat", ActorId: fmt.Sprintf("room-%d", id), Type: "subscribe"}
		s, err := r.Stream(ctx, first, nil)
		if err != nil {
			t.Fatal(err)
		}
		f, err := s.Recv()
		if err != nil {
			t.Fatal(err)
		}
		return s, string(f.Payload)
	}
	counts := map[string]int{}
	var live []actor.Endpoint
	for i := range 8 {
		s, addr := open(i)
		live = append(live, s)
		second, again := open(i)
		second.Close()
		if again != addr {
			t.Fatal("actor changed shard", addr, again)
		}
		counts[addr]++
	}
	if len(counts) != 4 {
		t.Fatal(counts)
	}
	for _, count := range counts {
		if count != 2 {
			t.Fatal(counts)
		}
	}
	ctrl, err := r.forward(ctx, &actor.Request{}, route{peer: p})
	if err != nil || counts[string(ctrl.GetPayload())] != 0 {
		t.Fatal("control shared a stream connection", ctrl, err)
	}
	r.mu.Lock()
	old, control := r.streams[p.Node], r.conns[p.Node]
	idle := r.detachMissingLocked(nil)
	r.mu.Unlock()
	closeIdle(idle)
	if control.GetState() != connectivity.Shutdown {
		t.Fatal("idle control leaked")
	}
	replacement, addr := open(0)
	if counts[addr] != 0 {
		t.Fatal("detached connection reused")
	}
	for i, s := range live {
		if err := s.Send(&actor.Frame{Type: "ping"}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Recv(); err != nil {
			t.Fatal("detached active stream interrupted", i, err)
		}
		s.Close()
	}
	for _, c := range old.shards {
		if c.GetState() != connectivity.Shutdown {
			t.Fatal("detached shard leaked")
		}
	}
	r.Close()
	if r.streamPeers != 1 {
		t.Fatal("detached budget", r.streamPeers)
	}
	replacement.Close()
	if r.streamPeers != 0 {
		t.Fatal("replacement leaked")
	}
	if _, _, err := r.borrowPeer(p, 0); !errors.Is(err, actor.ErrMoved) {
		t.Fatal("borrow after close", err)
	}
}

func TestStreamPoolBoundsDetachedConnections(t *testing.T) {
	d := testDirectory{current: durable.Peer{Node: store.ID{1}, Address: "127.0.0.1:7000"}}
	r, err := New(t.Context(), d, nil, nil, insecure.NewCredentials(), time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	for range maxStreamPeers {
		_, release, err := r.borrowPeer(d.current, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		r.mu.Lock()
		idle := r.detachMissingLocked(nil)
		r.mu.Unlock()
		if len(idle) != 0 {
			t.Fatal("closed an active stream connection")
		}
	}
	if _, _, err := r.borrowPeer(d.current, 0); !errors.Is(err, actor.ErrOverloaded) {
		t.Fatalf("detached streams escaped the bound: %v", err)
	}
	_, release, err := r.Borrow(d.current)
	if err != nil {
		t.Fatal(err)
	}
	release()
}

func TestReusedStreamAddressAndProxyDrain(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	listen := func() net.Listener {
		t.Helper()
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { l.Close() })
		return l
	}
	reg := actor.Registry{"chat": {Streams: &actor.StreamConfig{}}}
	newManager := func() *actor.Manager {
		m, err := actor.NewManager(reg, epochPublisher{actor.NewVolatile(4 << 20)}, actor.Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(m.Close)
		return m
	}
	peers := listen()
	d := testDirectory{
		old:     durable.Peer{Node: store.ID{1}, Address: peers.Addr().String(), MaxSchema: 2},
		current: durable.Peer{Node: store.ID{2}, Address: peers.Addr().String(), MaxSchema: 2},
	}
	key := actor.Key{Namespace: "chat", ID: "room"}
	owner, proxy := newManager(), newManager()
	if err := owner.Warm(ctx, key); err != nil {
		t.Fatal(err)
	}
	newRouter := func(dir directory, m *actor.Manager) *Router {
		r, err := New(ctx, dir, m, reg, insecure.NewCredentials(), time.Minute, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(r.Close)
		return r
	}
	target := newRouter(localDirectory{d}, owner)
	server := target.Server()
	defer server.Stop()
	go server.Serve(peers)
	r := newRouter(d, proxy)
	first := &actor.Frame{Namespace: key.Namespace, ActorId: key.ID, Type: "subscribe"}
	peer, release, err := r.borrowPeer(d.current, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	for _, tc := range []struct {
		node                store.ID
		epoch, hops, reason string
	}{
		{d.old.Node, "7", "1", "WrongNode"},
		{d.current.Node, "7", "1", "ActorMoved"},
		{d.current.Node, "8", "3", "InvalidHops"},
	} {
		call := metadata.NewOutgoingContext(ctx, metadata.Pairs(nodeHeader, tc.node.String(), epochHeader, tc.epoch, hopsHeader, tc.hops))
		s, err := peer.ForwardStream(call)
		if err != nil {
			t.Fatal(err)
		}
		_ = s.Send(first)
		if _, err = s.Recv(); status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != tc.reason {
			t.Fatalf("want %s: %v", tc.reason, err)
		}
		if len(owner.GetStreams(key, "")) != 0 {
			t.Fatal("stale call registered")
		}
	}
	connect := func(api actor.Server) pb.ActorService_StreamClient {
		t.Helper()
		l := listen()
		s := api.GRPC()
		t.Cleanup(s.Stop)
		go s.Serve(l)
		conn, err := grpc.NewClient(l.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		forged := metadata.NewOutgoingContext(ctx, metadata.Pairs(nodeHeader, "bad", epochHeader, "99", hopsHeader, "3"))
		stream, err := pb.NewActorServiceClient(conn).Stream(forged)
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(first); err != nil {
			t.Fatal(err)
		}
		if f, err := stream.Recv(); err != nil || f.Type != "subscribed" {
			t.Fatalf("subscribe: %v %v", f, err)
		}
		return stream
	}
	direct := connect(actor.Server{Manager: owner})
	r.mu.Lock()
	r.routes[key] = route{d.old, 7, time.Now()}
	r.mu.Unlock()
	remote := connect(actor.Server{Manager: proxy, RouteStream: r.Stream})
	r.mu.Lock()
	retired := r.wrong[d.old.Node] && r.streams[d.old.Node] == nil && r.streams[d.current.Node] != nil
	r.mu.Unlock()
	if !retired || len(owner.GetStreams(key, "")) != 2 || len(proxy.GetStreams(key, "")) != 0 {
		t.Fatal("stale boot not retired or wrong endpoint")
	}
	if err := remote.Send(&actor.Frame{Type: "ephemeral.broadcast", Payload: []byte("typing")}); err != nil {
		t.Fatal(err)
	}
	for _, client := range []pb.ActorService_StreamClient{direct, remote} {
		if f, err := client.Recv(); err != nil || string(f.Payload) != "typing" || f.Seq != 0 {
			t.Fatalf("live: %v %v", f, err)
		}
	}
	proxy.DrainStreams(ctx, 0)
	if _, err := remote.Recv(); status.Code(err) != codes.Unavailable {
		t.Fatal(err)
	}
	if err := direct.Send(&actor.Frame{Type: "ping"}); err != nil {
		t.Fatal(err)
	}
	if f, err := direct.Recv(); err != nil || f.Type != "pong" {
		t.Fatalf("proxy drain interrupted owner: %v %v", f, err)
	}
}
