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
	"github.com/viethoangcr/go-durable-objects/internal/store"
	pb "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type testDirectory struct {
	directory
	old, current durable.Peer
}

func (d testDirectory) Self() durable.Peer { return durable.Peer{Node: store.ID{3}} }
func (d testDirectory) Ready() bool        { return true }
func (d testDirectory) Discover(context.Context, map[store.ID]durable.Peer) (map[store.ID]durable.Peer, error) {
	return map[store.ID]durable.Peer{d.old.Node: d.old, d.current.Node: d.current}, nil
}
func (d testDirectory) Owner(context.Context, actor.Key) (store.ID, uint64, uint32, error) {
	return d.current.Node, 8, 2, nil
}
func (d testDirectory) Observe(_ context.Context, id store.ID) (durable.Peer, bool, error) {
	if id != d.current.Node {
		return durable.Peer{}, false, errors.New("wrong refresh")
	}
	return d.current, false, nil
}

type endpoint struct {
	pb.UnimplementedInternalActorServiceServer
	first error
	calls atomic.Int32
}

func (e *endpoint) ForwardInvoke(ctx context.Context, req *actor.Request) (*actor.Response, error) {
	if e.calls.Add(1) == 1 && e.first != nil {
		return nil, e.first
	}
	md, _ := metadata.FromIncomingContext(ctx)
	if !slices.Equal(md.Get(nodeHeader), []string{(store.ID{2}).String()}) || !slices.Equal(md.Get(epochHeader), []string{"8"}) || req.IdempotencyKey != "once" {
		return nil, status.Error(codes.InvalidArgument, "untrusted metadata or altered request")
	}
	return &actor.Response{Payload: []byte("ok")}, nil
}

func TestForwardingPolicy(t *testing.T) {
	for _, tc := range []struct {
		name      string
		first     error
		retryable bool
		want      error
		calls     int32
	}{
		{"overload", status.Error(codes.ResourceExhausted, "Overloaded"), true, actor.ErrOverloaded, 1},
		{"ambiguous", status.Error(codes.Unavailable, "lost reply"), false, actor.ErrUnavailable, 1},
		{"replay", status.Error(codes.Unavailable, "lost reply"), true, nil, 2},
		{"reused IP", status.Error(codes.FailedPrecondition, "WrongNode"), false, nil, 2},
		{"epoch changed", status.Error(codes.FailedPrecondition, "ActorMoved"), false, nil, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			s := grpc.NewServer()
			defer s.Stop()
			end := &endpoint{first: tc.first}
			pb.RegisterInternalActorServiceServer(s, end)
			go s.Serve(l)
			d := testDirectory{old: durable.Peer{Node: store.ID{1}, Address: l.Addr().String(), MaxSchema: 1}, current: durable.Peer{Node: store.ID{2}, Address: l.Addr().String(), MaxSchema: 2}}
			reg := actor.Registry{"counter": {Methods: map[string]actor.Method{"add": {Retryable: tc.retryable, Handle: func(context.Context, *actor.Turn, *actor.Request) (*actor.Response, error) { panic("local dispatch") }}}}}
			r, err := New(t.Context(), d, nil, reg, insecure.NewCredentials(), time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			key := actor.Key{Namespace: "counter", ID: "a"}
			r.routes[key] = route{d.old, 7, time.Now()}
			ctx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs(nodeHeader, "forged", epochHeader, "9"))
			got, err := r.Invoke(ctx, &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "add", IdempotencyKey: "once"})
			if !errors.Is(err, tc.want) || end.calls.Load() != tc.calls || err == nil && string(got.Payload) != "ok" {
				t.Fatalf("response %v, err %v, calls %d", got, err, end.calls.Load())
			}
			if tc.name == "reused IP" && (r.conns[d.old.Node] != nil || r.conns[d.current.Node] == nil) {
				t.Fatal("retired wrong connection")
			}
		})
	}
}

func TestPlacement(t *testing.T) {
	peers := map[store.ID]durable.Peer{}
	for i := byte(1); i <= 4; i++ {
		id := store.ID{i}
		peers[id] = durable.Peer{Node: id, Address: "peer", MaxSchema: uint32(i), Binary: string('a' + i), Draining: i == 4}
	}
	keys := make(map[store.ID]bool)
	for i := range 100 {
		key := actor.Key{Namespace: "test", ID: string(rune(i))}
		p := preferred(key, peers, 2, store.ID{})
		if p != preferred(key, peers, 2, store.ID{}) || p.MaxSchema < 2 || p.Draining {
			t.Fatal(p)
		}
		keys[p.Node] = true
		if preferred(key, peers, 1, store.ID{1}).Node != (store.ID{3}) {
			t.Fatal("did not prefer newer successor")
		}
	}
	if len(keys) != 2 || preferred(actor.Key{}, peers, 4, store.ID{}).Address != "" {
		t.Fatal("placement did not respect capacity", keys)
	}
}
