package durable_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/cluster"
	pb "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestDistributedSimulation(t *testing.T) {
	for seed := uint64(1); seed <= 50; seed++ {
		t.Run(fmt.Sprintf("seed-%02d", seed), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				durable.Simulate(t, seed, func(pubs []*durable.Publisher, rooms []durable.SimulationRoom) {
					recoverRooms(t, seed, pubs, rooms)
				})
			})
		})
	}
}

// Replace only the wire. Both sides run the production RPC metadata,
// admission, routing, retry and actor code on the simulation clock.
type link struct {
	pb.InternalActorServiceClient
	dest *cluster.Router
	net  *network
}
type network struct {
	routers                  map[string]*cluster.Router
	random                   *rand.Rand
	dropped, lost, delivered int
}

func (n *network) borrow(peer durable.Peer) (pb.InternalActorServiceClient, func(), error) {
	return link{dest: n.routers[peer.Address], net: n}, func() {}, nil
}

func (l link) ForwardInvoke(ctx context.Context, req *actor.Request, _ ...grpc.CallOption) (*actor.Response, error) {
	n := l.net
	if n.dropped == 0 {
		n.dropped++
		return nil, status.Error(codes.FailedPrecondition, "RequestNotDelivered")
	}
	time.Sleep(time.Duration(n.random.IntN(25)) * time.Millisecond)
	md, _ := metadata.FromOutgoingContext(ctx)
	res, err := l.dest.ForwardInvoke(metadata.NewIncomingContext(ctx, md), req)
	if err == nil {
		n.delivered++
		if n.lost == 0 {
			n.lost++
			return nil, status.Error(codes.Unavailable, "committed reply lost")
		}
	}
	return res, err
}

func recoverRooms(t *testing.T, seed uint64, pubs []*durable.Publisher, rooms []durable.SimulationRoom) {
	ctx := t.Context()
	net := network{routers: make(map[string]*cluster.Router), random: rand.New(rand.NewPCG(seed, 17))}
	var turns atomic.Int32
	add := actor.Method{Retryable: true, Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
		turns.Add(1)
		var value string
		err := turn.SQL.QueryRowContext(ctx, "UPDATE ledger SET value=value||'healed' RETURNING value").Scan(&value)
		return &actor.Response{Payload: []byte(value)}, err
	}}
	for _, p := range pubs {
		migrations := []string{"CREATE TABLE ledger(value TEXT); INSERT INTO ledger VALUES('')", "CREATE INDEX by_value ON ledger(value)"}
		reg := actor.Registry{"sim": {Migrations: migrations[:p.Self().MaxSchema], Methods: map[string]actor.Method{"add": add}}}
		m, err := actor.NewManager(reg, p, actor.Options{Dir: t.TempDir(), IdleDBClose: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		r, err := cluster.New(ctx, p, m, reg, insecure.NewCredentials(), 15*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		r.Borrow = net.borrow
		r.Jitter = func(d time.Duration) time.Duration { return time.Duration(net.random.Int64N(int64(d))) }
		net.routers[p.Self().Address] = r
	}
	for _, room := range rooms {
		req := &actor.Request{Namespace: room.Key.Namespace, ActorId: room.Key.ID, Method: "add", IdempotencyKey: "heal"}
		// Enter via v1; v2 state requires a discovered, reachable successor.
		caller := net.routers[pubs[0].Self().Address]
		deadline := time.Now().Add(70 * time.Second)
		for {
			resp, err := caller.Invoke(ctx, req)
			if err == nil {
				if string(resp.Payload) != room.History+"healed" {
					t.Fatalf("%v history: %q after %q", room.Key, resp.Payload, room.History)
				}
				break
			}
			if !errors.Is(err, actor.ErrUnavailable) || time.Now().After(deadline) {
				t.Fatalf("recovery failed for %v: %v", room.Key, err)
			}
			time.Sleep(time.Second)
		}
		id, epoch, schema, err := pubs[0].Owner(ctx, room.Key)
		if err != nil || epoch <= room.Epoch {
			t.Fatalf("no takeover for %v: %d %v", room.Key, epoch, err)
		}
		peers, err := pubs[0].Discover(ctx, nil)
		if err != nil || peers[id].Address == "" || peers[id].MaxSchema < schema {
			t.Fatalf("invalid owner %s: %v", id, err)
		}
	}
	if turns.Load() != int32(len(rooms)) || net.dropped == 0 || net.lost == 0 || net.delivered < 2 {
		t.Fatalf("turns=%d dropped=%d lost=%d delivered=%d", turns.Load(), net.dropped, net.lost, net.delivered)
	}
}
