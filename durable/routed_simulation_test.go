package durable_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/cluster"
	"github.com/viethoangcr/go-durable-objects/internal/seal"
	"github.com/viethoangcr/go-durable-objects/internal/testutil/linearizability"
	pb "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestDistributedSimulation(t *testing.T) {
	seeds := uint64(50)
	if testing.Short() {
		seeds = 5
	}
	for seed := uint64(1); seed <= seeds; seed++ {
		t.Run(fmt.Sprintf("seed-%02d", seed), func(t *testing.T) {
			var attempts linearizability.Recorder
			synctest.Test(t, func(t *testing.T) {
				durable.Simulate(t, seed, &attempts, func(pubs []*durable.Publisher, rooms []durable.SimulationRoom, inject func(bool), pause func(int) func()) {
					recoverRooms(t, seed, &attempts, pubs, rooms, inject, pause)
				})
			})
			if err := linearizability.Check(attempts.Attempts()); err != nil {
				t.Fatal(err)
			}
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
	routers  map[string]*cluster.Router
	managers map[string]*actor.Manager
	pause    func(int) func() // stops a publisher's lease renewals

	mu                       sync.Mutex
	random                   *rand.Rand
	dropped, lost, delivered int
	faulty                   bool
	late                     sync.WaitGroup
}

func (n *network) duration(limit time.Duration) time.Duration {
	n.mu.Lock()
	defer n.mu.Unlock()
	return time.Duration(n.random.Int64N(int64(limit)))
}

// fault returns a percentile while faults are enabled, otherwise 100.
func (n *network) fault() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.faulty {
		return 100
	}
	return n.random.IntN(100)
}

func (l link) TriggerAlarm(ctx context.Context, req *pb.AlarmRequest, _ ...grpc.CallOption) (*actor.Response, error) {
	md, _ := metadata.FromOutgoingContext(ctx)
	return l.dest.TriggerAlarm(metadata.NewIncomingContext(ctx, md), req)
}

func (l link) NotifyAlarmShard(ctx context.Context, req *pb.AlarmShardNotice, _ ...grpc.CallOption) (*actor.Response, error) {
	return l.dest.NotifyAlarmShard(ctx, req)
}

func (n *network) borrow(peer durable.Peer) (pb.InternalActorServiceClient, func(), error) {
	return link{dest: n.routers[peer.Address], net: n}, func() {}, nil
}

// connected fills in what grpc.Peer reports once a call has a connection. Without
// it, the router takes a lost reply for a call that was never sent.
func connected(opts []grpc.CallOption) {
	for _, opt := range opts {
		if p, ok := opt.(grpc.PeerCallOption); ok {
			p.PeerAddr.Addr = &net.TCPAddr{}
		}
	}
}

func (l link) ForwardInvoke(ctx context.Context, req *actor.Request, opts ...grpc.CallOption) (*actor.Response, error) {
	connected(opts)
	n := l.net
	fault := n.fault()
	n.mu.Lock()
	drop := n.dropped == 0 || fault < 5
	if drop {
		n.dropped++
	}
	n.mu.Unlock()
	if drop {
		return nil, status.Error(codes.FailedPrecondition, "RequestNotDelivered")
	}
	md, _ := metadata.FromOutgoingContext(ctx)
	if fault < 10 {
		// The connection dies with the request still on its way.
		n.late.Go(func() {
			time.Sleep(n.duration(2 * time.Second))
			_, _ = l.dest.ForwardInvoke(metadata.NewIncomingContext(context.WithoutCancel(ctx), md), req)
		})
		return nil, status.Error(codes.Unavailable, "connection lost")
	}
	time.Sleep(n.duration(25) * time.Millisecond)
	res, err := l.dest.ForwardInvoke(metadata.NewIncomingContext(ctx, md), req)
	if err == nil {
		n.mu.Lock()
		defer n.mu.Unlock()
		n.delivered++
		if n.lost == 0 || fault < 15 {
			n.lost++
			return nil, status.Error(codes.Unavailable, "committed reply lost")
		}
	}
	return res, err
}

func recoverRooms(t *testing.T, seed uint64, attempts *linearizability.Recorder, pubs []*durable.Publisher, rooms []durable.SimulationRoom, inject func(bool), pause func(int) func()) {
	ctx := t.Context()
	net := network{routers: make(map[string]*cluster.Router), managers: make(map[string]*actor.Manager), pause: pause, random: rand.New(rand.NewPCG(seed, 17))}
	var turns atomic.Int32
	fired := make(chan actor.Key, 2*len(rooms))
	alarm := func(_ context.Context, info actor.AlarmInfo) (actor.AlarmTurn, error) {
		return func(ctx context.Context, t *actor.Turn) error {
			t.AfterCommit(func(context.Context) error { fired <- info.Key; return nil })
			_, err := t.SQL.ExecContext(ctx, "UPDATE ledger SET value=value||'awake'")
			return err
		}, nil
	}
	var scanners []func(context.Context)
	add := actor.Method{Retryable: true, Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
		turns.Add(1)
		var value string
		err := turn.SQL.QueryRowContext(ctx, "UPDATE ledger SET value=value||'healed' RETURNING value").Scan(&value)
		return &actor.Response{Payload: []byte(value)}, err
	}}
	get := actor.Method{ReadOnly: true, Retryable: true, Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
		var value string
		err := turn.SQL.QueryRowContext(ctx, "SELECT value FROM ledger").Scan(&value)
		return &actor.Response{Payload: []byte(value)}, err
	}}
	for _, p := range pubs {
		migrations := []string{"CREATE TABLE ledger(value TEXT); INSERT INTO ledger VALUES('')", "CREATE INDEX by_value ON ledger(value)"}
		reg := actor.Registry{"sim": {Alarm: alarm, Migrations: migrations[:p.Self().MaxSchema], Methods: map[string]actor.Method{"add": add, "get": get}}}
		if err := p.CheckSchemas(ctx, durable.RegistrySchemas(reg)); err != nil {
			t.Fatal(err)
		}
		m, err := actor.NewManager(reg, p, actor.Options{
			Dir:   t.TempDir(),
			Cache: actor.CacheOptions{IdleDBClose: time.Hour},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		r, err := cluster.New(ctx, p.Cluster(seal.Token{}), m, reg, insecure.NewCredentials(), 15*time.Second, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		r.Borrow = net.borrow
		r.Jitter = net.duration
		net.routers[p.Self().Address] = r
		net.managers[p.Self().Address] = m
		scanners = append(scanners, func(ctx context.Context) { p.Cluster(seal.Token{}).RunAlarms(ctx, m, reg, r) })
	}
	for _, room := range rooms {
		req := &actor.Request{Namespace: room.Key.Namespace, ActorId: room.Key.ID, Method: "add", IdempotencyKey: "heal"}
		// Enter via v1; v2 state requires a discovered, reachable successor.
		caller := net.routers[pubs[0].Self().Address]
		deadline := time.Now().Add(70 * time.Second)
		for {
			resp, err := invoke(ctx, attempts, "recovery", caller, req)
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
		id, epoch, schema, err := pubs[0].Cluster(seal.Token{}).Owner(ctx, room.Key)
		if err != nil || epoch <= room.Epoch {
			t.Fatalf("no takeover for %v: %d %v", room.Key, epoch, err)
		}
		peers, err := pubs[0].Cluster(seal.Token{}).Discover(ctx, nil)
		if err != nil || peers[id].Address == "" || peers[id].MaxSchema < schema {
			t.Fatalf("invalid owner %s: %v", id, err)
		}
	}
	if turns.Load() != int32(len(rooms)) || net.dropped == 0 || net.lost == 0 || net.delivered < 2 {
		t.Fatalf("turns=%d dropped=%d lost=%d delivered=%d", turns.Load(), net.dropped, net.lost, net.delivered)
	}
	// Alarms mutate the ledger without a client to acknowledge them.
	for _, room := range rooms {
		attempts.Call("alarm", room.Key.ID, "alarm")
	}
	run, stop := context.WithCancel(ctx)
	var group sync.WaitGroup
	for _, scan := range scanners {
		group.Go(func() { scan(run) })
	}
	time.Sleep(75 * time.Second)
	stop()
	group.Wait()
	close(fired)
	seen := map[actor.Key]int{}
	for key := range fired {
		seen[key]++
	}
	for _, room := range rooms {
		if seen[room.Key] != 1 {
			t.Fatalf("alarm recovery: %v", seen)
		}
	}

	// Exercise the cold preview of a brand-new actor before concurrent
	// writes transition it from EmptyOwned to batch 1 under faults.
	fresh := durable.SimulationRoom{Key: actor.Key{Namespace: "sim", ID: "fresh"}}
	caller := net.routers[pubs[0].Self().Address]
	resp, err := invoke(ctx, attempts, "fresh-cold", caller, &actor.Request{
		Namespace: fresh.Key.Namespace, ActorId: fresh.Key.ID, Method: "get",
	})
	if err != nil || len(resp.GetPayload()) != 0 {
		t.Fatalf("fresh cold read: payload=%q err=%v", resp.GetPayload(), err)
	}
	if head, err := durable.SimulationHead(ctx, pubs[0], fresh.Key); err != nil || !head.Pos.IsZero() {
		t.Fatalf("fresh read committed a batch: head=%+v err=%v", head, err)
	}

	overlap(t, seed, attempts, &net, pubs, []durable.SimulationRoom{rooms[0], rooms[1], fresh}, inject)
}

// invoke records one attempt by client. Attempts with the same idempotency key
// belong to one mutation.
func invoke(ctx context.Context, attempts *linearizability.Recorder, client string, router *cluster.Router, req *actor.Request) (*actor.Response, error) {
	returned := attempts.Call(client, req.ActorId, req.IdempotencyKey)
	res, err := router.Invoke(ctx, req)
	returned(durable.Entries(string(res.GetPayload())), linearizability.ErrorOutcome(err))
	return res, err
}

// overlap runs concurrent readers and writers through every router while the
// store and the wire lose requests and replies and one actor's owner dies. On odd
// seeds the owner instead stops renewing its lease but keeps running.
func overlap(t *testing.T, seed uint64, attempts *linearizability.Recorder, net *network, pubs []*durable.Publisher, rooms []durable.SimulationRoom, inject func(bool)) {
	ctx := t.Context()
	owner, epoch, _, err := pubs[0].Cluster(seal.Token{}).Owner(ctx, rooms[0].Key)
	if err != nil {
		t.Fatal(err)
	}
	// Retry with the same key until success. An impatient client may give up and
	// leave its last outcome ambiguous.
	request := func(client string, random *rand.Rand, room durable.SimulationRoom, key string, patient bool) {
		req := &actor.Request{Namespace: room.Key.Namespace, ActorId: room.Key.ID, Method: "get", IdempotencyKey: key}
		if key != "" {
			req.Method = "add"
		}
		for deadline := time.Now().Add(2 * time.Minute); ; {
			router := net.routers[pubs[random.IntN(len(pubs))].Self().Address]
			call, cancel := context.WithTimeout(ctx, time.Duration(1+random.IntN(10000))*time.Millisecond)
			_, err := invoke(call, attempts, client, router, req)
			cancel()
			if err == nil || !patient && random.IntN(8) == 0 {
				return
			}
			if time.Now().After(deadline) {
				t.Errorf("%s: %v did not recover: %v", client, room.Key, err)
				return
			}
			time.Sleep(time.Duration(random.IntN(1000)) * time.Millisecond)
		}
	}
	inject(true)
	net.faulty = true
	var inFlight, overlapping atomic.Int32
	var clients sync.WaitGroup
	for i := range uint64(6) {
		clients.Go(func() {
			client, random := fmt.Sprint("client-", i), rand.New(rand.NewPCG(seed, 100+i))
			for n := range 12 {
				key := ""
				if random.IntN(2) == 0 {
					key = fmt.Sprint(client, "-", n)
				}
				if inFlight.Add(1) > 1 {
					overlapping.Add(1)
				}
				request(client, random, rooms[random.IntN(len(rooms))], key, false)
				inFlight.Add(-1)
				time.Sleep(time.Duration(random.IntN(100)) * time.Millisecond)
			}
		})
	}
	time.Sleep(300 * time.Millisecond)
	var paused *durable.Publisher
	for i, p := range pubs {
		if p.Self().Node != owner {
			continue
		}
		if seed%2 == 0 {
			p.Close()
			continue
		}
		defer net.pause(i)()
		paused = p
	}
	clients.Wait()
	net.late.Wait()
	net.faulty = false
	inject(false)
	if paused != nil {
		// The clients may finish while the paused owner still holds its lease.
		time.Sleep(time.Until(paused.LeaseDeadline()) + time.Second)
	}
	final := rand.New(rand.NewPCG(seed, 200))
	for _, room := range rooms {
		request("final", final, room, "", true)
	}
	for _, p := range pubs {
		if p.Self().Node == owner {
			continue
		}
		if _, after, _, err := p.Cluster(seal.Token{}).Owner(ctx, rooms[0].Key); err != nil || after <= epoch {
			t.Fatalf("no takeover during concurrent traffic: epoch %d after %d: %v", after, epoch, err)
		}
	}
	if paused != nil {
		request("successor", final, rooms[0], "after-takeover", true)
		if id, _, _, err := paused.Cluster(seal.Token{}).Owner(ctx, rooms[0].Key); err != nil || id == owner {
			t.Fatalf("paused owner was not displaced: %v", err)
		}
		// Bypass the router, which would forward the read: the old owner must
		// refuse it, even with its copy still open.
		res, err := net.managers[paused.Self().Address].Invoke(ctx, &actor.Request{Namespace: rooms[0].Key.Namespace, ActorId: rooms[0].Key.ID, Method: "get"})
		if err == nil {
			t.Fatalf("displaced owner served a read: %q", res.GetPayload())
		}
	}
	if overlapping.Load() == 0 {
		t.Fatal("clients never overlapped")
	}
}
