package durable_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/cluster"
	"github.com/viethoangcr/go-durable-objects/internal/seal"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
	"google.golang.org/grpc/credentials/insecure"
)

// alarmWire is one node's connection to the bucket. It counts the requests for alarms.
type alarmWire struct {
	*storetest.Memory
	lists, actorReads *atomic.Int64
	hints             *atomic.Int64 // that the lists returned
	cut               atomic.Bool
	failed            sync.Map    // lists that were read
	failLists         atomic.Bool // the first read of each fails
}

var errCut = errors.New("the node is gone")

func (w *alarmWire) Walk(ctx context.Context, prefix string, visit func(store.ObjectMeta) error) error {
	if w.cut.Load() {
		return errCut
	}
	if strings.HasPrefix(prefix, "meta/alarms/") || strings.HasPrefix(prefix, "meta/do/") {
		w.lists.Add(1)
		if _, again := w.failed.LoadOrStore(prefix, true); !again && w.failLists.Load() {
			return errors.New("the store is busy")
		}
	}
	return w.Memory.Walk(ctx, prefix, func(item store.ObjectMeta) error {
		if strings.HasPrefix(prefix, "meta/alarms/") {
			w.hints.Add(1)
		}
		return visit(item)
	})
}

func (w *alarmWire) List(ctx context.Context, prefix string) ([]store.ObjectMeta, error) {
	if w.cut.Load() {
		return nil, errCut
	}
	return w.Memory.List(ctx, prefix)
}

func (w *alarmWire) Get(ctx context.Context, key string) ([]byte, string, error) {
	if w.cut.Load() {
		return nil, "", errCut
	}
	if strings.HasPrefix(key, "meta/do/") {
		w.actorReads.Add(1)
	}
	return w.Memory.Get(ctx, key)
}

func (w *alarmWire) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	if w.cut.Load() {
		return "", false, errCut
	}
	return w.Memory.PutIfAbsent(ctx, key, body)
}

func (w *alarmWire) PutIfMatch(ctx context.Context, key string, body []byte, version string) (string, bool, error) {
	if w.cut.Load() {
		return "", false, errCut
	}
	return w.Memory.PutIfMatch(ctx, key, body, version)
}

func (w *alarmWire) DeleteImmutable(ctx context.Context, key string) error {
	if w.cut.Load() {
		return errCut
	}
	return w.Memory.DeleteImmutable(ctx, key)
}

// alarmFleet is a cluster whose actors only set alarms. It notes how late each one is.
type alarmFleet struct {
	t                 *testing.T
	bucket            *storetest.Memory
	lists, actorReads atomic.Int64
	hints             atomic.Int64
	net               *hpaNetwork
	nodes             []*alarmNode

	mu   sync.Mutex
	due  map[string]time.Time
	late map[string][]time.Duration
}

type alarmNode struct {
	*hpaPod
	wire   *alarmWire
	cancel context.CancelFunc
	done   chan struct{}
}

const alarmTTL = 20 * time.Second

func newAlarmFleet(t *testing.T, nodes int) *alarmFleet {
	f := &alarmFleet{
		t: t, bucket: storetest.New(time.Now), net: &hpaNetwork{pods: make(map[string]*hpaPod)},
		due: make(map[string]time.Time), late: make(map[string][]time.Duration),
	}
	for range nodes {
		f.boot()
	}
	return f
}

func (f *alarmFleet) close() {
	for _, n := range f.nodes {
		n.close()
	}
}

func (f *alarmFleet) registry() actor.Registry {
	return actor.Registry{"a": {
		Migrations: []string{"CREATE TABLE t(n)"},
		Methods: map[string]actor.Method{"set": {Handle: func(ctx context.Context, turn *actor.Turn, r *actor.Request) (*actor.Response, error) {
			f.mu.Lock()
			at := f.due[r.ActorId]
			f.mu.Unlock()
			return nil, turn.SetAlarm(ctx, at)
		}}},
		Alarm: func(_ context.Context, info actor.AlarmInfo) (actor.AlarmTurn, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.late[info.Key.ID] = append(f.late[info.Key.ID], time.Since(info.At))
			return nil, nil
		},
	}}
}

func (f *alarmFleet) boot() *alarmNode {
	return f.bootPeer(durable.Peer{MaxSchema: 1})
}

func (f *alarmFleet) bootPeer(peer durable.Peer) *alarmNode {
	f.t.Helper()
	ctx, reg := f.t.Context(), f.registry()
	wire := &alarmWire{Memory: f.bucket, lists: &f.lists, actorReads: &f.actorReads, hints: &f.hints}
	name := fmt.Sprintf("node-%d", len(f.nodes))
	peer.Address = name
	pub, err := durable.StartTestPeer(ctx, wire, wire, "v1/", alarmTTL, peer)
	if err != nil {
		f.t.Fatal(err)
	}
	mgr, err := actor.NewManager(reg, pub, actor.Options{Dir: f.t.TempDir(), GroupWindow: -1})
	if err != nil {
		f.t.Fatal(err)
	}
	router, err := cluster.New(ctx, pub.Cluster(seal.Token{}), mgr, reg, insecure.NewCredentials(), alarmTTL, nil)
	if err != nil {
		f.t.Fatal(err)
	}
	router.Borrow = f.net.borrow
	killCtx, kill := context.WithCancel(context.Background())
	n := &alarmNode{
		hpaPod: &hpaPod{name: name, addr: name, pub: pub, mgr: mgr, router: router, killCtx: killCtx, killCancel: kill},
		wire:   wire, done: make(chan struct{}),
	}
	f.net.register(n.hpaPod)
	f.nodes = append(f.nodes, n)
	run, cancel := context.WithCancel(ctx)
	n.cancel = cancel
	go func() {
		defer close(n.done)
		pub.Cluster(seal.Token{}).RunAlarms(run, mgr, reg, router)
	}()
	return n
}

// stop shuts the node down in the order of godo.App. The handoff of its actors takes longer
// than an alarm may be late.
func (n *alarmNode) stop(t *testing.T) {
	n.cancel()
	<-n.done
	if err := n.router.Drain(t.Context()); err != nil {
		t.Error(err)
	}
	time.Sleep(alarmTTL)
	if err := n.pub.Cluster(seal.Token{}).AnnounceDrain(t.Context(), true); err != nil {
		t.Error(err)
	}
	n.close()
}

// crash loses the node's memory and connections at once.
func (n *alarmNode) crash() {
	n.wire.cut.Store(true)
	n.cancel()
	n.close()
}

func (n *alarmNode) close() {
	n.cancel()
	n.markDeadAndWait()
	<-n.done
	n.router.Close()
	n.pub.Close()
	n.mgr.Close()
}

// set makes count actors on node n set alarms that are due after at least from.
func (f *alarmFleet) set(random *rand.Rand, n *alarmNode, count int, from, spread time.Duration) {
	f.t.Helper()
	for range count {
		f.mu.Lock()
		id := fmt.Sprint("actor-", len(f.due))
		// Alarms have a resolution of one millisecond.
		f.due[id] = time.Now().Add(from + time.Duration(random.Int64N(int64(spread)))).Truncate(time.Millisecond)
		f.mu.Unlock()
		if _, err := n.mgr.Invoke(f.t.Context(), &actor.Request{Namespace: "a", ActorId: id, Method: "set", IdempotencyKey: "k"}); err != nil {
			f.t.Fatal(err)
		}
		if random.IntN(2) == 0 {
			n.mgr.Evict(actor.Key{Namespace: "a", ID: id})
		}
	}
}

// Alarms are on time as long as the nodes run. After a node is lost, they are only late
// by the time that its peers need to take over, even if only that node had timers.
func TestAlarmDelivery(t *testing.T) {
	// See "Lease timing" in lease.go. A delivery that came too early is tried again
	// after 5 s.
	const notice, retry = alarmTTL / 6, 5 * time.Second
	const takeover = alarmTTL/4 + notice + alarmTTL + retry
	for _, tc := range []struct {
		name  string
		event func(*testing.T, *alarmFleet)
		limit time.Duration
	}{
		{"steady", func(*testing.T, *alarmFleet) {}, 0},
		{"join", func(_ *testing.T, f *alarmFleet) { f.boot() }, 0},
		{"failed lists", func(_ *testing.T, f *alarmFleet) {
			for _, n := range f.nodes {
				n.wire.failed.Clear()
				n.wire.failLists.Store(true)
			}
		}, 0},
		{"stop", func(t *testing.T, f *alarmFleet) { f.nodes[1].stop(t) }, notice + retry},
		{"crash", func(_ *testing.T, f *alarmFleet) { f.nodes[1].crash() }, takeover},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				defer durable.IsolateTestZstd()()
				f := newAlarmFleet(t, 3)
				defer f.close()
				random := rand.New(rand.NewPCG(1, 2))
				time.Sleep(time.Minute)
				for _, n := range f.nodes {
					f.set(random, n, 20, 0, 40*time.Minute)
				}
				time.Sleep(10 * time.Minute)
				// No list read has seen these yet.
				for _, n := range f.nodes {
					f.set(random, n, 20, 6*time.Second, 2*time.Minute)
				}
				time.Sleep(5 * time.Second)
				tc.event(t, f)
				time.Sleep(time.Hour)

				f.mu.Lock()
				defer f.mu.Unlock()
				var worst time.Duration
				for id, at := range f.due {
					late := f.late[id]
					if len(late) != 1 {
						t.Errorf("%s, due at %v, ran %d times", id, at, len(late))
						continue
					}
					worst = max(worst, late[0])
				}
				t.Logf("%d alarms, at most %v late", len(f.due), worst)
				if worst > tc.limit {
					t.Errorf("an alarm was %v late, want at most %v", worst, tc.limit)
				}
				if err := f.bucket.Walk(t.Context(), "meta/alarms/", func(item store.ObjectMeta) error {
					return errors.New("left behind: " + item.Key)
				}); err != nil {
					t.Error(err)
				}
			})
		})
	}
}

// Without alarms to deliver, a multi-node cluster adapts to a 59m30s scan interval
// (~384-400 LIST/day across 16 shards, down ~91% from 4,608), however many actors exist.
func TestAlarmCostOfQuietDay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		defer durable.IsolateTestZstd()()
		f := newAlarmFleet(t, 2)
		defer f.close()
		f.set(rand.New(rand.NewPCG(1, 2)), f.nodes[0], 20, 48*time.Hour, time.Hour)
		time.Sleep(time.Minute + time.Second) // past the reads that the boots caused
		lists, reads, hints := f.lists.Load(), f.actorReads.Load(), f.hints.Load()
		time.Sleep(24 * time.Hour)
		lists, reads = f.lists.Load()-lists, f.actorReads.Load()-reads
		t.Logf("%d LIST, %d reads of actors", lists, reads)
		if hints = f.hints.Load() - hints; hints > lists {
			t.Errorf("%d lists returned %d hints, want at most the first of each", lists, hints)
		}
		// 16 shards * (24h / 59m30s) = 387..400 LISTs/day.
		if lists < 16*24 || lists > 16*26 || reads != 0 {
			t.Errorf("a quiet day took %d LIST and %d reads of actors, want [384, 416] and 0", lists, reads)
		}
	})
}

// A single-node deployment sleeps until its next known alarm (0 steady idle LISTs/day)
// and wakes on time for far-future alarms written beyond the 60m writer horizon.
func TestAlarmCostOfQuietDaySingleNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		defer durable.IsolateTestZstd()()
		f := newAlarmFleet(t, 1)
		defer f.close()
		time.Sleep(time.Minute) // past initial 16 boot reads
		lists := f.lists.Load()
		time.Sleep(24 * time.Hour)
		if got := f.lists.Load() - lists; got != 0 {
			t.Fatalf("idle single node executed %d LISTs in 24h, want 0", got)
		}
		// Now schedule a far-future alarm (3h ahead > 60m horizon): must wake and fire on time!
		f.set(rand.New(rand.NewPCG(7, 8)), f.nodes[0], 1, 3*time.Hour, time.Second)
		time.Sleep(3*time.Hour + 5*time.Second)
		f.mu.Lock()
		defer f.mu.Unlock()
		for id, late := range f.late {
			if len(late) != 1 || late[0] > time.Second {
				t.Fatalf("single-node far-future alarm %s late=%v", id, late)
			}
		}
		if len(f.late) != 1 {
			t.Fatalf("delivered=%d want 1", len(f.late))
		}
	})
}

// F7: When a legacy peer (AlarmHorizonSec == 0 -> 5m30s horizon) is present in the
// cluster, adaptive peers clamp their scan interval to 5m so alarms written on the
// legacy peer beyond 5m30s still fire on time.
func TestAlarmRollingUpgradeLegacyHorizonClamp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		defer durable.IsolateTestZstd()()
		f := newAlarmFleet(t, 0)
		defer f.close()
		f.boot() // adaptive 60m node
		legacy := f.bootPeer(durable.Peer{MaxSchema: 1, AlarmHorizonSec: -1})
		time.Sleep(10 * time.Second)
		// Legacy peer writes alarms due in 10m (> 5m30s legacy writer horizon -> no local timer).
		f.set(rand.New(rand.NewPCG(9, 10)), legacy, 16, 10*time.Minute, time.Minute)
		time.Sleep(12 * time.Minute)
		f.mu.Lock()
		defer f.mu.Unlock()
		var worst time.Duration
		for id := range f.due {
			late := f.late[id]
			if len(late) != 1 {
				t.Fatalf("alarm %s ran %d times", id, len(late))
			}
			worst = max(worst, late[0])
		}
		if worst > time.Second {
			t.Fatalf("rolling-upgrade alarm late by %v (legacy clamp failed)", worst)
		}
	})
}

// F13: A node that boots alone and parks in single-node idle mode must resume
// periodic scanning on its kept shards once a second node joins.
func TestAlarmSingleNodeScaleOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		defer durable.IsolateTestZstd()()
		f := newAlarmFleet(t, 1)
		defer f.close()
		time.Sleep(time.Minute) // node 0 parks all 16 shards (0 alarms)
		n2 := f.boot()
		time.Sleep(10 * time.Second) // node 0 discovers node 1
		// Node 1 writes far-future alarms (> 60m) across all shards (including shards kept by node 0).
		f.set(rand.New(rand.NewPCG(11, 12)), n2, 32, 2*time.Hour, 5*time.Minute)
		time.Sleep(2*time.Hour + 10*time.Minute)
		f.mu.Lock()
		defer f.mu.Unlock()
		for id := range f.due {
			if len(f.late[id]) != 1 {
				t.Fatalf("scale-out alarm %s ran %d times", id, len(f.late[id]))
			}
		}
	})
}
