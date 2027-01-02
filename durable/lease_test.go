package durable

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

var testKey = actor.Key{Namespace: "counter", ID: "a/b"}

func TestPublisherConcurrencyDefaults(t *testing.T) {
	p := node(t, storetest.New(time.Now), 20*time.Second)
	if cap(p.uploads) != 64 || cap(p.restores) != 32 {
		t.Fatalf("got %d uploads, %d restores", cap(p.uploads), cap(p.restores))
	}
}

// Old and new nodes read each other's heartbeats during a rollout.
func TestPeerNodeIsHexInJSON(t *testing.T) {
	peer := Peer{Node: NodeID{0xab, 1}}
	raw, err := json.Marshal(peer)
	if want := `{"node":"ab010000000000000000000000000000",`; err != nil || !strings.HasPrefix(string(raw), want) {
		t.Fatalf("got %s, %v; want prefix %s", raw, err, want)
	}
	var got Peer
	if err := json.Unmarshal(raw, &got); err != nil || got.Node != peer.Node {
		t.Fatal(got.Node, err)
	}
}

func TestDiscoveryRefreshesCachedDrain(t *testing.T) {
	ctx := t.Context()
	mem := storetest.New(time.Now)
	a := node(t, mem, 20*time.Second)
	b, err := startPeer(ctx, mem, mem, "v1/", testConfig(20*time.Second, Peer{Address: "peer", MaxSchema: 1}), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	id := b.Self().Node
	known, err := a.discover(ctx, nil)
	if err != nil || known[id].Address == "" || known[id].Draining {
		t.Fatal(known, err)
	}
	if err := b.announceCordon(ctx); err != nil {
		t.Fatal(err)
	}
	known, err = a.discover(ctx, known)
	if err != nil || !known[id].Cordoned || known[id].Draining {
		t.Fatalf("cordon must only exclude cold placements: %v, %v", known, err)
	}
	beat, err := readBeat(ctx, mem, store.ID(id))
	if err != nil || beat.Draining || beat.Stopped {
		t.Fatalf("cordon must leave the live heartbeat intact: %+v, %v", beat, err)
	}
	for _, stop := range []bool{false, true} {
		if err := b.announceDrain(ctx, stop); err != nil {
			t.Fatal(err)
		}
		next, err := a.discover(ctx, known)
		if err != nil || !next[id].Draining {
			t.Fatal("cached peer remained eligible", next, err)
		}
	}
}

// testConfig returns the library defaults, except that idle receipts are off:
// their timer stops the virtual clock of synctest while a store call waits.
const retention = 7 * 24 * time.Hour // of testConfig

func testConfig(ttl time.Duration, peer Peer) Config {
	cfg := Config{LeaseTTL: ttl, Peer: peer}
	cfg.defaults()
	cfg.Format.IdleConfirmDelay = 0
	cfg.Retention.PITRDays = 7
	return cfg
}

func start(ctx context.Context, data, control store.Store, prefix string, ttl time.Duration) (*Publisher, error) {
	return startPeer(ctx, data, control, prefix, testConfig(ttl, Peer{}), nil)
}

func node(t *testing.T, st store.Store, ttl time.Duration) *Publisher {
	t.Helper()
	p, err := start(t.Context(), st, st, "v1/", ttl)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

func dbPath(t *testing.T) string { return filepath.Join(t.TempDir(), "db") }

type stalled struct {
	store.Store
	block           atomic.Bool
	unclear         bool // blocked renewals may have been applied
	started, resume chan struct{}
	renew           chan struct{}
}

func (s *stalled) PutIfMatch(ctx context.Context, key string, data []byte, version string) (string, bool, error) {
	if s.block.Load() && strings.HasPrefix(key, "meta/nodes/") {
		if s.renew != nil {
			<-s.renew // a stuck transport may ignore the round's context
			return s.Store.PutIfMatch(context.WithoutCancel(ctx), key, data, version)
		}
		if s.unclear {
			return "", false, errors.Join(store.ErrOutcomeUnknown, store.ErrThrottled)
		}
		return "", false, store.ErrThrottled
	}
	return s.Store.PutIfMatch(ctx, key, data, version)
}

type lostHeartbeat struct {
	*storetest.Memory
	missing bool
}

func (s lostHeartbeat) PutIfMatch(ctx context.Context, key string, data []byte, version string) (string, bool, error) {
	if !strings.HasPrefix(key, "meta/nodes/") {
		return s.Memory.PutIfMatch(ctx, key, data, version)
	}
	if s.missing {
		_ = s.DeleteImmutable(ctx, key)
	} else {
		_, _, _ = s.Memory.PutIfMatch(ctx, key, []byte("replacement"), version)
	}
	return "", false, store.ErrOutcomeUnknown
}

func TestAmbiguousHeartbeatGuardLoss(t *testing.T) {
	for _, mode := range []string{"missing", "replaced"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mem := storetest.New(time.Now)
				p, err := startPeer(t.Context(), mem, lostHeartbeat{mem, mode == "missing"}, "v1/", testConfig(time.Minute, Peer{Address: "peer"}), nil)
				if err != nil {
					t.Fatal(err)
				}
				defer p.Close()
				time.Sleep(10 * time.Second)
				synctest.Wait()
				if p.Live() || p.Ready() {
					t.Fatalf("after first renewal live=%v ready=%v", p.Live(), p.Ready())
				}
				select {
				case <-p.Done():
				default:
					t.Fatal("keeper did not signal guard loss")
				}
			})
		})
	}
}

func TestDistributedLeaseFence(t *testing.T) {
	for _, tc := range []struct {
		name    string
		ttl     time.Duration
		failed  time.Duration
		unclear bool
	}{
		{"minimum", 15 * time.Second, 7500 * time.Millisecond, false},
		{"default", 20 * time.Second, 4 * (20 * time.Second / 6), false},
		{"maximum", 60 * time.Second, 55 * time.Second, false},
		// The third round has 400 ms to spare. Throttling waits would use it up,
		// and the node would give up before the fourth. 70 ms are the short pauses.
		{"unclear", 18 * time.Second, 12*time.Second + 70*time.Millisecond, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mem := storetest.New(func() time.Time { return time.Unix(0, 0) })
				control := &stalled{Store: mem, unclear: tc.unclear}
				p, err := startPeer(t.Context(), mem, control, "v1/", testConfig(tc.ttl, Peer{Address: "peer"}), nil)
				if err != nil {
					t.Fatal(err)
				}
				defer p.Close()
				start := time.Now()
				if p.LeaseDeadline().Sub(start) != tc.ttl-5*time.Second {
					t.Fatal("wrong hard deadline", p.LeaseDeadline())
				}
				control.block.Store(true)
				<-p.Done()
				if elapsed := time.Since(start); elapsed != tc.failed || p.Ready() || p.Live() {
					t.Fatalf("fenced after %v, want %v", elapsed, tc.failed)
				}
			})
		})
	}
}

func (s *stalled) PutIfAbsent(ctx context.Context, key string, data []byte) (string, bool, error) {
	if s.block.Load() && strings.HasSuffix(key, ".ltx") {
		close(s.started)
		<-s.resume
	}
	return s.Store.PutIfAbsent(ctx, key, data)
}

func compete(t *testing.T, a, b *Publisher) *session {
	t.Helper()
	winners := make(chan *session, 2)
	for _, p := range []*Publisher{a, b} {
		path := dbPath(t)
		go func() {
			s, _, err := p.Acquire(t.Context(), testKey, path, 1)
			if err != nil {
				if !errors.Is(err, ErrOwned) && !errors.Is(err, ErrFenced) {
					t.Errorf("unexpected acquisition error: %v", err)
				}
				winners <- nil
				return
			}
			winners <- s.(*session)
		}()
	}
	first, second := <-winners, <-winners
	if (first == nil) == (second == nil) {
		t.Fatal("expected exactly one owner")
	}
	if first != nil {
		return first
	}
	return second
}

func TestTakeoverAndDelayedUpload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		// Timestamps are deliberately unrelated to local elapsed time. A
		// longer owner TTL keeps its local fence open throughout takeover.
		mem := storetest.New(func() time.Time { return time.Unix(1, 0) })
		fault := &stalled{Store: mem, started: make(chan struct{}), resume: make(chan struct{})}
		old := compete(t, node(t, fault, time.Minute), node(t, fault, time.Minute))
		b, c := node(t, mem, 15*time.Second), node(t, mem, 15*time.Second)
		denied := func(p *Publisher) {
			t.Helper()
			if _, _, err := p.Acquire(ctx, testKey, dbPath(t), 1); !errors.Is(err, ErrOwned) {
				t.Fatalf("premature claim: %v", err)
			}
		}
		denied(b)
		time.Sleep(16 * time.Second)
		fault.block.Store(true)
		denied(b) // fresh recheck observes renewal, restarting the TTL
		denied(c)

		data, head := snapshot(t, 1)
		done := make(chan error, 1)
		go func() { done <- old.Publish(ctx, actor.Head{}, head, data) }()
		select {
		case <-fault.started:
		case err := <-done:
			t.Fatal("upload not reached", err)
		}
		time.Sleep(15*time.Second - time.Nanosecond)
		denied(b)
		time.Sleep(time.Nanosecond)
		winner := compete(t, b, c)
		if winner.m.Epoch != old.m.Epoch+1 || winner.m.Generation != old.m.Generation {
			t.Fatal("takeover changed generation or failed to advance epoch")
		}
		newData, newHead := snapshot(t, 2)
		if err := winner.Publish(ctx, actor.Head{}, newHead, newData); err != nil {
			t.Fatal(err)
		}
		close(fault.resume)
		if err := <-done; !errors.Is(err, ErrFenced) {
			t.Fatalf("late publish: %v", err)
		}
		if !old.p.lease.live() || !errors.Is(old.Validate(ctx, actor.Head{}), ErrFenced) ||
			!errors.Is(old.Close(ctx), ErrFenced) {
			t.Fatal("paused former owner was not fenced by the manifest")
		}
		if err := winner.Validate(ctx, newHead); err != nil {
			t.Fatal(err)
		}
		if err := winner.Close(ctx); err != nil {
			t.Fatal(err)
		}
		_, head, err := b.Acquire(ctx, testKey, dbPath(t), 1)
		if err != nil || head != newHead {
			t.Fatalf("restored orphan: %+v, %v", head, err)
		}
		time.Sleep(time.Minute)
		if old.p.lease.live() {
			t.Fatal("expired lease recovered")
		}
	})
}

// Discovery starts the wait for a dead owner, so that its actors do not also wait for
// their first call. Peers that renew cost no reads, and a failed read does not fail the scan.
func TestDiscoveryObservesDeadPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		const ttl = 15 * time.Second
		mem := storetest.New(time.Now)
		peer := func() *Publisher {
			p, err := startPeer(ctx, mem, mem, "v1/", testConfig(ttl, Peer{Address: "peer", MaxSchema: 1}), nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(p.Close)
			return p
		}
		live, dead := peer(), peer()
		if _, _, err := dead.Acquire(ctx, testKey, dbPath(t), 1); err != nil {
			t.Fatal(err)
		}
		dead.lease.cancel()
		<-dead.lease.done

		reads, deadReads := 0, 0
		p := node(t, &storetest.FaultStore{Memory: mem, Decide: func(op, key string) storetest.Verdict {
			if op == "get" && key == store.NodeKey(live.lease.node) {
				reads++
			}
			if op == "get" && key == store.NodeKey(dead.lease.node) {
				if deadReads++; deadReads == 3 {
					return storetest.FailBefore
				}
			}
			return storetest.Apply
		}}, ttl)
		var known map[NodeID]Peer
		for range 7 {
			time.Sleep(ttl / 6)
			var err error
			if known, err = p.discover(ctx, known); err != nil {
				t.Fatal(err)
			}
		}
		if _, ok := known[NodeID(dead.lease.node)]; ok || len(known) != 2 || reads != 1 {
			t.Fatalf("%d reads of the live peer, want 1; peers %v", reads, known)
		}
		// The second scan saw that a renewal was missing, a third of a TTL after the last.
		time.Sleep(ttl/3 + ttl - 7*ttl/6 - time.Nanosecond)
		if _, _, err := p.Acquire(ctx, testKey, dbPath(t), 1); !errors.Is(err, ErrOwned) {
			t.Fatal("early takeover", err)
		}
		time.Sleep(time.Nanosecond)
		if _, _, err := p.Acquire(ctx, testKey, dbPath(t), 1); err != nil {
			t.Fatal(err)
		}
	})
}

// GC archives the heartbeats of dead nodes. Their actors stay fenced for a full TTL, and
// an owner with no heartbeat at all still blocks a takeover.
func TestTakeoverFromArchivedHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		mem := storetest.New(time.Now)
		dead := node(t, mem, 15*time.Second)
		if _, _, err := dead.Acquire(ctx, testKey, dbPath(t), 1); err != nil {
			t.Fatal(err)
		}
		dead.lease.cancel()
		<-dead.lease.done
		p := node(t, mem, 15*time.Second)
		claim := func(want error) {
			t.Helper()
			if _, _, err := p.Acquire(ctx, testKey, dbPath(t), 1); !errors.Is(err, want) {
				t.Fatalf("claim: %v, want %v", err, want)
			}
		}
		archive := func(listed ...store.ID) {
			t.Helper()
			if err := p.archiveHeartbeats(ctx); err != nil {
				t.Fatal(err)
			}
			items, err := mem.List(ctx, "meta/nodes/")
			if err != nil || len(items) != len(listed) {
				t.Fatal("listed", items, err)
			}
			for _, id := range listed {
				if _, _, err := mem.Get(ctx, store.NodeKey(id)); err != nil {
					t.Fatal(id, err)
				}
			}
		}
		id := dead.lease.node
		body, _, err := mem.Get(ctx, store.NodeKey(id))
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(heartbeatArchiveAge - time.Minute)
		archive(id, p.lease.node)
		// An earlier pass that stopped before the delete.
		if _, _, err := mem.PutIfAbsent(ctx, store.DeadNodeKey(id), body); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Minute)
		archive(p.lease.node)

		claim(ErrOwned)
		time.Sleep(15*time.Second - time.Nanosecond)
		claim(ErrOwned)
		time.Sleep(time.Nanosecond)
		claim(nil)
		if err := mem.Delete(ctx, store.DeadNodeKey(id)); err != nil {
			t.Fatal(err)
		}
		if err := p.lease.eligible(ctx, id); !errors.Is(err, store.ErrNotFound) {
			t.Fatal("eligible without a heartbeat", err)
		}
	})
}

// A heartbeat is deleted only once the same bytes are archived. A few that cannot be
// archived do not hold up the others, and a store that refuses all is not asked for each.
func TestArchiveHeartbeatFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		// Every node's clock is a day fast, which must not make live nodes look dead.
		mem := storetest.New(func() time.Time { return time.Now().Add(-heartbeatArchiveAge - time.Hour) })
		refuse, tries := map[string]bool{}, 0
		st := &storetest.FaultStore{Memory: mem, Decide: func(op, key string) storetest.Verdict {
			if op != "put_absent" || !refuse[key] {
				return storetest.Apply
			}
			tries++
			return storetest.FailBefore
		}}
		differs := store.ID{1}
		if _, _, err := mem.PutIfAbsent(ctx, store.DeadNodeKey(differs), []byte("old")); err != nil {
			t.Fatal(err)
		}
		var kept []store.ID
		for i := range byte(2 * maxDeleteFailures) { // in LIST order
			id := store.ID{i + 1}
			if _, _, err := mem.PutIfAbsent(ctx, store.NodeKey(id), []byte("new")); err != nil {
				t.Fatal(err)
			}
			if (i+1)%maxDeleteFailures != 0 {
				kept = append(kept, id)
				refuse[store.DeadNodeKey(id)] = id != differs
			}
		}
		time.Sleep(heartbeatArchiveAge)
		p, live := node(t, st, 20*time.Second), node(t, st, 20*time.Second)
		kept = append(kept, p.lease.node, live.lease.node)

		if err := p.archiveHeartbeats(ctx); err == nil {
			t.Fatal("no error")
		}
		for _, id := range kept {
			if _, _, err := mem.Get(ctx, store.NodeKey(id)); err != nil {
				t.Errorf("%v: %v", id, err)
			}
		}
		if items, err := mem.List(ctx, "meta/nodes/"); err != nil || len(items) != len(kept) {
			t.Errorf("%d heartbeats left, want %d: %v", len(items), len(kept), err)
		}

		tries = 0
		refuse[store.DeadNodeKey(differs)] = true
		if err := p.archiveHeartbeats(ctx); err == nil || tries != maxDeleteFailures {
			t.Errorf("%d tries, want %d: %v", tries, maxDeleteFailures, err)
		}
	})
}

func snapshot(t *testing.T, value byte) ([]byte, actor.Head) {
	t.Helper()
	tracker, err := ltxlog.Open(dbPath(t), actor.Head{}.Pos)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := tracker.Encode(&out, 1, map[uint32][]byte{1: bytes.Repeat([]byte{value}, ltxlog.PageSize)}); err != nil {
		t.Fatal(err)
	}
	return out.Bytes(), actor.Head{Pos: tracker.Pos()}
}

func TestLeaseCASLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := storetest.New(time.Now)
		p := node(t, mem, 15*time.Second)
		ctx := t.Context()
		s, head, err := p.Acquire(ctx, testKey, dbPath(t), 1)
		if err != nil {
			t.Fatal(err)
		}
		key := store.NodeKey(p.lease.node)
		_, v, _ := mem.Get(ctx, key)
		if _, ok, err := mem.PutIfMatch(ctx, key, []byte("replaced"), v); !ok || err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * time.Second)
		if !errors.Is(s.Validate(ctx, head), ErrFenced) {
			t.Fatal("served with a replaced heartbeat")
		}
	})
}
