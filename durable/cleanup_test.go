package durable

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

// collectStore counts the requests of a pass. It damages reads and refuses
// deletes of the keys that the hooks select.
type collectStore struct {
	*storetest.Memory
	mu                        sync.Mutex
	links, downloads, deletes int
	leaders                   map[string]int // reads of each leader.json
	damage, refuse, refusePut func(key string) bool
	reminders                 int    // that the lists returned
	beforeData                func() // called once, before the objects of an actor are listed
}

func (c *collectStore) Walk(ctx context.Context, prefix string, visit func(store.ObjectMeta) error) error {
	if f := c.beforeData; f != nil && strings.HasPrefix(prefix, "data/do/") {
		c.beforeData = nil
		f()
	}
	return c.Memory.Walk(ctx, prefix, func(item store.ObjectMeta) error {
		if strings.HasPrefix(item.Key, "meta/cleanup/") {
			c.reminders++
		}
		return visit(item)
	})
}

func (c *collectStore) Get(ctx context.Context, key string) ([]byte, string, error) {
	b, v, err := c.Memory.Get(ctx, key)
	c.mu.Lock()
	defer c.mu.Unlock()
	if strings.HasSuffix(key, "/leader.json") {
		c.leaders[key]++
	}
	if strings.HasSuffix(key, ".idx") {
		c.links++
	}
	if store.IsSnapshot(key) {
		c.downloads++
	}
	if err == nil && c.damage != nil && c.damage(key) {
		b[len(b)-1] ^= 1
	}
	return b, v, err
}

func (c *collectStore) DeleteImmutable(ctx context.Context, key string) error {
	c.mu.Lock()
	c.deletes++
	c.mu.Unlock()
	if c.refuse != nil && c.refuse(key) {
		return store.ErrThrottled
	}
	return c.Memory.DeleteImmutable(ctx, key)
}

func (c *collectStore) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	if c.refusePut != nil && c.refusePut(key) {
		return "", false, store.ErrThrottled
	}
	return c.Memory.PutIfAbsent(ctx, key, body)
}

func newCollectStore() *collectStore {
	return &collectStore{Memory: storetest.New(time.Now), leaders: map[string]int{}}
}

func keys(t *testing.T, st store.Store, prefix string) (keys []string) {
	t.Helper()
	items, err := st.List(t.Context(), prefix)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range items {
		keys = append(keys, item.Key)
	}
	return keys
}

// A pass reads only actors that have something to clean, and a reminder stays until
// nothing is left.
func TestCleanupFollowsReminders(t *testing.T) {
	ctx := t.Context()
	st := newCollectStore()
	p := node(t, st, 20*time.Second)
	p.ratio = 1
	m := manager(t, p, 1)
	quiet, err := store.NewActorKey(p.prefix, testKey.Namespace, "quiet")
	if err != nil {
		t.Fatal(err)
	}
	seed(t, m, "quiet")
	seed(t, m, testKey.ID)
	expect(t, m, "one", "1")
	before, k := current(t, p)
	if err := compact(ctx, resident(t, p)); err != nil {
		t.Fatal(err)
	}
	m.Close()
	if left := keys(t, st, "meta/cleanup/"); len(left) != 1 {
		t.Fatal("reminders for two actors with one snapshot:", left)
	}
	old := before.Snapshot.key(k, before.Generation)
	pass := func(later time.Duration) {
		t.Helper()
		clear(st.leaders)
		if err := p.cleanDue(ctx, time.Now().Add(later)); err != nil {
			t.Fatal(err)
		}
	}
	pass(retention)
	if _, _, err := st.Get(ctx, old); err != nil || len(st.leaders) != 0 {
		t.Fatal("cleaned inside the window", err, st.leaders)
	}
	pass(retention + 48*time.Hour)
	if _, _, err := st.Get(ctx, old); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("superseded snapshot not deleted", err)
	}
	if left := keys(t, st, "meta/cleanup/"); len(left) != 0 || st.leaders[quiet.Leader()] != 0 {
		t.Fatal("worked for an actor with nothing to clean", left, st.leaders)
	}

	// Deleting the actor is work too, and its data does not wait for the window. Without a
	// reminder, nobody would find it.
	st.refusePut = func(key string) bool { return strings.HasPrefix(key, "meta/cleanup/") }
	if err := p.DeleteAll(ctx, testKey, before.Generation.String()); err == nil {
		t.Fatal("deleted without a reminder")
	}
	if m, _ := current(t, p); m.Deleted {
		t.Fatal("deleted without a reminder")
	}
	st.refusePut = nil
	if err := p.DeleteAll(ctx, testKey, before.Generation.String()); err != nil {
		t.Fatal(err)
	}
	pass(48 * time.Hour)
	if left := append(keys(t, st, k.AllData()), keys(t, st, "meta/cleanup/")...); len(left) != 0 {
		t.Fatal("deleted actor left objects", left)
	}
}

// After a crash, the next owner can make a snapshot of the same batch again. Then the copy
// of the first one is never used.
func TestCleanupAfterCrash(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := newCollectStore()
		dead, p := node(t, mem, 20*time.Second), node(t, mem, 20*time.Second)
		dead.ratio, p.ratio = 1, 1
		m := seeded(t, dead, 1)
		expect(t, m, "one", "1")
		s := resident(t, dead)
		s.mu.Lock()
		err := s.compact(t.Context(), false)
		s.mu.Unlock()
		if err != nil || s.prepared == nil {
			t.Fatal("no staged snapshot", err)
		}
		unused := s.prepared.key(s.key, s.m.Generation)
		dead.Close()
		time.Sleep(time.Minute)
		_ = p.lease.eligible(t.Context(), s.m.Owner) // sees that the owner is dead the second time
		time.Sleep(time.Minute)
		m = manager(t, p, 1)
		expect(t, m, "", "1")
		if err := compact(t.Context(), resident(t, p)); err != nil {
			t.Fatal(err)
		}
		if at, _ := current(t, p); at.Snapshot.Head.Pos != s.prepared.Head.Pos {
			t.Fatal("not the same batch")
		}
		mem.damage = func(key string) bool { return store.IsSnapshot(key) && key != unused }
		if err := p.cleanDue(t.Context(), time.Now().Add(retention+48*time.Hour)); err == nil || !slices.Contains(keys(t, mem, s.key.AllData()), unused) {
			t.Fatal("deleted the only good copy", err)
		}
		mem.damage = nil
		if err := p.cleanDue(t.Context(), time.Now().Add(retention+96*time.Hour)); err != nil {
			t.Fatal(err)
		}
		for _, key := range keys(t, mem, s.key.AllData()) {
			if key == unused || key == indexKey(unused) {
				t.Fatal("not deleted", key)
			}
		}
		m.Close()
		expect(t, manager(t, p, 1), "", "1")
	})
}

// A node that looks for the first time cannot know whether an owner is alive. It looks again
// the next day, not after a whole window, and leaves an owner alone that is alive.
func TestCleanupOfUnusedSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := storetest.New(time.Now)
		owner := node(t, mem, 20*time.Second)
		owner.ratio = 1
		m := seeded(t, owner, 1)
		expect(t, m, "one", "1")
		s := resident(t, owner)
		s.mu.Lock()
		err := s.compact(t.Context(), false)
		s.mu.Unlock()
		if err != nil || s.prepared == nil {
			t.Fatal("no staged snapshot", err)
		}
		unused := s.prepared.key(s.key, s.m.Generation)
		now := time.Now().Add(retention + 48*time.Hour)
		clean := func(p *Publisher) {
			t.Helper()
			for range 2 {
				if err := p.cleanDue(t.Context(), now); err != nil {
					t.Fatal(err)
				}
				time.Sleep(time.Minute)
				now = now.Add(48 * time.Hour)
			}
		}
		clean(node(t, mem, 20*time.Second))
		if _, _, err := mem.Get(t.Context(), unused); err != nil || len(keys(t, mem, "meta/cleanup/")) != 1 {
			t.Fatal("touched the snapshot of a live owner", err)
		}
		expect(t, m, "two", "2")
		s.mu.Lock()
		err = s.compact(t.Context(), false)
		s.mu.Unlock()
		if err != nil || s.prepared == nil {
			t.Fatal("no staged snapshot", err)
		}
		unused = s.prepared.key(s.key, s.m.Generation)
		owner.Close()
		clean(node(t, mem, 20*time.Second))
		if _, _, err := mem.Get(t.Context(), unused); !errors.Is(err, store.ErrNotFound) {
			t.Fatal("unused snapshot of a dead owner not deleted", err)
		}
		if after, _ := current(t, owner); after.Owner != (store.ID{}) || len(keys(t, mem, "meta/cleanup/")) != 0 {
			t.Fatal("dead owner or reminder left", after)
		}
		expect(t, manager(t, node(t, mem, 20*time.Second), 1), "", "2")
	})
}

// If something stays for later, the next reminder is there before this one goes.
func TestNextReminder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := newCollectStore()
		p := node(t, st, 20*time.Second)
		p.ratio = 1
		m := managerWithOptions(t, p, 1, actor.Options{Cache: actor.CacheOptions{IdleEvict: 30 * 24 * time.Hour}, Eviction: actor.EvictionConfig{Policy: "static"}})
		seed(t, m, testKey.ID)
		s := resident(t, p) // stays loaded, and needs a reminder for each day
		for _, n := range []string{"1", "2"} {
			expect(t, m, n, n)
			if err := compact(t.Context(), s); err != nil {
				t.Fatal(err)
			}
			time.Sleep(3 * 24 * time.Hour)
		}
		m.Close()
		both := keys(t, st, "meta/cleanup/")
		if len(both) != 2 {
			t.Fatal(both)
		}
		st.reminders = 0
		if err := p.cleanDue(t.Context(), time.Now()); err != nil || st.reminders != 1 {
			t.Fatal("read more than the first reminder", st.reminders, err)
		}
		_, k := current(t, p)
		if err := p.data.DeleteImmutable(t.Context(), both[1]); err != nil { // as if it got lost
			t.Fatal(err)
		}
		due := time.Now().Add(retention - 4*24*time.Hour)
		st.refusePut = func(key string) bool { return strings.HasPrefix(key, "meta/cleanup/") }
		if err := p.cleanDue(t.Context(), due); err == nil || !slices.Equal(keys(t, st, "meta/cleanup/"), both[:1]) {
			t.Fatal("the reminder went before the next one was there", err)
		}
		st.refusePut = nil
		if err := p.cleanDue(t.Context(), due); err != nil {
			t.Fatal(err)
		}
		left := keys(t, st, "meta/cleanup/")
		if len(left) != 1 || left[0] == both[0] {
			t.Fatal("no next reminder", left, len(keys(t, st, k.AllData())))
		}
	})
}

// A cleanup that is due just before midnight must not come while its work still goes on.
func TestReminderLeavesTime(t *testing.T) {
	p := node(t, storetest.New(time.Now), 20*time.Second)
	now := time.Now().Truncate(24 * time.Hour).Add(-time.Second)
	if due := p.cleanupDue(now, 0); due.Sub(now) < time.Hour {
		t.Fatal("due after", due.Sub(now))
	}
}

// Between the reads of a cleanup, the actor can be deleted and created again. The first
// snapshot of the new one has the same TXID as the one in use before.
func TestCleanupDuringRecreation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := newCollectStore()
		p := node(t, st, 20*time.Second)
		m := seeded(t, p, 1)
		before, k := current(t, p)
		m.Close()
		st.beforeData = func() {
			if err := p.DeleteAll(t.Context(), testKey, before.Generation.String()); err != nil {
				t.Fatal(err)
			}
			seeded(t, p, 1)
		}
		if err := collectAll(t.Context(), p, time.Now()); err != nil {
			t.Fatal(err)
		}
		after, _ := current(t, p)
		if after.Generation == before.Generation || after.Snapshot.Head.Pos.TXID != before.Snapshot.Head.Pos.TXID {
			t.Fatal("not created again with the same TXID")
		}
		if !slices.Contains(keys(t, st, k.AllData()), after.Snapshot.key(k, after.Generation)) {
			t.Fatal("deleted the snapshot of the new actor")
		}
	})
}

// stuckUpload never finishes an upload of a snapshot by itself.
type stuckUpload struct {
	*storetest.Memory
	stuck bool
}

func (s *stuckUpload) PutSnapshot(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	if s.stuck {
		<-ctx.Done()
		return false, ctx.Err()
	}
	return s.Memory.PutSnapshot(ctx, key, body, size)
}

// An upload must not outlive its reminder, or nobody finds the snapshot.
func TestUploadEndsBeforeReminder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := &stuckUpload{Memory: storetest.New(time.Now)}
		p := node(t, st, 20*time.Second)
		p.ratio = 1
		m := seeded(t, p, 1)
		expect(t, m, "one", "1")
		s := resident(t, p)
		st.stuck = true
		from := time.Now()
		err := compact(t.Context(), s)
		if took := time.Since(from); !errors.Is(err, context.DeadlineExceeded) || took >= p.pace.margin {
			t.Fatal("upload ended after", took, err)
		}
	})
}

// Nobody finds a snapshot without its reminder. So the reminder comes before the snapshot,
// and a node that has lost its lease leaves it to others.
func TestReminderComesFirstAndStays(t *testing.T) {
	st := newCollectStore()
	p := node(t, st, 20*time.Second)
	p.ratio = 1
	m := seeded(t, p, 1)
	expect(t, m, "one", "1")
	before := keys(t, st, "data/do/")
	st.refusePut = func(key string) bool { return strings.HasPrefix(key, "meta/cleanup/") }
	if err := compact(t.Context(), resident(t, p)); !errors.Is(err, store.ErrThrottled) {
		t.Fatal("compacted without a reminder", err)
	}
	if after := keys(t, st, "data/do/"); !slices.Equal(after, before) {
		t.Fatal("uploaded without a reminder", after)
	}
	st.refusePut = nil
	if err := compact(t.Context(), resident(t, p)); err != nil {
		t.Fatal(err)
	}
	m.Close()
	reminder := keys(t, st, "meta/cleanup/")
	p.Close()
	st.damage = store.IsSnapshot
	err := p.cleanDue(t.Context(), time.Now().Add(retention+48*time.Hour))
	if left := keys(t, st, "meta/cleanup/"); err == nil || len(left) != 1 || !slices.Equal(left, reminder) {
		t.Fatal("a node without a lease moved the reminder", err, left)
	}
}

type oneShard int

func (s oneShard) OwnsAlarmShard(shard int) bool { return shard == int(s) }
func (oneShard) OwnsGC() bool                    { return false }

func TestCleanDueFailures(t *testing.T) {
	ctx := t.Context()
	st := newCollectStore()
	p := node(t, st, 20*time.Second)
	p.ratio = 1
	ids := []string{"a", "b", "c"}
	actors := map[string]store.ActorKey{}
	m := manager(t, p, 1)
	add := func(id string) {
		t.Helper()
		if _, err := m.Invoke(ctx, &actor.Request{Namespace: testKey.Namespace, ActorId: id, Method: "add", IdempotencyKey: store.NewID().String()}); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range ids {
		k, err := store.NewActorKey(p.prefix, testKey.Namespace, id)
		if err != nil {
			t.Fatal(err)
		}
		actors[id] = k
		seed(t, m, id)
		add(id)
		s, _ := p.active.Load(k)
		if err := compact(ctx, s.(*session)); err != nil {
			t.Fatal(err)
		}
	}
	m.Close()

	now := time.Now()
	// run moves to the next pass that finds all reminders due, and checks the counts.
	run := func(name string, later time.Duration, links, downloads int, failed string) {
		t.Helper()
		now = now.Add(later)
		st.links, st.downloads, st.deletes = 0, 0, 0
		err := p.cleanDue(ctx, now)
		if st.links != links || st.downloads != downloads || (err == nil) != (failed == "") ||
			err != nil && !strings.Contains(err.Error(), failed) {
			t.Fatalf("%s: %d links, %d downloads, %d deletes, %v", name, st.links, st.downloads, st.deletes, err)
		}
	}
	const days = 24 * time.Hour
	n := len(ids)
	data := len(keys(t, st, "data/do/"))
	kept := func() {
		t.Helper()
		if got := len(keys(t, st, "data/do/")); got != data {
			t.Fatalf("%d objects, want %d", got, data)
		}
	}
	run("nothing due", 0, 0, 0, "")
	st.damage = func(key string) bool { return strings.HasSuffix(key, ".idx") }
	run("damaged link", retention+2*days, n, 0, "leader.json")
	st.damage = store.IsSnapshot
	run("damaged snapshot", 2*days, n, n, "leader.json")
	st.damage = nil
	kept()
	st.refuse = func(key string) bool { return strings.HasPrefix(key, "data/do/") }
	run("deletes refused", 2*days, n, n, "object not deleted")
	kept()
	// An actor with an undeletable object does not hold up the others.
	st.refuse = func(key string) bool { return strings.HasPrefix(key, actors["a"].AllData()) }
	run("one delete refused", 2*days, n, n, "object not deleted")
	for id, k := range actors {
		if before := len(keys(t, st, k.AllData())); (before > 2) != (id == "a") {
			t.Fatal(id, keys(t, st, k.AllData()))
		}
	}
	st.refuse = nil
	run("retry", 2*days, 1, 1, "")
	run("nothing left", 100*days, 0, 0, "")
	if left := keys(t, st, "meta/cleanup/"); st.deletes != 0 || len(left) != 0 {
		t.Fatal("work left", st.deletes, left)
	}

	// A store that refuses every delete is not asked for each of many actors.
	due := now.Add(-days)
	for range 500 {
		k, err := store.NewActorKey(p.prefix, testKey.Namespace, store.NewID().String())
		if err == nil {
			err = p.remind(ctx, k, due)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	p.setGCRouter(oneShard(3))
	own := len(keys(t, st, store.CleanupPrefix(3)))
	run("one shard", 0, 0, 0, "")
	if st.deletes != own {
		t.Fatalf("%d deletes, want the %d of this shard", st.deletes, own)
	}
	p.gcRouter.Store(nil)
	st.refuse = func(string) bool { return true }
	run("all deletes refused", 0, 0, 0, "the store refuses deletes")
	if st.deletes >= maxDeleteFailures+2*cleanupWorkers {
		t.Fatalf("%d attempts at a store that refuses all deletes", st.deletes)
	}
	m = manager(t, p, 1)
	for _, id := range ids {
		r, err := m.Invoke(ctx, &actor.Request{Namespace: testKey.Namespace, ActorId: id, Method: "get"})
		if err != nil || string(r.Payload) != "1" {
			t.Fatal(id, r, err)
		}
	}
}

func TestSweepProbes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := newCollectStore()
		for range 3 {
			node(t, st, 20*time.Second)
		}
		time.Sleep(probeAge)
		old, err := st.List(t.Context(), store.ProbePrefix)
		if err != nil || len(old) != 9 {
			t.Fatal("want three probes per node", old, err)
		}
		p := node(t, st, 20*time.Second)
		sweep := func(refused bool, deletes, left int) {
			t.Helper()
			st.deletes = 0
			if err := p.sweepProbes(t.Context(), time.Now()); errors.Is(err, store.ErrThrottled) != refused || !refused && err != nil {
				t.Fatal(err)
			}
			items, err := st.List(t.Context(), store.ProbePrefix)
			if err != nil || st.deletes != deletes || len(items) != left+3 {
				t.Fatalf("%d deletes tried, left %v, %v", st.deletes, items, err)
			}
		}
		st.refuse = func(string) bool { return true }
		sweep(true, maxDeleteFailures, 9)
		// Many that cannot be deleted, not all in a row, do not hold up the others.
		st.refuse = func(key string) bool { return key != old[4].Key }
		sweep(true, 9, 8)
		st.refuse = nil
		sweep(false, 8, 0) // the three probes of the new node stay
	})
}

// A node that gains GC after its first check does not wait a day for a pass.
func TestMaintenanceSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := storetest.New(time.Now)
		p := node(t, mem, 20*time.Second)
		gone := store.NewID()
		if _, _, err := mem.PutIfAbsent(t.Context(), store.NodeKey(gone), []byte("heartbeat")); err != nil {
			t.Fatal(err)
		}
		k, err := store.NewActorKey(p.prefix, "gone", "gone")
		if err == nil {
			err = p.remind(t.Context(), k, time.Now())
		}
		if err != nil {
			t.Fatal(err)
		}
		router := &latecomer{}
		p.setGCRouter(router)
		p.runMaintenance(1)
		time.Sleep(90 * time.Minute)
		if left := keys(t, mem, "meta/cleanup/"); len(left) != 0 {
			t.Fatal("due reminder ignored", left)
		}
		if len(keys(t, mem, store.ProbePrefix)) == 0 {
			t.Fatal("collected without owning it")
		}
		router.owned.Store(true)
		time.Sleep(25 * time.Hour) // probes stay for a day
		p.Close()
		if left := keys(t, mem, store.ProbePrefix); len(left) != 0 {
			t.Fatal("a pass left startup probes", left)
		}
		if _, _, err := mem.Get(t.Context(), store.DeadNodeKey(gone)); err != nil {
			t.Fatal("a pass did not archive the heartbeat of a dead node", err)
		}
	})
}

type latecomer struct{ owned atomic.Bool }

func (*latecomer) OwnsAlarmShard(int) bool { return true }
func (l *latecomer) OwnsGC() bool          { return l.owned.Load() }
