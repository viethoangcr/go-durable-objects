package durable

import (
	"encoding/json/v2"
	"errors"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/superfly/ltx"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

func countSnapshots(t *testing.T, st *storetest.Memory, k store.ActorKey) (n int) {
	t.Helper()
	for _, key := range keys(t, st, k.AllData()) {
		if d, _ := store.ParseDataKey(key); d.Snapshot && d.Extension == "ltx" {
			n++
		}
	}
	return n
}

// An actor that changes a little makes a snapshot every two hours here. History needs few of
// them, and still restores every save.
func TestHistoryKeepsFewSnapshots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := storetest.New(time.Now)
		p := node(t, st, 20*time.Second) // deletes nothing itself: the cleanup must
		p.window, p.ratio = 2*24*time.Hour, 1
		m := seeded(t, p, 1)
		saved := map[int]time.Time{}
		for i := 1; i <= 42; i++ {
			expect(t, m, strconv.Itoa(i), strconv.Itoa(i))
			if err := compact(t.Context(), resident(t, p)); err != nil {
				t.Fatal(err)
			}
			time.Sleep(119 * time.Minute)
			saved[i] = time.Now()
			time.Sleep(time.Minute)
		}
		m.Close()
		if err := collectAll(t.Context(), p, time.Now()); err != nil {
			t.Fatal(err)
		}
		_, k := current(t, p)
		snapshots := countSnapshots(t, st, k)
		// The newest, one for each day, and from before the window the one where history
		// starts and the five after it, which go when the start has moved past them.
		if snapshots < 3 || snapshots > 9 {
			t.Fatalf("%d snapshots for 2 days", snapshots)
		}
		for i := 19; i <= 42; i += 2 {
			checkExport(t, p, Point{Time: saved[i]}, time.Now(), i)
		}
	})
}

// These limits keep history short enough to restore, and a snapshot possible at all: one
// that is too far from its base is refused.
func TestHistoryBaseLimits(t *testing.T) {
	const mib = 1 << 20
	p := node(t, storetest.New(time.Now), 20*time.Second)
	k, err := store.NewActorKey("v1/", "test", "a")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	ref := func(batch uint64, started time.Time) reference {
		r := reference{Operation: store.NewID(), Epoch: 1, Batch: batch, Started: started.UnixNano(), Size: mib, DataHash: digest(nil)}
		r.Head.Pos = ltx.Pos{TXID: ltx.TXID(batch), PostApplyChecksum: ltx.ChecksumFlag}
		if batch > 1 {
			r.ParentHash = digest(nil)
		}
		return r
	}
	for name, tc := range map[string]struct {
		size, changes, logs int64
		age                 time.Duration
		batches             uint64
		keep                bool
	}{
		"few changes":             {size: mib, changes: mib},
		"16 MiB, almost":          {size: mib, changes: keepBytes - 1},
		"16 MiB":                  {size: mib, changes: keepBytes, keep: true},
		"a day, few changes":      {size: mib, changes: 2*mib - 1, age: p.pace.day},
		"a day":                   {size: mib, changes: 2 * mib, age: p.pace.day, keep: true},
		"240 MiB":                 {size: 150 * mib, changes: 200 * mib, logs: 40 * mib},
		"more than 240 MiB":       {size: 150 * mib, changes: 200 * mib, logs: 40*mib + 1, keep: true},
		"as far as possible":      {size: mib, batches: maxSegment / 2},
		"too far for the segment": {size: mib, batches: maxSegment/2 + 1, keep: true},
	} {
		t.Run(name, func(t *testing.T) {
			base, source := ref(1, now.Add(-time.Hour-tc.age)), ref(100, now.Add(-time.Hour))
			r := source
			encoded, err := json.Marshal(source)
			if err != nil {
				t.Fatal(err)
			}
			r.SourceHash, r.Size = digest(encoded), tc.size
			link, err := json.Marshal(snapshotLink{Source: source, Previous: base, Changes: tc.changes})
			if err != nil {
				t.Fatal(err)
			}
			r.ParentHash = digest(link)
			m := manifest{Generation: store.NewID(), Snapshot: r, Latest: ref(1+max(tc.batches, 100), now)}
			if _, _, err := p.data.PutIfAbsent(t.Context(), indexKey(r.key(k, m.Generation)), link); err != nil {
				t.Fatal(err)
			}
			if _, err := p.previous(t.Context(), k, m.Generation, r); err != nil {
				t.Fatal(err)
			}
			if got, _ := p.historyBase(t.Context(), k, m, tc.logs, now); (got == reference{}) != tc.keep {
				t.Fatalf("keeps the snapshot: %v", got == reference{})
			}
		})
	}
}

// A snapshot is only unneeded if the one that was installed says so, not one that failed.
func TestFailedSnapshotKeepsHistory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := storetest.New(time.Now)
		var fail atomic.Value // the key that fails
		fail.Store("")
		st := &storetest.FaultStore{Memory: mem, Err: store.ErrThrottled, Decide: func(op, key string) storetest.Verdict {
			if key == fail.Load() && (op == "get" || op == "put_match") {
				return storetest.FailBefore
			}
			return storetest.Apply
		}}
		p := keepNode(t, st, 7)
		m := seeded(t, p, 1)
		for _, n := range []string{"1", "2"} {
			expect(t, m, n, n)
			if err := compact(t.Context(), resident(t, p)); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(time.Second) // for the workers
		if _, k := current(t, p); countSnapshots(t, mem, k) != 2 {
			t.Fatal("the owner did not delete the snapshot that nothing needs")
		}
		at, k := current(t, p)
		expect(t, m, "3", "3")
		after := time.Now()
		time.Sleep(time.Minute)
		s := resident(t, p)
		fail.Store(k.Leader())
		if err := compact(t.Context(), s); !errors.Is(err, store.ErrThrottled) {
			t.Fatal("installed", err)
		}
		fail.Store("")
		expect(t, m, "4", "4")
		fail.Store(indexKey(at.Snapshot.key(k, at.Generation)))
		if err := compact(t.Context(), s); err != nil {
			t.Fatal(err)
		}
		fail.Store("")
		expect(t, m, "5", "5")
		time.Sleep(time.Second)
		checkExport(t, p, Point{Time: after}, time.Now(), 3)
	})
}

// The cleanup must not delete the start of the history of a snapshot that the owner is
// just uploading.
func TestCleanupKeepsBaseForOwner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := storetest.New(time.Now)
		var fail atomic.Value // the key that fails
		fail.Store("")
		p := keepNode(t, &storetest.FaultStore{Memory: st, Decide: func(_, key string) storetest.Verdict {
			if key == fail.Load() {
				return storetest.FailBefore
			}
			return storetest.Apply
		}}, 1)
		m := seeded(t, p, 1)
		expect(t, m, "1", "1")
		step := func() snapshotLink {
			t.Helper()
			if err := compact(t.Context(), resident(t, p)); err != nil {
				t.Fatal(err)
			}
			at, k := current(t, p)
			link, err := p.previous(t.Context(), k, at.Generation, at.Snapshot)
			if err != nil {
				t.Fatal(err)
			}
			return link
		}
		step()
		expect(t, m, "2", "2")
		base := step().base()
		at, k := current(t, p)
		if base == (reference{}) || base.Batch < 1 {
			t.Fatal("no base")
		}
		fail.Store(base.key(k, at.Generation))
		if err := collectAll(t.Context(), p, time.Now().Add(25*time.Hour)); err == nil {
			t.Fatal("a base that cannot be read is not a missing one")
		}
		fail.Store("")
		if err := collectAll(t.Context(), p, time.Now().Add(25*time.Hour)); err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(keys(t, st, k.AllData()), base.key(k, at.Generation)) {
			t.Fatal("deleted the base of the snapshot in use")
		}
		m.Close()
		if err := collectAll(t.Context(), p, time.Now().Add(25*time.Hour)); err != nil {
			t.Fatal(err)
		}
		if slices.Contains(keys(t, st, k.AllData()), base.key(k, at.Generation)) {
			t.Fatal("kept a snapshot that nothing needs")
		}
	})
}
