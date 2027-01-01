package durable

import (
	"errors"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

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
