package durable

import (
	"slices"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

// An actor that changes a little makes a snapshot every two hours here. History needs few of
// them, and still restores every save.
func TestHistoryKeepsFewSnapshots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := storetest.New(time.Now)
		p := node(t, st, 20*time.Second) // deletes nothing itself: the cleanup must
		p.window, p.ratio = 2*24*time.Hour, 1
		m := seeded(t, p, 1)
		saved := map[int]time.Time{}
		for i := 1; i <= 36; i++ {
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
		var snapshots int
		for _, key := range keys(t, st, k.AllData()) {
			if d, _ := store.ParseDataKey(key); d.Snapshot && d.Extension == "ltx" {
				snapshots++
			}
		}
		// The newest, one for each day, and the one from before the window.
		if snapshots < 3 || snapshots > 4 {
			t.Fatalf("%d snapshots for 2 days", snapshots)
		}
		for i := 13; i <= 36; i += 2 {
			checkExport(t, p, Point{Time: saved[i]}, time.Now(), i)
		}
	})
}

// The cleanup must not delete the start of the history of a snapshot that the owner is
// just uploading.
func TestCleanupKeepsBaseForOwner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := storetest.New(time.Now)
		p := keepNode(t, st, 1)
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
