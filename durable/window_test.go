package durable

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

// keepNode is a node with this setting that runs the cleanup workers.
func keepNode(t *testing.T, st store.Store, days int) *Publisher {
	t.Helper()
	p := node(t, st, 20*time.Second)
	p.window = time.Duration(days) * 24 * time.Hour
	p.runMaintenance(1)
	return p
}

// Without history, exactly the newest version is left, also of what an earlier owner
// wrote.
func TestNoHistoryKeepsOnlyNewestVersion(t *testing.T) {
	for _, inline := range []bool{true, false} {
		t.Run("inline="+strconv.FormatBool(inline), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				st := storetest.New(time.Now)
				start := func() *Publisher {
					p := keepNode(t, st, 0)
					p.enableInline = inline
					p.idleConfirmDelay = time.Millisecond // must not write an .ack
					p.maintCtx = nil                      // or a segment can wait for its use
					return p
				}
				var p *Publisher
				n := 0
				write := func(m *actor.Manager, times int) {
					for range times {
						n++
						expect(t, m, strconv.Itoa(n), strconv.Itoa(n))
					}
				}
				left := func(logs int) {
					t.Helper()
					time.Sleep(time.Second) // for the workers
					after, k := current(t, p)
					got, snapshot := keys(t, st, k.AllData()), after.Snapshot.key(k, after.Generation)
					if inline {
						logs = 0
					}
					if len(got) != logs+2 || !slices.Contains(got, snapshot) || !slices.Contains(got, indexKey(snapshot)) {
						t.Fatalf("want %s, its .idx and %d logs, got %s", snapshot, logs, strings.Join(got, "\n"))
					}
				}
				p = start()
				m := seeded(t, p, 1)
				write(m, 40) // also seals the journal
				if err := compact(t.Context(), resident(t, p)); err != nil {
					t.Fatal(err)
				}
				left(0)
				stage := func() {
					t.Helper()
					s := resident(t, p)
					s.mu.Lock()
					defer s.mu.Unlock()
					if err := s.compact(t.Context(), false); err != nil {
						t.Fatal(err)
					}
				}
				write(m, 2)
				stage()
				write(m, 3) // the first one installs the snapshot
				left(3)
				write(m, 35)
				stage()
				m.Close() // the release installs it
				left(0)
				p.Close()

				p = start()
				m = manager(t, p, 1)
				write(m, 1)
				if err := compact(t.Context(), resident(t, p)); err != nil {
					t.Fatal(err)
				}
				left(0)
				m.Close()
				expect(t, manager(t, start(), 1), "", strconv.Itoa(n))
			})
		})
	}
}

// If the reply of the CAS is lost, the old snapshot may still be in use.
func TestNoHistoryKeepsAllAfterLostReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := storetest.New(time.Now)
		p := node(t, &lostReplacement{Memory: mem}, 20*time.Second)
		p.window = 0
		p.runMaintenance(1)
		m := seeded(t, p, 1)
		expect(t, m, "one", "1")
		before, k := current(t, p)
		if err := compact(t.Context(), resident(t, p)); !errors.Is(err, store.ErrOutcomeUnknown) {
			t.Fatal("expected uncertain installation", err)
		}
		time.Sleep(time.Second)
		if _, _, err := mem.Get(t.Context(), before.Snapshot.key(k, before.Generation)); err != nil {
			t.Fatal("deleted without proof", err)
		}
	})
}

// A save keeps the window that it was promised, whatever the settings of later nodes.
func TestWindowBelongsToActor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const day = 24 * time.Hour
		st := storetest.New(time.Now)
		at := map[string]time.Time{}
		save := func(p *Publisher, n string) {
			t.Helper()
			m := manager(t, p, 1)
			if n == "1" {
				seed(t, m, testKey.ID)
			}
			expect(t, m, n, n)
			if err := compact(t.Context(), resident(t, p)); err != nil {
				t.Fatal(err)
			}
			m.Close()
			time.Sleep(time.Second)
			at[n] = time.Now()
			time.Sleep(time.Minute)
		}
		week, off := keepNode(t, st, 7), keepNode(t, st, 0)
		now := time.Now()
		clean := func(after time.Duration) {
			t.Helper()
			now = now.Add(after)
			if err := collectAll(t.Context(), off, now); err != nil {
				t.Fatal(err)
			}
		}
		save(week, "1")
		save(off, "2")
		clean(6 * day)
		checkExport(t, off, Point{Time: at["1"]}, now, 1)
		clean(2 * day)
		rejectExport(t, off, Point{Time: at["1"]}, now)
		if _, k := current(t, off); len(keys(t, st, k.AllData())) > 3 { // newest log, snapshot, .idx
			t.Fatal("history left", keys(t, st, k.AllData()))
		}
	})
}

// After turning history on, it starts then: what is older may already be gone.
func TestHistoryStartsWhenTurnedOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := storetest.New(time.Now)
		off, week := keepNode(t, st, 0), keepNode(t, st, 7)
		snapshot := func(p *Publisher) {
			t.Helper()
			if err := compact(t.Context(), resident(t, p)); err != nil {
				t.Fatal(err)
			}
		}
		m := seeded(t, off, 1)
		expect(t, m, "one", "1")
		snapshot(off)
		at, k := current(t, off)
		expect(t, m, "two", "2")
		snapshot(off) // deletes the one before it
		m.Close()
		time.Sleep(time.Second)
		if _, _, err := st.PutIfAbsent(t.Context(), indexKey(at.Snapshot.key(k, at.Generation)), []byte("a failed delete")); err != nil {
			t.Fatal(err)
		}
		before := time.Now()
		time.Sleep(time.Minute)
		m = manager(t, week, 1)
		expect(t, m, "three", "3")
		after := time.Now()
		// The cleanup must cope with what was deleted before the history began.
		if err := collectAll(t.Context(), week, time.Now().Add(8*24*time.Hour)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Minute)
		expect(t, m, "four", "4")
		snapshot(week)
		m.Close()
		if err := collectAll(t.Context(), week, time.Now().Add(24*time.Hour)); err != nil {
			t.Fatal(err)
		}
		rejectExport(t, week, Point{Time: before}, time.Now())
		checkExport(t, week, Point{Time: after}, time.Now(), 3)
	})
}

// The clock of a new owner may be behind. Its history must still begin after the last save,
// because the owner before it may have deleted everything older.
func TestHistoryStartsAfterLastSave(t *testing.T) {
	p := Publisher{window: 24 * time.Hour}
	saved := time.Now().Add(time.Second)
	m := manifest{Latest: reference{Batch: 5, Started: saved.UnixNano()}}
	p.promise(&m)
	if time.Unix(m.History.From, 0).Before(saved) {
		t.Fatalf("history from %d, but the last save was at %v", m.History.From, saved)
	}
}

// slowPointer takes a minute to answer a read of leader.json.
type slowPointer struct{ *storetest.Memory }

func (s slowPointer) Get(ctx context.Context, key string) ([]byte, string, error) {
	if isLeader(key) {
		defer time.Sleep(time.Minute)
	}
	return s.Memory.Get(ctx, key)
}

// An owner without history may delete until the next one reads the pointer. So the history
// of the next one must not begin before that.
func TestNewOwnerReadsClockAfterPointer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := storetest.New(time.Now)
		m := seeded(t, keepNode(t, st, 0), 1)
		expect(t, m, "1", "1")
		m.Close()
		week := keepNode(t, slowPointer{st}, 7)
		_, k := current(t, week)
		start := time.Now()
		s, err := week.claim(t.Context(), k, 1, "")
		if err != nil {
			t.Fatal(err)
		}
		if from := time.Unix(s.m.History.From, 0); from.Before(start.Add(time.Minute)) {
			t.Fatalf("history begins %v after the start of the read", from.Sub(start))
		}
	})
}

// onRead calls its function once, before the first read of a snapshot.
type onRead struct {
	*storetest.Memory
	first func()
}

func (s *onRead) Get(ctx context.Context, key string) ([]byte, string, error) {
	if first := s.first; first != nil && store.IsSnapshot(key) {
		s.first = nil
		first()
	}
	return s.Memory.Get(ctx, key)
}

// Without history, the owner may replace and delete what an export is about to read.
func TestExportOfBusyActorWithoutHistory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := storetest.New(time.Now)
		p := keepNode(t, mem, 0)
		m := seeded(t, p, 1)
		expect(t, m, "one", "1")
		st := &onRead{Memory: mem, first: func() {
			expect(t, m, "two", "2")
			if err := compact(t.Context(), resident(t, p)); err != nil {
				t.Error(err)
			}
			time.Sleep(time.Second) // for the workers
		}}
		reader := Publisher{data: st, prefix: p.prefix, tel: p.tel, restores: make(chan struct{}, 1)}
		checkExport(t, &reader, Point{}, time.Now(), 2)
		if st.first != nil {
			t.Fatal("no snapshot was read")
		}
	})
}

// TestHistoryRule tries every sequence of up to four settings (0 to 4 days), at every
// distance, and compares the two numbers in leader.json with the definition: a save
// is promised until the longest setting that covered it while it was still promised.
func TestHistoryRule(t *testing.T) {
	const most, end = 4, 14
	cases, longer, tight := 0, 0, 0
	var try func(h historyRule, cfg int64, now int64, until []int64, changes int)
	try = func(h historyRule, cfg, now int64, until []int64, changes int) {
		// a save at the start of this day, by an owner with cfg
		until = append(until[:len(until):len(until)], now+cfg)
		if !h.valid() {
			t.Fatalf("invalid %+v", h)
		}
		for s := int64(1); s <= now; s++ {
			cases++
			promised := now < until[s]
			kept := s > now-h.window(now) && s >= h.From
			if h.window(now) == 0 { // only the newest version
				kept = false
			}
			if promised && !kept {
				t.Fatalf("day %d: save of day %d is promised until %d, but %+v does not keep it", now, s, until[s], h)
			}
			if kept && !promised {
				longer++
			} else if kept {
				tight++
			}
		}
		if now == end {
			return
		}
		try(h, cfg, now+1, until, changes)
		if changes == 0 {
			return
		}
		for next := int64(0); next <= most; next++ {
			if next == cfg {
				continue
			}
			n := now + 1
			u := append([]int64(nil), until...)
			for s := range u {
				if n < u[s] {
					u[s] = max(u[s], int64(s)+next)
				}
			}
			try(h.apply(next, n), next, n, u, changes-1)
		}
	}
	for cfg := int64(0); cfg <= most; cfg++ {
		try(historyRule{Keep: cfg}, cfg, 1, []int64{0}, 3)
	}
	t.Logf("%d comparisons, kept as promised %d, kept longer %d", cases, tight, longer)
}

// TestHistoryRuleInduction starts from every rule in a small range, not only from
// those that can really come up. So one correct step proves sequences of any length.
func TestHistoryRuleInduction(t *testing.T) {
	const most, span = 5, 9
	// covered says that the rule keeps a save of time s on every day from now until u.
	covered := func(h historyRule, s, u, now int64) bool {
		for d := now; d < u; d++ {
			if w := h.window(d); w == 0 || s <= d-w || s < h.From {
				return false
			}
		}
		return true
	}
	steps := 0
	for now := int64(0); now <= span; now++ {
		for from := int64(0); from <= now; from++ {
			for keep := int64(0); keep <= most; keep++ {
				rules := []historyRule{{Keep: keep, From: from}}
				for old := keep + 1; old <= most; old++ {
					for until := int64(1); until <= now+most+1; until++ {
						rules = append(rules, historyRule{Keep: keep, From: from, Old: old, Until: until})
					}
				}
				for _, h := range rules {
					for next := int64(0); next <= most; next++ {
						is := h.apply(next, now)
						if !is.valid() {
							t.Fatalf("%+v becomes invalid %+v", h, is)
						}
						if !covered(is, now, now+next, now) {
							t.Fatalf("%+v does not cover a new save of day %d", is, now)
						}
						// what may be deleted only ever grows
						if a, b := max(h.From, now-h.window(now)), max(is.From, now-is.window(now)); b < a {
							t.Fatalf("day %d: %+v reaches back to %d, but %+v only kept from %d", now, is, b, h, a)
						}
						for s := int64(0); s <= now; s++ {
							for u := now + 1; u <= now+most; u++ {
								if !covered(h, s, u, now) {
									continue
								}
								steps++
								if v := max(u, s+next); !covered(is, s, v, now) {
									t.Fatalf("day %d: %+v covers save %d until %d, but %+v does not until %d", now, h, s, u, is, v)
								}
							}
						}
					}
				}
			}
		}
	}
	t.Logf("%d steps", steps)
}

// A claim reads its clock, and the cleanup runs before the claim lands. The claim must
// fail: it would still promise what the cleanup has just found too old.
func TestCleanupStopsOlderClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := storetest.New(time.Now)
		day, week := keepNode(t, st, 1), keepNode(t, st, 7)
		m := seeded(t, day, 1)
		for _, n := range []string{"1", "2"} {
			expect(t, m, n, n)
			if err := compact(t.Context(), resident(t, day)); err != nil {
				t.Fatal(err)
			}
		}
		m.Close()
		_, k := current(t, week)
		claim, version, err := week.read(t.Context(), k)
		if err != nil {
			t.Fatal(err)
		}
		claim.Owner = week.lease.node
		claim.Epoch++
		week.promise(&claim)
		if err := collectAll(t.Context(), day, time.Now().Add(25*time.Hour)); err != nil {
			t.Fatal(err)
		}
		if _, err := week.transition(t.Context(), k, &claim, version); !errors.Is(err, ErrFenced) {
			t.Fatalf("the older claim: %v", err)
		}
	})
}

// A slow owner may look at the clock long after its CAS. By then, a new owner may have
// extended the history that has just ended for this one.
func TestSlowOwnerKeepsOldHistory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := storetest.New(time.Now)
		m := seeded(t, keepNode(t, st, 1), 1)
		expect(t, m, "1", "1")
		m.Close()
		off := keepNode(t, st, 0)
		m = manager(t, off, 1)
		expect(t, m, "2", "2")
		s := resident(t, off)
		before := keys(t, st, s.key.AllData())
		installed := s.m
		installed.Snapshot = installed.Latest
		time.Sleep(25 * time.Hour)
		s.deleteOlder(installed)
		time.Sleep(time.Minute)
		if after := keys(t, st, s.key.AllData()); !slices.Equal(before, after) {
			t.Fatalf("deleted history: %q, before %q", after, before)
		}
	})
}
