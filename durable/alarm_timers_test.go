package durable

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
)

func TestAlarmTimerLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		k, err := store.NewActorKey("v1/", "test", "a")
		if err != nil {
			t.Fatal(err)
		}
		hint := func(wait time.Duration) string {
			return k.Hint(uint64(time.Now().Add(wait).UnixMilli()), store.NewID(), store.NewID())
		}
		var delivered, parallel, most atomic.Int64
		failing := hint(time.Minute)
		failures := 0
		var a alarmTimers
		a.start(map[string]string{k.NamespaceHash(): "test"}, func(h string) error {
			if h == failing && failures < 2 {
				failures++
				return errors.New("try again")
			}
			now := parallel.Add(1)
			defer parallel.Add(-1)
			for top := most.Load(); now > top && !most.CompareAndSwap(top, now); top = most.Load() {
			}
			time.Sleep(time.Millisecond)
			delivered.Add(1)
			return nil
		})
		replaced := hint(time.Minute)
		a.set(replaced)
		a.drop(replaced)
		a.set(failing)
		a.set(hint(alarmHorizon + time.Second)) // left to a later list read
		for range maxAlarmTimers - 1 {
			if !a.set(hint(time.Minute)) {
				t.Fatal("no room")
			}
		}
		// Equal due time does not evict existing timers when full.
		extra := hint(time.Minute)
		if a.set(extra) {
			t.Fatal("exceeded the limit")
		}
		// 99,999 fast alarms finish in ~0.4s at 256 workers; failing needs >= 1.5s across 2 jittered retries.
		time.Sleep(time.Minute + time.Second)
		if n := delivered.Load(); n != maxAlarmTimers-1 || most.Load() < baseAlarmDeliveries || most.Load() > maxAlarmDeliveries {
			t.Fatalf("%d deliveries, peak %d at a time (want [%d, %d])", n, most.Load(), baseAlarmDeliveries, maxAlarmDeliveries)
		}
		time.Sleep(2 * alarmRetryDelay)
		if delivered.Load() != maxAlarmTimers {
			t.Fatalf("no retry: delivered=%d want %d", delivered.Load(), maxAlarmTimers)
		}
		if !a.set(extra) {
			t.Fatal("no room after the deliveries")
		}
		time.Sleep(time.Second)
		a.set(hint(time.Minute))
		a.stop()
		time.Sleep(time.Hour)
		if delivered.Load() != maxAlarmTimers+1 {
			t.Fatal("delivered after the stop")
		}
	})
}

// Urgent alarms must preempt far-future alarms when the timer heap is full,
// eliminating FIFO priority inversion and notifying the overflow callback.
func TestAlarmTimerUrgentPreemptsWhenFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		k, err := store.NewActorKey("v1/", "test", "a")
		if err != nil {
			t.Fatal(err)
		}
		hint := func(wait time.Duration) string {
			return k.Hint(uint64(time.Now().Add(wait).UnixMilli()), store.NewID(), store.NewID())
		}
		var urgentDone, overflows atomic.Int64
		var a alarmTimers
		a.onOverflow = func(int, time.Time) { overflows.Add(1) }
		urgent := hint(time.Second)
		a.start(map[string]string{k.NamespaceHash(): "test"}, func(h string) error {
			if h == urgent {
				urgentDone.Add(1)
			}
			return nil
		})
		defer a.stop()
		for range maxAlarmTimers {
			if !a.set(hint(4 * time.Minute)) {
				t.Fatal("unexpected full before cap")
			}
		}
		if !a.set(urgent) {
			t.Fatal("urgent alarm was rejected instead of evicting a 4m alarm")
		}
		if overflows.Load() != 1 {
			t.Fatalf("overflows=%d want 1", overflows.Load())
		}
		time.Sleep(1500 * time.Millisecond)
		if urgentDone.Load() != 1 {
			t.Fatal("urgent alarm did not fire on time")
		}
	})
}

// A flood of slow handlers in one namespace must not starve fast alarms in another
// namespace thanks to the 75% per-namespace bulkhead.
func TestAlarmTimerMultiTenantBulkhead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		slowKey, _ := store.NewActorKey("v1/", "slow", "s")
		fastKey, _ := store.NewActorKey("v1/", "fast", "f")
		hint := func(k store.ActorKey, wait time.Duration) string {
			return k.Hint(uint64(time.Now().Add(wait).UnixMilli()), store.NewID(), store.NewID())
		}
		var fastDelivered atomic.Int64
		var a alarmTimers
		a.start(map[string]string{
			slowKey.NamespaceHash(): "slow",
			fastKey.NamespaceHash(): "fast",
		}, func(h string) error {
			parsed, _ := store.ParseHint(h)
			if parsed.NamespaceHash == slowKey.NamespaceHash() {
				time.Sleep(time.Minute)
				return nil
			}
			time.Sleep(5 * time.Millisecond)
			fastDelivered.Add(1)
			return nil
		})
		defer a.stop()
		// Flood 120 slow alarms all due at +1s.
		for range 120 {
			a.set(hint(slowKey, time.Second))
		}
		time.Sleep(1500 * time.Millisecond)
		// Schedule 20 fast alarms while slow handlers are holding bulkhead slots.
		for range 20 {
			a.set(hint(fastKey, 100*time.Millisecond))
		}
		time.Sleep(500 * time.Millisecond)
		if got := fastDelivered.Load(); got != 20 {
			t.Fatalf("fast alarms starved by slow namespace: delivered=%d/20", got)
		}
	})
}

// Overload errors reduce adaptive concurrency smoothly instead of thrashing at full width.
func TestAlarmDeliveryLimiterAdaptsToOverload(t *testing.T) {
	g := newDeliveryLimiter(baseAlarmDeliveries, minAlarmDeliveries, maxAlarmDeliveries)
	if g.limit() != baseAlarmDeliveries {
		t.Fatalf("initial limit=%d want %d", g.limit(), baseAlarmDeliveries)
	}
	for range 10 {
		g.observeOverload()
	}
	if g.limit() >= baseAlarmDeliveries/2 {
		t.Fatalf("limit did not back off under overload: %d", g.limit())
	}
	if g.limit() < minAlarmDeliveries {
		t.Fatalf("limit dropped below min: %d", g.limit())
	}
	// Clock-early retry is fast (< 1s), unlike standard exponential backoff (>= 500ms..30s).
	if d := alarmRetryBackoff(0, actor.ErrUnavailable); d < 200*time.Millisecond || d > 500*time.Millisecond {
		t.Fatalf("clock-early retry=%v want [200ms, 500ms]", d)
	}
}

// Bimodal handler durations across namespaces (e.g. 5ms fast vs 60s slow) must not
// trick the concurrency limiter into shrinking, while genuine congestion inside a
// namespace still reduces the limit smoothly.
func TestAlarmDeliveryLimiterBimodalNamespaces(t *testing.T) {
	g := newDeliveryLimiter(baseAlarmDeliveries, minAlarmDeliveries, maxAlarmDeliveries)
	for range 100 {
		g.observeSuccess("fast", 5*time.Millisecond, g.limit())
		g.observeSuccess("slow", 60*time.Second, g.limit())
	}
	if g.limit() < baseAlarmDeliveries {
		t.Fatalf("bimodal namespaces shrank limit to %d (want >= %d)", g.limit(), baseAlarmDeliveries)
	}
	peak := g.limit()
	for range 40 {
		g.observeSuccess("fast", 50*time.Millisecond, g.limit())
	}
	if g.limit() >= peak {
		t.Fatalf("true latency inflation inside fast namespace did not reduce limit: %d >= %d", g.limit(), peak)
	}
}

// Retired hint pool deduplicates and drains burst replacements (>256) without dropping them.
func TestRetiredHintPoolBurstDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newAlarmFixture(t, func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) { return nil, nil })
		f.p.runMaintenance(1)
		for i := range 600 {
			hint := f.k.Hint(uint64(time.Now().Add(time.Hour).UnixMilli()+int64(i)), store.NewID(), store.NewID())
			if _, _, err := f.data.PutIfAbsent(t.Context(), hint, []byte("g")); err != nil {
				t.Fatal(err)
			}
			f.p.retiredHints.push(hint)
			f.p.retiredHints.push(hint) // duplicate is ignored
		}
		time.Sleep(5 * time.Second)
		if left := keys(t, f.data, "meta/alarms/"); len(left) != 0 {
			t.Fatalf("%d retired hints were dropped instead of deleted", len(left))
		}
	})
}

// Burst overflows on a shard coalesce into 1 NotifyShard RPC after the 250ms window.
func TestAlarmOverflowSentinelCoalesces(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var s alarmScanner
		s.init()
		ctx, cancel := context.WithCancel(t.Context())
		defer func() { cancel(); s.wg.Wait() }()

		var calls atomic.Int64
		var earliestMs atomic.Int64
		notify := func(_ context.Context, _ int, due time.Time) error {
			calls.Add(1)
			earliestMs.Store(due.UnixMilli())
			return nil
		}
		base := time.Now().Add(4 * time.Minute)
		for i := range 50 {
			s.noteOverflow(ctx, 3, base.Add(time.Duration(50-i)*time.Second), notify, func(context.Context, int) error { return nil })
		}
		time.Sleep(time.Second)
		if got := calls.Load(); got != 1 {
			t.Fatalf("coalesced notify calls=%d want 1", got)
		}
		if want := base.Add(time.Second).UnixMilli(); earliestMs.Load() != want {
			t.Fatalf("notified due=%d want earliest %d", earliestMs.Load(), want)
		}
	})
}

// F6: Under a persistent asymmetric peer partition (NotifyShard always fails), the
// overflow sentinel self-falls-back to scanning the shard locally before due time.
func TestAlarmOverflowSentinelPartitionSelfFallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var s alarmScanner
		s.init()
		ctx, cancel := context.WithCancel(t.Context())
		defer func() { cancel(); s.wg.Wait() }()

		var fallbackScans atomic.Int64
		due := time.Now().Add(2 * time.Minute)
		s.noteOverflow(ctx, 5, due,
			func(context.Context, int, time.Time) error { return errors.New("peer rpc partitioned") },
			func(context.Context, int) error { fallbackScans.Add(1); return nil },
		)
		// Before due - 30s, fallback must not fire yet.
		time.Sleep(time.Minute)
		if fallbackScans.Load() != 0 {
			t.Fatalf("premature fallback scan: %d", fallbackScans.Load())
		}
		// Once within alarmHorizonMargin (30s) of due, local fallback scan executes!
		time.Sleep(40 * time.Second)
		if fallbackScans.Load() < 1 {
			t.Fatal("partition self-fallback scan never executed")
		}
	})
}

type cursorTestStore struct {
	store.Store
	walkFromCalls atomic.Int64
	lastAfter     string
}

func (c *cursorTestStore) WalkFrom(ctx context.Context, prefix, startAfter string, visit func(store.ObjectMeta) error) error {
	c.walkFromCalls.Add(1)
	c.lastAfter = startAfter
	return c.Store.Walk(ctx, prefix, func(m store.ObjectMeta) error {
		if startAfter != "" && m.Key <= startAfter {
			return nil
		}
		return visit(m)
	})
}

// Verify scanAlarms advances its StartAfter cursor across scans and resets it when
// an earlier overflow notification arrives.
func TestAlarmScanCursorResumesAndResets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newAlarmFixture(t, func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) { return nil, nil })
		cs := &cursorTestStore{Store: f.data}
		f.p.data = cs
		names := map[string]string{f.k.NamespaceHash(): f.key.Namespace}
		f.p.alarms.horizon = alarmMaxHorizon
		f.p.alarms.start(names, func(string) error { return nil })
		defer f.p.alarms.stop()

		h1 := f.k.Hint(uint64(time.Now().Add(10*time.Minute).UnixMilli()), store.NewID(), store.NewID())
		h2 := f.k.Hint(uint64(time.Now().Add(20*time.Minute).UnixMilli()), store.NewID(), store.NewID())
		_, _, _ = f.data.PutIfAbsent(t.Context(), h1, []byte("g"))
		shard := int(f.k.Shard())

		// First scan uses Walk (empty cursor) and records h1 as cursorKey.
		if err := f.p.scanAlarms(t.Context(), shard, names); err != nil {
			t.Fatal(err)
		}
		if cs.walkFromCalls.Load() != 0 {
			t.Fatalf("first scan unexpectedly called WalkFrom")
		}
		// Second scan resumes strictly after h1 via WalkFrom!
		_, _, _ = f.data.PutIfAbsent(t.Context(), h2, []byte("g"))
		if err := f.p.scanAlarms(t.Context(), shard, names); err != nil {
			t.Fatal(err)
		}
		if cs.walkFromCalls.Load() != 1 || cs.lastAfter != h1 {
			t.Fatalf("walkFromCalls=%d lastAfter=%q want 1 and %q", cs.walkFromCalls.Load(), cs.lastAfter, h1)
		}
		// Earlier overflow notification resets cursor so next scan walks from prefix start.
		f.p.alarmScan.noteNotify(shard, time.Now().Add(5*time.Minute))
		if err := f.p.scanAlarms(t.Context(), shard, names); err != nil {
			t.Fatal(err)
		}
		if cs.walkFromCalls.Load() != 1 {
			t.Fatalf("cursor did not reset after earlier notify: walkFromCalls=%d", cs.walkFromCalls.Load())
		}
	})
}
