package actor

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/eviction"
)

func adaptiveCounterRegistry() Registry {
	return Registry{
		"counter": {
			Migrations: []string{"CREATE TABLE c (n INTEGER)"},
			Methods: map[string]Method{
				"inc": {
					Handle: func(ctx context.Context, turn *Turn, _ *Request) (*Response, error) {
						if _, err := turn.SQL.ExecContext(ctx, "INSERT INTO c VALUES (1)"); err != nil {
							return nil, err
						}
						return &Response{Payload: []byte("ok")}, nil
					},
				},
				"get": {
					ReadOnly: true,
					Handle: func(ctx context.Context, turn *Turn, _ *Request) (*Response, error) {
						var n int
						_ = turn.SQL.QueryRowContext(ctx, "SELECT COUNT(*) FROM c").Scan(&n)
						return &Response{Payload: []byte(fmt.Sprintf("%d", n))}, nil
					},
				},
			},
		},
	}
}

func TestEvictionControllerBandsAndHysteresis(t *testing.T) {
	var memUsed atomic.Int64
	const memLimit = 1000
	memUsed.Store(100) // 10% -> p_mem = 0 -> Abundant

	pub := NewVolatile(64 << 20)
	evict := EvictionConfig{
		Policy:      "adaptive",
		MemLowPct:   50,
		MemHighPct:  90,
		FDLowPct:    50,
		FDHighPct:   90,
		DiskLowPct:  60,
		DiskHighPct: 90,
		SampleK:     8,
		SampleMem:   func() (int64, int64, bool) { return memUsed.Load(), memLimit, true },
		SampleFD:    func() (int, int, bool) { return 10, 1000, true },
	}
	m, err := NewManager(adaptiveCounterRegistry(), pub, Options{Eviction: evict})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	step := func(pct int64) eviction.Band {
		memUsed.Store(pct * 10)
		s := m.evictCtrl.SampleOS()
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.sweepAdaptiveLocked(time.Now(), s).Report.Band
	}

	if got := step(10); got != eviction.BandAbundant {
		t.Fatalf("10%% mem band = %v, want Abundant", got)
	}
	if m.Saturated() || m.PressureBand() != int(eviction.BandAbundant) {
		t.Fatalf("expected unsaturated Abundant, got band=%d sat=%v", m.PressureBand(), m.Saturated())
	}
	// Jump to 90% (p_mem=1.0): EWMA climbs past 0.50 -> 0.75 -> 0.90.
	var b eviction.Band
	for range 12 {
		b = step(90)
	}
	if b != eviction.BandCritical {
		t.Fatalf("sustained 90%% mem band = %v, want Critical", b)
	}
	if !m.Saturated() || m.PressureBand() != int(eviction.BandCritical) {
		t.Fatalf("expected saturated Critical, got band=%d sat=%v", m.PressureBand(), m.Saturated())
	}

	// Drop to 10%: hysteresis must prevent instant jump to Abundant;
	// requires 3 consecutive ticks below each exit threshold per band step.
	if b1 := step(10); b1 != eviction.BandCritical {
		t.Fatalf("first low tick dropped band too early: %v", b1)
	}
	if b2 := step(10); b2 != eviction.BandCritical {
		t.Fatalf("second low tick dropped band too early: %v", b2)
	}
	if b3 := step(10); b3 != eviction.BandScarce {
		t.Fatalf("third low tick band = %v, want Scarce", b3)
	}
	for range 8 {
		b = step(10)
	}
	if b != eviction.BandAbundant {
		t.Fatalf("sustained 10%% mem band = %v, want Abundant", b)
	}
}

func TestAdaptiveWarmingCapacity(t *testing.T) {
	pub := NewVolatile(64 << 20)
	staticM, err := NewManager(adaptiveCounterRegistry(), pub, Options{
		Eviction: EvictionConfig{Policy: "static"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer staticM.Close()
	if got := cap(staticM.warming); got != 2 {
		t.Fatalf("static warming cap = %d, want 2", got)
	}

	adaptiveM, err := NewManager(adaptiveCounterRegistry(), pub, Options{
		Cache:    CacheOptions{DiskHigh: 7 << 30, RestoreReserveBytes: 16 << 20},
		Eviction: EvictionConfig{Policy: "adaptive", MaxConcurrentRestores: 12},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer adaptiveM.Close()
	if got := cap(adaptiveM.warming); got != 12 {
		t.Fatalf("adaptive warming cap = %d, want 12 (clamped by MaxConcurrentRestores)", got)
	}

	cappedM, err := NewManager(adaptiveCounterRegistry(), pub, Options{
		Cache:    CacheOptions{DiskHigh: 7 << 30, RestoreReserveBytes: 16 << 20},
		Eviction: EvictionConfig{Policy: "adaptive"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cappedM.Close()
	if got := cap(cappedM.warming); got != 32 {
		t.Fatalf("adaptive warming cap = %d, want 32 (max cap)", got)
	}
}

func TestEvictionAllPoliciesEndToEnd(t *testing.T) {
	policies := append([]string{"static", "adaptive"}, eviction.PolicyNames()...)
	for _, pol := range policies {
		t.Run(pol, func(t *testing.T) {
			var (
				clockMu sync.Mutex
				now     = time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
			)
			getNow := func() time.Time {
				clockMu.Lock()
				defer clockMu.Unlock()
				return now
			}
			advance := func(d time.Duration) {
				clockMu.Lock()
				now = now.Add(d)
				clockMu.Unlock()
			}

			var fdPct atomic.Int64
			fdPct.Store(10)

			pub := NewVolatile(64 << 20)
			cache := CacheOptions{
				MaxActors:          8,
				MaxOpenDBs:         8,
				IdleDBClose:        time.Hour,
				IdleEvict:          2 * time.Hour,
				GrowthReserveBytes: 2 << 20,
			}
			evict := EvictionConfig{
				Policy:    pol,
				SampleK:   8,
				SampleMem: func() (int64, int64, bool) { return 20, 100, true },
				SampleFD:  func() (int, int, bool) { return int(fdPct.Load()), 100, true },
				Now:       getNow,
			}
			m, err := NewManager(adaptiveCounterRegistry(), pub, Options{
				Cache:    cache,
				Eviction: evict,
			})
			if err != nil {
				t.Fatalf("NewManager(%s): %v", pol, err)
			}
			defer m.Close()

			// Warm a hot actor with multiple hits and several colder actors.
			hotKey := Key{"counter", "hot"}
			for i := range 4 {
				if _, err := m.Invoke(t.Context(), &Request{Namespace: hotKey.Namespace, ActorId: hotKey.ID, Method: "inc", IdempotencyKey: fmt.Sprintf("h-%d", i)}); err != nil {
					t.Fatal(err)
				}
			}
			for i := range 4 {
				k := Key{"counter", fmt.Sprintf("cold-%d", i)}
				if _, err := m.Invoke(t.Context(), &Request{Namespace: k.Namespace, ActorId: k.ID, Method: "inc", IdempotencyKey: fmt.Sprintf("c-%d", i)}); err != nil {
					t.Fatal(err)
				}
			}

			if pol == "static" {
				return
			}

			// Trigger Tier-1 demotion via FD pressure; all actors stay resident, some become WarmDormant.
			advance(time.Minute)
			fdPct.Store(88)
			s := m.evictCtrl.SampleOS()
			m.mu.Lock()
			m.sweepAdaptiveLocked(getNow(), s)
			m.mu.Unlock()

			waitFor(t, 2*time.Second, func() bool {
				m.mu.Lock()
				defer m.mu.Unlock()
				if m.open >= len(m.actors) {
					return false
				}
				for _, a := range m.actors {
					if a.closing {
						return false
					}
				}
				return true
			}, "expected demoted actors to finish closing to WarmDormant")

			// Reopening any WarmDormant actor serves intact durable state.
			fdPct.Store(10)
			resp, err := m.Invoke(t.Context(), &Request{Namespace: hotKey.Namespace, ActorId: hotKey.ID, Method: "get"})
			if err != nil {
				t.Fatalf("hot actor read failed: %v", err)
			}
			if string(resp.GetPayload()) != "4" {
				t.Fatalf("hot actor read = %q, want 4", string(resp.GetPayload()))
			}

			// Tier-2 victim selection returns a valid evictable actor and cleanly re-activates afterward.
			m.mu.Lock()
			v := m.pickVictimLocked(false, 0, false, getNow())
			if v != nil {
				m.evictIdleLocked(v)
			}
			m.mu.Unlock()
			if v == nil {
				t.Fatal("expected non-nil Tier-2 victim")
			}
			<-v.done
			if _, err := m.Invoke(t.Context(), &Request{Namespace: v.key.Namespace, ActorId: v.key.ID, Method: "get"}); err != nil {
				t.Fatalf("re-activation after eviction failed: %v", err)
			}
		})
	}
}

// Regression test for Bug B1: FD / OpenDB pressure must route exclusively to
// Tier-1 (Hot -> WarmDormant, 0 cold evictions) and must NEVER lock out cold
// admission with 429s; only instantaneous container RAM >= 92% sheds cold admission,
// and admission recovers immediately when RAM drops below 92% (no 3s EWMA lockout).
func TestEvictionDimensionRoutingFDTier1OnlyAndInstantMemRecovery(t *testing.T) {
	var memPct, fdPct atomic.Int64
	memPct.Store(20)
	fdPct.Store(10)

	pub := NewVolatile(64 << 20)
	cache := CacheOptions{
		IdleDBClose: time.Hour,
		IdleEvict:   2 * time.Hour,
	}
	evict := EvictionConfig{
		Policy:      "adaptive",
		MemLowPct:   50,
		MemHighPct:  90,
		FDLowPct:    50,
		FDHighPct:   90,
		DiskLowPct:  60,
		DiskHighPct: 90,
		SampleK:     8,
		SampleMem:   func() (int64, int64, bool) { return memPct.Load(), 100, true },
		SampleFD:    func() (int, int, bool) { return int(fdPct.Load()), 100, true },
	}
	m, err := NewManager(adaptiveCounterRegistry(), pub, Options{
		Cache:    cache,
		Eviction: evict,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	k1 := Key{"counter", "fd-a"}
	if _, err := m.Invoke(t.Context(), &Request{Namespace: k1.Namespace, ActorId: k1.ID, Method: "inc", IdempotencyKey: "k1"}); err != nil {
		t.Fatal(err)
	}

	// Spike FD to 95% until EWMA band reaches Critical.
	fdPct.Store(95)
	for range 12 {
		s := m.evictCtrl.SampleOS()
		m.mu.Lock()
		m.sweepAdaptiveLocked(time.Now(), s)
		m.mu.Unlock()
	}

	waitFor(t, 2*time.Second, func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		a := m.actors[k1]
		return a != nil && !a.open && !a.closing && !a.closed
	}, "FD pressure should demote k1 to WarmDormant")

	m.mu.Lock()
	band := m.evictCtrl.Band()
	resident := m.actors[k1] != nil && !m.actors[k1].closed
	m.mu.Unlock()
	if band != eviction.BandCritical {
		t.Fatalf("band = %v, want Critical under 95%% FD", band)
	}
	if !resident {
		t.Fatal("FD pressure must NOT cold-evict WarmDormant actors (Tier 1 only)")
	}

	// Even with BandCritical from FD, cold admission must NOT be shed with 429!
	if _, err := m.Invoke(t.Context(), &Request{Namespace: "counter", ActorId: "fd-b", Method: "get"}); err != nil {
		t.Fatalf("cold invoke under FD pressure failed (B1 regression): %v", err)
	}

	// Now spike container RAM to 95% (>= 92% saturation): cold admission MUST shed.
	fdPct.Store(10)
	memPct.Store(95)
	s := m.evictCtrl.SampleOS()
	m.mu.Lock()
	m.sweepAdaptiveLocked(time.Now(), s)
	m.mu.Unlock()

	if _, err := m.Invoke(t.Context(), &Request{Namespace: "counter", ActorId: "mem-shed", Method: "get"}); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("cold invoke at 95%% RAM err = %v, want ErrOverloaded", err)
	}

	// Drop RAM to 50%: even if EWMA band is still elevated/critical, instantaneous
	// memory is no longer saturated so cold admission recovers on the very next tick.
	memPct.Store(50)
	s = m.evictCtrl.SampleOS()
	m.mu.Lock()
	m.sweepAdaptiveLocked(time.Now(), s)
	m.mu.Unlock()

	if _, err := m.Invoke(t.Context(), &Request{Namespace: "counter", ActorId: "mem-recovered", Method: "get"}); err != nil {
		t.Fatalf("cold invoke should recover immediately after RAM drops below 92%%: %v", err)
	}
}

// Regression test for Bug B2: ActualDiskBytes (excluding GrowthReserveBytes)
// must be used in GDSF / cost-* policies so a Hot actor with a 32 MiB growth
// reserve is never score-inverted against an equal-sized WarmDormant actor.
func TestEvictionActualDiskPreventsHotScoreInversion(t *testing.T) {
	for _, pol := range []string{"gdsf", "cost_s3fifo", "cost_wtinylfu"} {
		t.Run(pol, func(t *testing.T) {
			pub := NewVolatile(64 << 20)
			cache := CacheOptions{
				IdleDBClose:        time.Hour,
				IdleEvict:          2 * time.Hour,
				GrowthReserveBytes: 32 << 20,
			}
			evict := EvictionConfig{
				Policy:    pol,
				SampleK:   16,
				SampleMem: func() (int64, int64, bool) { return 20, 100, true },
				SampleFD:  func() (int, int, bool) { return 10, 100, true },
			}
			m, err := NewManager(adaptiveCounterRegistry(), pub, Options{
				Cache:    cache,
				Eviction: evict,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()

			// Cold/WarmDormant actor with 1 hit.
			coldKey := Key{"counter", "warm-dormant"}
			if _, err := m.Invoke(t.Context(), &Request{Namespace: coldKey.Namespace, ActorId: coldKey.ID, Method: "inc", IdempotencyKey: "c1"}); err != nil {
				t.Fatal(err)
			}
			// Demote coldKey to WarmDormant so its reserved a.disk drops from ~96 MiB to ~8 KiB.
			m.mu.Lock()
			m.actors[coldKey].requestClose()
			m.mu.Unlock()
			waitFor(t, 2*time.Second, func() bool {
				m.mu.Lock()
				defer m.mu.Unlock()
				a := m.actors[coldKey]
				return a != nil && !a.open && !a.closing
			}, "warm-dormant actor should close SQLite")

			// Hot actor with 3 hits and full ~96 MiB reserved GrowthReserveBytes!
			hotKey := Key{"counter", "hot-with-reserve"}
			for i := range 3 {
				if _, err := m.Invoke(t.Context(), &Request{Namespace: hotKey.Namespace, ActorId: hotKey.ID, Method: "inc", IdempotencyKey: fmt.Sprintf("h-%d", i)}); err != nil {
					t.Fatal(err)
				}
			}

			m.mu.Lock()
			hot := m.actors[hotKey]
			warm := m.actors[coldKey]
			if hot.disk <= warm.disk*10 {
				t.Fatalf("expected huge reserved disk gap: hot.disk=%d warm.disk=%d", hot.disk, warm.disk)
			}
			v := m.pickVictimLocked(false, 0, true, time.Now())
			m.mu.Unlock()
			if v == nil || v.key != coldKey {
				var got Key
				if v != nil {
					got = v.key
				}
				t.Fatalf("%s picked %v under diskPressure=true, want WarmDormant %v (not Hot %v)", pol, got, coldKey, hotKey)
			}
		})
	}
}

// Regression test for Bug B3: when resize() hits DiskHigh due to transient
// GrowthReserveBytes on idle Hot actors, non-static policies must demote
// Hot -> WarmDormant (0 PUTs) before cold-evicting.
func TestEvictionResizeDemotesTier1BeforeColdEvicting(t *testing.T) {
	pub := NewVolatile(64 << 20)
	diskHigh := int64(maxWorkingSet) + 64<<20
	cache := CacheOptions{
		DiskHigh:           diskHigh,
		DiskLow:            diskHigh - 32<<20,
		IdleDBClose:        time.Hour,
		IdleEvict:          2 * time.Hour,
		GrowthReserveBytes: 16 << 20,
	}
	evict := EvictionConfig{
		Policy:    "adaptive",
		SampleK:   8,
		SampleMem: func() (int64, int64, bool) { return 20, 100, true },
		SampleFD:  func() (int, int, bool) { return 10, 100, true },
	}
	m, err := NewManager(adaptiveCounterRegistry(), pub, Options{
		Cache:    cache,
		Eviction: evict,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	k1 := Key{"counter", "hot-1"}
	if _, err := m.Invoke(t.Context(), &Request{Namespace: k1.Namespace, ActorId: k1.ID, Method: "inc", IdempotencyKey: "k1"}); err != nil {
		t.Fatal(err)
	}

	// Simulate an actor asking for a resize that pushes past DiskHigh by 8 MiB
	// (less than hot-1's ~48 MiB transient GrowthReserveBytes).
	m.mu.Lock()
	a1 := m.actors[k1]
	probe := &instance{m: m, key: Key{"counter", "probe"}}
	ok := probe.resize(diskHigh - m.disk + 8<<20)
	closing := a1.closing
	closed := a1.closed
	m.mu.Unlock()

	if ok {
		t.Fatal("resize exceeding DiskHigh should return false while reclaiming")
	}
	if !closing || closed {
		t.Fatalf("resize() should demote Hot -> WarmDormant first (closing=%v closed=%v), not cold-evict", closing, closed)
	}
}

// Regression test for Bug B6: MaxConcurrentRestores caps simultaneous Stage-1
// cold activations so unknown large DBs cannot overcommit disk unboundedly.
type gatingPublisher struct {
	base    Publisher
	entered chan struct{}
	release chan struct{}
}

func (g *gatingPublisher) Acquire(ctx context.Context, key Key, path string, maxSchema uint32) (Session, Head, error) {
	g.entered <- struct{}{}
	select {
	case <-g.release:
	case <-ctx.Done():
		return nil, Head{}, ctx.Err()
	}
	return g.base.Acquire(ctx, key, path, maxSchema)
}

func TestEvictionMaxConcurrentRestoresCap(t *testing.T) {
	gate := &gatingPublisher{
		base:    NewVolatile(64 << 20),
		entered: make(chan struct{}, 4),
		release: make(chan struct{}),
	}
	cache := CacheOptions{
		MaxActors:  16,
		MaxOpenDBs: 16,
	}
	evict := EvictionConfig{
		Policy:                "adaptive",
		MaxConcurrentRestores: 2,
		SampleMem:             func() (int64, int64, bool) { return 10, 100, true },
		SampleFD:              func() (int, int, bool) { return 5, 100, true },
	}
	m, err := NewManager(adaptiveCounterRegistry(), gate, Options{
		Cache:    cache,
		Eviction: evict,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Close release BEFORE m.Close() (LIFO: register m.Close first, release second).
	defer m.Close()
	released := false
	releaseOnce := func() {
		if !released {
			released = true
			close(gate.release)
		}
	}
	defer releaseOnce()

	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i := range 2 {
		wg.Go(func() {
			_, errs[i] = m.Invoke(t.Context(), &Request{Namespace: "counter", ActorId: fmt.Sprintf("r-%d", i), Method: "get"})
		})
	}
	<-gate.entered
	<-gate.entered

	// 3rd concurrent cold activation must be shed with ErrOverloaded.
	if _, err := m.Invoke(t.Context(), &Request{Namespace: "counter", ActorId: "r-overflow", Method: "get"}); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("3rd concurrent cold restore err = %v, want ErrOverloaded", err)
	}

	releaseOnce()
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("cold restore %d failed: %v", i, err)
		}
	}

	// Once Stage-1 restores complete, new cold activations succeed.
	if _, err := m.Invoke(t.Context(), &Request{Namespace: "counter", ActorId: "r-after", Method: "get"}); err != nil {
		t.Fatalf("cold restore after slots freed failed: %v", err)
	}
}

// Regression test for S8: when dirty write-behind actors exhaust MaxOpenDBs,
// non-static policies must (1) never close or evict an actor while dirty, and
// (2) trigger early-flush so dirty commits persist durably ahead of the long
// WriteBehindWindow and free the open DB handle for incoming actors.
func TestEvictionEarlyFlushRelievesDirtyWriteBehindStarvation(t *testing.T) {
	reg := adaptiveCounterRegistry()
	def := reg["counter"]
	def.WriteBehindWindow = 10 * time.Second
	reg["counter"] = def

	pub := NewVolatile(64 << 20)
	cache := CacheOptions{
		MaxActors:   8,
		MaxOpenDBs:  2,
		IdleDBClose: time.Hour,
		IdleEvict:   2 * time.Hour,
	}
	evict := EvictionConfig{
		Policy:    "adaptive",
		SampleMem: func() (int64, int64, bool) { return 20, 100, true },
		SampleFD:  func() (int, int, bool) { return 10, 100, true },
	}
	m, err := NewManager(reg, pub, Options{
		Cache:      cache,
		Durability: DurabilityOptions{OpenFresh: true},
		Eviction:   evict,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	// Fill both MaxOpenDBs slots with dirty write-behind actors (1st write migrates
	// durably; 2nd write is provisional with a 10s WriteBehindWindow).
	for i := range 2 {
		id := fmt.Sprintf("wb-%d", i)
		if _, err := m.Invoke(t.Context(), &Request{Namespace: "counter", ActorId: id, Method: "inc", IdempotencyKey: id + "-1"}); err != nil {
			t.Fatal(err)
		}
		resp, err := m.Invoke(t.Context(), &Request{Namespace: "counter", ActorId: id, Method: "inc", IdempotencyKey: id + "-2"})
		if err != nil || resp.GetMetadata()["provisional"] != "true" {
			t.Fatalf("actor %s expected provisional reply, got resp=%v err=%v", id, resp, err)
		}
	}

	// Attempting a 3rd actor hits MaxOpenDBs=2 and triggers early-flush on the
	// oldest dirty actor rather than starving for the full 10s WriteBehindWindow.
	_, err = m.Invoke(t.Context(), &Request{Namespace: "counter", ActorId: "wb-new", Method: "get"})
	if !errors.Is(err, ErrOverloaded) {
		t.Fatalf("initial admission at full dirty MaxOpenDBs err = %v, want ErrOverloaded", err)
	}

	// Within well under 2 seconds (vs 10s window), the early-flushed actor becomes
	// clean, allowing a retry to reclaim its DB handle and admit wb-new!
	waitFor(t, 2*time.Second, func() bool {
		return m.dirtyActors.Load() < 2
	}, "expected early-flush to persist dirty actor ahead of 10s window")

	// Retry admission: first retry triggers Tier-1 close on the newly clean actor;
	// subsequent retry opens wb-new cleanly.
	var lastErr error
	waitFor(t, 2*time.Second, func() bool {
		_, lastErr = m.Invoke(t.Context(), &Request{Namespace: "counter", ActorId: "wb-new", Method: "get"})
		return lastErr == nil
	}, fmt.Sprintf("expected wb-new to open after early-flush (lastErr=%v)", lastErr))

	// Verify both original actors retained ALL 2 writes (durable + provisional) with zero data loss.
	for i := range 2 {
		id := fmt.Sprintf("wb-%d", i)
		var resp *Response
		waitFor(t, 2*time.Second, func() bool {
			var rerr error
			resp, rerr = m.Invoke(t.Context(), &Request{Namespace: "counter", ActorId: id, Method: "get"})
			return rerr == nil
		}, "read back "+id)
		if string(resp.Payload) != "2" {
			t.Fatalf("actor %s count = %q, want 2 (zero lost provisional writes)", id, string(resp.Payload))
		}
	}
}

func TestAdaptiveTwoStageRestoreReservation(t *testing.T) {
	pub := NewVolatile(64 << 20)
	cache := CacheOptions{
		DiskHigh:           maxWorkingSet + 256<<20,
		DiskLow:            maxWorkingSet,
		GrowthReserveBytes: 2 << 20,
	}
	evict := EvictionConfig{
		Policy:    "adaptive",
		SampleMem: func() (int64, int64, bool) { return 10, 100, true },
		SampleFD:  func() (int, int, bool) { return 1, 1000, true },
	}
	m, err := NewManager(adaptiveCounterRegistry(), pub, Options{
		Cache:    cache,
		Eviction: evict,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	// Stage-1 default reserve for unknown actor is 16 MiB + 1 MiB overhead.
	m.mu.Lock()
	probe := &instance{m: m, key: Key{"counter", "unknown"}}
	if !probe.claimSlot() {
		m.mu.Unlock()
		t.Fatal("adaptive Stage-1 claimSlot failed")
	}
	stage1Disk := probe.disk
	m.disk -= probe.disk
	m.open--
	m.mu.Unlock()
	if want := int64(adaptiveRestoreDefault + 1<<20); stage1Disk != want {
		t.Fatalf("Stage-1 reserve = %d, want %d", stage1Disk, want)
	}

	// A known larger actor reserves all that opening it needs: the database and
	// 2 MiB of growth, a WAL rewrite of both, and 2 MiB of overhead.
	kBig := Key{"counter", "known-big"}
	m.mu.Lock()
	m.recordKnownSizeLocked(kBig, 40<<20)
	probeBig := &instance{m: m, key: kBig}
	if !probeBig.claimSlot() {
		m.mu.Unlock()
		t.Fatal("adaptive known-size claimSlot failed")
	}
	knownDisk := probeBig.disk
	m.disk -= probeBig.disk
	m.open--
	m.mu.Unlock()
	if want := int64(2*42<<20 + 2<<20 + 1<<20); knownDisk != want {
		t.Fatalf("known-size reserve = %d, want %d", knownDisk, want)
	}

	// End-to-end activation still succeeds cleanly.
	for i := range 4 {
		id := fmt.Sprintf("two-stage-%d", i)
		if _, err := m.Invoke(t.Context(), &Request{Namespace: "counter", ActorId: id, Method: "inc", IdempotencyKey: id}); err != nil {
			t.Fatalf("actor %s failed in adaptive mode: %v", id, err)
		}
	}
}

func TestDefaultEvictionPolicyIsAdaptive(t *testing.T) {
	m, err := NewManager(adaptiveCounterRegistry(), NewVolatile(1<<20), Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if m.opts.Eviction.Policy != eviction.PolicyAdaptive || m.evictCtrl == nil {
		t.Fatalf("default policy %q, controller %v", m.opts.Eviction.Policy, m.evictCtrl)
	}
}

func TestInvalidEvictionConfigRejected(t *testing.T) {
	pub := NewVolatile(64 << 20)
	for _, opts := range []Options{
		{Eviction: EvictionConfig{Policy: "invalid"}},
		{Eviction: EvictionConfig{Policy: "adaptive", MaxConcurrentRestores: -1}},
		{Eviction: EvictionConfig{Policy: "adaptive", MemLowPct: 90, MemHighPct: 50, FDLowPct: 50, FDHighPct: 85, DiskLowPct: 60, DiskHighPct: 85, SampleK: 8}},
		{Eviction: EvictionConfig{Policy: "adaptive", MemLowPct: 55, MemHighPct: 85, FDLowPct: 50, FDHighPct: 85, DiskLowPct: 60, DiskHighPct: 85, SampleK: -1}},
	} {
		if _, err := NewManager(adaptiveCounterRegistry(), pub, opts); err == nil {
			t.Errorf("expected error for opts %+v", opts)
		}
	}
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal(msg)
}
