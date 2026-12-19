package actor

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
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
	m, err := NewManager(adaptiveCounterRegistry(), pub, Options{
		EvictionPolicy: "adaptive",
		Eviction: EvictionConfig{
			MemLowPct:   50,
			MemHighPct:  90,
			FDLowPct:    50,
			FDHighPct:   90,
			DiskLowPct:  60,
			DiskHighPct: 90,
			SampleK:     8,
			SampleMem:   func() (int64, int64, bool) { return memUsed.Load(), memLimit, true },
			SampleFD:    func() (int, int, bool) { return 10, 1000, true },
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	step := func(pct int64) evictionBand {
		memUsed.Store(pct * 10)
		s := m.eviction.sampleOS()
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.eviction.evaluateLocked(m, s)
	}

	if got := step(10); got != bandAbundant {
		t.Fatalf("10%% mem band = %v, want Abundant", got)
	}
	// Jump to 90% (p_mem=1.0): EWMA climbs past 0.50 -> 0.75 -> 0.90.
	var b evictionBand
	for range 12 {
		b = step(90)
	}
	if b != bandCritical {
		t.Fatalf("sustained 90%% mem band = %v, want Critical", b)
	}

	// Drop to 10%: hysteresis must prevent instant jump to Abundant;
	// requires 3 consecutive ticks below each exit threshold per band step.
	b1 := step(10) // ewmaP ~0.69 (< 0.82 exit, count=1)
	if b1 != bandCritical {
		t.Fatalf("first low tick dropped band too early: %v", b1)
	}
	b2 := step(10) // count=2
	if b2 != bandCritical {
		t.Fatalf("second low tick dropped band too early: %v", b2)
	}
	b3 := step(10) // count=3 -> Critical -> Scarce
	if b3 != bandScarce {
		t.Fatalf("third low tick band = %v, want Scarce", b3)
	}
	// Further sustained low ticks step down Scarce -> Elevated -> Abundant.
	for range 8 {
		b = step(10)
	}
	if b != bandAbundant {
		t.Fatalf("sustained 10%% mem band = %v, want Abundant", b)
	}
}

func TestAdaptiveAbundanceKeepsWarmAndElevatedDemotesToWarmDormant(t *testing.T) {
	var (
		clockMu sync.Mutex
		now     = time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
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

	var memPct atomic.Int64
	memPct.Store(20)

	pub := NewVolatile(64 << 20)
	m, err := NewManager(adaptiveCounterRegistry(), pub, Options{
		EvictionPolicy: "adaptive",
		IdleDBClose:    50 * time.Millisecond, // static would close immediately
		IdleEvict:      100 * time.Millisecond,
		Eviction: EvictionConfig{
			MemLowPct:   50,
			MemHighPct:  90,
			FDLowPct:    50,
			FDHighPct:   90,
			DiskLowPct:  60,
			DiskHighPct: 90,
			SampleK:     8,
			SampleMem:   func() (int64, int64, bool) { return memPct.Load(), 100, true },
			SampleFD:    func() (int, int, bool) { return 1, 1000, true },
			Now:         getNow,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	key := Key{"counter", "warm-1"}
	if _, err := m.Invoke(t.Context(), &Request{Namespace: key.Namespace, ActorId: key.ID, Method: "inc", IdempotencyKey: "k1"}); err != nil {
		t.Fatal(err)
	}

	// Under Abundant pressure, advancing 2 minutes keeps the actor Hot (DB open).
	advance(2 * time.Minute)
	sample := m.eviction.sampleOS()
	m.mu.Lock()
	m.sweepAdaptiveLocked(getNow(), sample)
	a := m.actors[key]
	isHot := a != nil && a.open && !a.closing && !a.closed
	m.mu.Unlock()
	if !isHot {
		t.Fatal("actor should remain Hot under Abundant pressure after 2m")
	}

	// Ramp to Elevated (p_mem ~ 0.65): actor idle for 2m (>= 60s) should demote Hot -> WarmDormant (not evicted!).
	memPct.Store(76)
	for range 8 {
		s := m.eviction.sampleOS()
		m.mu.Lock()
		m.sweepAdaptiveLocked(getNow(), s)
		m.mu.Unlock()
	}

	// Wait briefly for the turn loop to close SQLite.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		m.mu.Lock()
		a = m.actors[key]
		dormant := a != nil && !a.open && !a.closing && !a.closed
		m.mu.Unlock()
		if dormant {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	m.mu.Lock()
	a = m.actors[key]
	dormant := a != nil && !a.open && !a.closing && !a.closed
	m.mu.Unlock()
	if !dormant {
		t.Fatalf("actor should be WarmDormant (resident, DB closed) under Elevated pressure; actor=%+v", a)
	}

	// Reopening from WarmDormant must serve the committed state cleanly.
	memPct.Store(20)
	resp, err := m.Invoke(t.Context(), &Request{Namespace: key.Namespace, ActorId: key.ID, Method: "get"})
	if err != nil {
		t.Fatalf("reopen from WarmDormant failed: %v", err)
	}
	if string(resp.Payload) != "1" {
		t.Fatalf("reopened payload = %q, want 1", resp.Payload)
	}
}

func TestAdaptiveGDSFDefeatsOneHitScanPollution(t *testing.T) {
	var (
		clockMu sync.Mutex
		now     = time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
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

	pub := NewVolatile(64 << 20)
	m, err := NewManager(adaptiveCounterRegistry(), pub, Options{
		EvictionPolicy: "adaptive",
		IdleDBClose:    time.Hour,
		IdleEvict:      2 * time.Hour,
		Eviction: EvictionConfig{
			SampleK:   8,
			SampleMem: func() (int64, int64, bool) { return 10, 100, true },
			SampleFD:  func() (int, int, bool) { return 1, 1000, true },
			Now:       getNow,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	// Warm a hot actor with 5 hits.
	hotKey := Key{"counter", "hot"}
	for i := range 5 {
		if _, err := m.Invoke(t.Context(), &Request{Namespace: hotKey.Namespace, ActorId: hotKey.ID, Method: "inc", IdempotencyKey: fmt.Sprintf("h-%d", i)}); err != nil {
			t.Fatal(err)
		}
	}
	// Wait 5 seconds, then touch a one-hit scan actor (more recent than hot!).
	advance(5 * time.Second)
	scanKey := Key{"counter", "scan-1"}
	if _, err := m.Invoke(t.Context(), &Request{Namespace: scanKey.Namespace, ActorId: scanKey.ID, Method: "get"}); err != nil {
		t.Fatal(err)
	}

	m.mu.Lock()
	victim := m.pickVictimLocked(false, 0, getNow())
	m.mu.Unlock()
	if victim == nil || victim.key != scanKey {
		var got Key
		if victim != nil {
			got = victim.key
		}
		t.Fatalf("GDSF victim = %v, want one-hit scan actor %v (not hot actor)", got, scanKey)
	}
}

func TestAdaptiveCriticalShedsColdAndProtectsDirtyAndPinned(t *testing.T) {
	var memPct atomic.Int64
	memPct.Store(10)

	reg := adaptiveCounterRegistry()
	def := reg["counter"]
	def.WriteBehindWindow = 10 * time.Second
	reg["counter"] = def

	pub := NewVolatile(64 << 20)
	m, err := NewManager(reg, pub, Options{
		EvictionPolicy: "adaptive",
		OpenFresh:      true,
		IdleDBClose:    time.Hour,
		IdleEvict:      2 * time.Hour,
		Eviction: EvictionConfig{
			MemLowPct:   50,
			MemHighPct:  90,
			FDLowPct:    50,
			FDHighPct:   90,
			DiskLowPct:  60,
			DiskHighPct: 90,
			SampleK:     8,
			SampleMem:   func() (int64, int64, bool) { return memPct.Load(), 100, true },
			SampleFD:    func() (int, int, bool) { return 1, 1000, true },
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	// First mutation migrates schema durably; second returns provisional leaving dirty=true.
	dirtyKey := Key{"counter", "dirty-1"}
	if _, err := m.Invoke(t.Context(), &Request{Namespace: dirtyKey.Namespace, ActorId: dirtyKey.ID, Method: "inc", IdempotencyKey: "d1"}); err != nil {
		t.Fatal(err)
	}
	resp, err := m.Invoke(t.Context(), &Request{Namespace: dirtyKey.Namespace, ActorId: dirtyKey.ID, Method: "inc", IdempotencyKey: "d2"})
	if err != nil || resp.GetMetadata()["provisional"] != "true" {
		t.Fatalf("expected provisional write-behind reply, got resp=%v err=%v", resp, err)
	}

	// Ramp to Critical pressure.
	memPct.Store(95)
	for range 12 {
		s := m.eviction.sampleOS()
		m.mu.Lock()
		m.sweepAdaptiveLocked(time.Now(), s)
		m.mu.Unlock()
	}

	// Dirty write-behind actor must NOT be closed or evicted before flushing.
	m.mu.Lock()
	da := m.actors[dirtyKey]
	var exists, closed, closing, dirty bool
	if da != nil {
		exists = true
		closed = da.closed
		closing = da.closing
		dirty = da.dirty.Load()
	}
	band := m.eviction.band
	m.mu.Unlock()
	if band != bandCritical {
		t.Fatalf("band = %v, want Critical", band)
	}
	if !exists || closed || closing || !dirty {
		t.Fatalf("dirty write-behind actor must stay protected: exists=%v closed=%v closing=%v dirty=%v", exists, closed, closing, dirty)
	}

	// New cold actor must be shed with ErrOverloaded under Critical band.
	_, err = m.Invoke(t.Context(), &Request{Namespace: "counter", ActorId: "cold-rejected", Method: "get"})
	if !errors.Is(err, ErrOverloaded) {
		t.Fatalf("cold invoke under Critical err = %v, want ErrOverloaded", err)
	}
}

func TestAdaptiveTwoStageRestoreReservation(t *testing.T) {
	pub := NewVolatile(64 << 20)
	// DiskHigh just above maxWorkingSet: adaptive Stage-1 reserves 16 MiB (not 1 GiB)
	// and uses lastKnownSize when larger.
	m, err := NewManager(adaptiveCounterRegistry(), pub, Options{
		EvictionPolicy:     "adaptive",
		DiskHigh:           maxWorkingSet + 256<<20,
		DiskLow:            maxWorkingSet,
		GrowthReserveBytes: 2 << 20,
		Eviction: EvictionConfig{
			SampleMem: func() (int64, int64, bool) { return 10, 100, true },
			SampleFD:  func() (int, int, bool) { return 1, 1000, true },
		},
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

	// Known larger actor reserves lastKnownSize instead of the 16 MiB floor.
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
	if want := int64(40<<20 + 1<<20); knownDisk != want {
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

func TestInvalidEvictionConfigRejected(t *testing.T) {
	pub := NewVolatile(64 << 20)
	for _, opts := range []Options{
		{EvictionPolicy: "invalid"},
		{EvictionPolicy: "adaptive", Eviction: EvictionConfig{MemLowPct: 90, MemHighPct: 50, FDLowPct: 50, FDHighPct: 85, DiskLowPct: 60, DiskHighPct: 85, SampleK: 8}},
		{EvictionPolicy: "adaptive", Eviction: EvictionConfig{MemLowPct: 55, MemHighPct: 85, FDLowPct: 50, FDHighPct: 85, DiskLowPct: 60, DiskHighPct: 85, SampleK: -1}},
	} {
		if _, err := NewManager(adaptiveCounterRegistry(), pub, opts); err == nil {
			t.Errorf("expected error for opts %+v", opts)
		}
	}
}
