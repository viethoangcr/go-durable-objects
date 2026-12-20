package eviction

import (
	"fmt"
	"math"
	"os"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"
)

type simActor struct {
	entry        Entry
	profile      actorProfile
	reservedDisk int64
	dirtyUntil   time.Time
}

type simResult struct {
	Policy       string
	Scenario     string
	TotalReqs    int
	HotHits      int
	WarmReopens  int
	ColdMisses   int
	Shed429      int
	DemotionsT1  int
	EvictionsT2  int
	EarlyFlushes int
	StoreGETs    int64
	StorePUTs    int64
	R2CostPerM   float64
	S3CostPerM   float64
	P50MS        float64
	P95MS        float64
	P99MS        float64
	MeanMS       float64
	PeakOpenDBs  int
	PeakActors   int
}

func (r simResult) hotPct() float64 { return 100 * float64(r.HotHits) / float64(max(1, r.TotalReqs)) }
func (r simResult) warmOrHotPct() float64 {
	return 100 * float64(r.HotHits+r.WarmReopens) / float64(max(1, r.TotalReqs))
}
func (r simResult) coldPct() float64 {
	return 100 * float64(r.ColdMisses) / float64(max(1, r.TotalReqs))
}
func (r simResult) shedPct() float64 { return 100 * float64(r.Shed429) / float64(max(1, r.TotalReqs)) }

// runProductionSim executes sc using the exact production eviction.Policy and
// eviction.Controller (or static LRU when policyName == PolicyStatic).
func runProductionSim(t *testing.T, sc simScenario, policyName string) simResult {
	t.Helper()
	capSpec := Capacity{
		MaxActors:      sc.Pod.MaxActors,
		MaxOpenDBs:     sc.Pod.MaxOpenDBs,
		MaxDirtyActors: sc.Pod.MaxDirtyActors,
		DiskHighBytes:  int64(sc.Pod.DiskHighMB * (1 << 20)),
		DiskLowBytes:   int64(sc.Pod.DiskLowMB * (1 << 20)),
	}
	cfg := Config{SampleK: 16}
	cfg.Defaults()
	pol, err := NewPolicy(policyName, capSpec, cfg)
	if err != nil {
		t.Errorf("NewPolicy(%s): %v", policyName, err)
		return simResult{Policy: policyName, Scenario: sc.ID}
	}
	var ctrl *Controller
	if pol != nil {
		ctrl = NewController(capSpec, cfg)
	}

	t0 := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	toTime := func(sec float64) time.Time {
		return t0.Add(time.Duration(sec * float64(time.Second)))
	}

	actors := make(map[uint64]*simActor, sc.Pod.MaxActors)
	actorList := make([]*simActor, 0, sc.Pod.MaxActors)
	var (
		openDBs       int
		dirtyCount    int
		reservedDisk  int64
		actualDisk    int64
		extMemMB      = 600.0
		growthReserve = int64(sc.Pod.GrowthReserveMB * (1 << 20))
		memLimitBytes = int64(sc.Pod.MemLimitMB * (1 << 20))
		res           = simResult{Policy: policyName, Scenario: sc.ID}
		latencies     = make([]float64, 0, len(sc.Events))
	)

	totalMemBytes := func() int64 {
		warmOnly := len(actors) - openDBs
		mb := extMemMB + float64(openDBs)*0.16 + float64(warmOnly)*0.004
		return int64(mb * (1 << 20))
	}
	totalFDs := func() int {
		return 48 + int(math.Round(float64(openDBs)*5.4))
	}
	flushExpired := func(now time.Time) {
		dirty := 0
		for _, a := range actorList {
			if !a.dirtyUntil.IsZero() && !a.dirtyUntil.After(now) {
				a.dirtyUntil = time.Time{}
				a.entry.Dirty = false
				res.StorePUTs++
			}
			if a.entry.Dirty {
				dirty++
			}
		}
		dirtyCount = dirty
	}
	earlyFlushOldest := func(budget int) int {
		flushed := 0
		for range budget {
			var oldest *simActor
			for _, a := range actorList {
				if !a.entry.Dirty {
					continue
				}
				if oldest == nil || a.dirtyUntil.Before(oldest.dirtyUntil) {
					oldest = a
				}
			}
			if oldest == nil {
				break
			}
			oldest.dirtyUntil = time.Time{}
			oldest.entry.Dirty = false
			dirtyCount--
			res.StorePUTs++
			res.EarlyFlushes++
			flushed++
		}
		return flushed
	}
	demoteT1 := func(a *simActor, now time.Time) bool {
		if !a.entry.Open {
			return false
		}
		if a.entry.Dirty {
			t.Errorf("%s/%s: SAFETY VIOLATION demoted dirty actor %d", sc.ID, policyName, a.entry.ID)
			return false
		}
		oldRes := a.reservedDisk
		a.entry.Open = false
		openDBs--
		a.reservedDisk = a.entry.ActualDiskBytes
		reservedDisk -= (oldRes - a.reservedDisk)
		res.DemotionsT1++
		if pol != nil {
			pol.OnDemoteT1(&a.entry, now)
		}
		return true
	}
	evictT2 := func(a *simActor, now time.Time) bool {
		if a.entry.Pinned || a.entry.Dirty {
			t.Errorf("%s/%s: SAFETY VIOLATION evicted pinned=%v dirty=%v actor %d", sc.ID, policyName, a.entry.Pinned, a.entry.Dirty, a.entry.ID)
			return false
		}
		if a.entry.Open {
			openDBs--
			a.entry.Open = false
		}
		reservedDisk -= a.reservedDisk
		actualDisk -= a.entry.ActualDiskBytes
		delete(actors, a.entry.ID)
		for i, x := range actorList {
			if x == a {
				last := actorList[len(actorList)-1]
				actorList[i] = last
				actorList[len(actorList)-1] = nil
				actorList = actorList[:len(actorList)-1]
				break
			}
		}
		res.EvictionsT2++
		res.StorePUTs++ // PublishAndRelease
		if pol != nil {
			pol.OnEvictT2(&a.entry, now)
		}
		return true
	}
	pickStatic := func(openOnly bool) *simActor {
		var oldest *simActor
		for _, a := range actorList {
			if openOnly {
				if !a.entry.CanDemoteT1() {
					continue
				}
			} else if !a.entry.CanEvictT2() {
				continue
			}
			if oldest == nil || a.entry.LastAccess.Before(oldest.entry.LastAccess) {
				oldest = a
			}
		}
		return oldest
	}
	pickT1 := func(now time.Time, minIdle time.Duration) *simActor {
		if pol == nil {
			return pickStatic(true)
		}
		if e := pol.PickVictimT1(now, minIdle, nil); e != nil {
			return e.Payload.(*simActor)
		}
		return nil
	}
	pickT2 := func(now time.Time, minIdle time.Duration, diskPressure bool) *simActor {
		if pol == nil {
			return pickStatic(false)
		}
		if e := pol.PickVictimT2(now, minIdle, diskPressure, nil); e != nil {
			return e.Payload.(*simActor)
		}
		return nil
	}
	ensureOpen := func(now time.Time) bool {
		for openDBs >= sc.Pod.MaxOpenDBs {
			v := pickT1(now, 0)
			if v == nil {
				// Early-flush dirty actor under non-static policies so dirty write-behind
				// actors do not starve MaxOpenDBs!
				if pol != nil && earlyFlushOldest(1) > 0 {
					v = pickT1(now, 0)
				}
				if v == nil {
					return false
				}
			}
			demoteT1(v, now)
		}
		return true
	}
	ensureActor := func(now time.Time) bool {
		for len(actors) >= sc.Pod.MaxActors {
			diskBound := ctrl != nil && ctrl.IsActualDiskBound(actualDisk)
			v := pickT2(now, 0, diskBound)
			if v == nil {
				if pol != nil && earlyFlushOldest(1) > 0 {
					v = pickT2(now, 0, diskBound)
				}
				if v == nil {
					return false
				}
			}
			evictT2(v, now)
		}
		return true
	}
	ensureDisk := func(need int64, now time.Time) bool {
		for reservedDisk+need > capSpec.DiskHighBytes {
			if pol != nil {
				// Dimension-routed: demote Hot -> WarmDormant first (0 PUTs!) to release GrowthReserveBytes.
				if v1 := pickT1(now, 0); v1 != nil && v1.reservedDisk > v1.entry.ActualDiskBytes {
					demoteT1(v1, now)
					continue
				}
			}
			diskBound := ctrl != nil && ctrl.IsActualDiskBound(actualDisk)
			v2 := pickT2(now, 0, diskBound)
			if v2 == nil {
				return false
			}
			evictT2(v2, now)
		}
		return true
	}

	idleClose := time.Duration(sc.Pod.StaticIdleCloseS * float64(time.Second))
	idleEvict := time.Duration(sc.Pod.StaticIdleEvictS * float64(time.Second))

	nextTickSec := 1.0
	for _, ev := range sc.Events {
		for nextTickSec <= ev.TimeSec {
			if sc.ExtMemCurve != nil {
				extMemMB = sc.ExtMemCurve(nextTickSec)
			}
			now := toTime(nextTickSec)
			flushExpired(now)
			if pol == nil {
				for _, a := range append([]*simActor(nil), actorList...) {
					idle := now.Sub(a.entry.LastAccess)
					if idle >= idleEvict && a.entry.CanEvictT2() {
						evictT2(a, now)
					} else if idle >= idleClose && a.entry.CanDemoteT1() {
						demoteT1(a, now)
					}
				}
			} else {
				plan := ctrl.Evaluate(Snapshot{
					Now:               now,
					Actors:            len(actors),
					OpenDBs:           openDBs,
					DirtyActors:       dirtyCount,
					ReservedDiskBytes: reservedDisk,
					ActualDiskBytes:   actualDisk,
					MemUsedBytes:      totalMemBytes(),
					MemLimitBytes:     memLimitBytes,
					HasMem:            true,
					FDOpen:            totalFDs(),
					FDLimit:           sc.Pod.FDLimit,
					HasFD:             true,
				}, OSSample{}, idleClose, idleEvict)

				if plan.EarlyFlushBudget > 0 {
					earlyFlushOldest(plan.EarlyFlushBudget)
				}
				if plan.DemoteAllIdleT1 {
					for _, a := range append([]*simActor(nil), actorList...) {
						if a.entry.CanDemoteT1() {
							demoteT1(a, now)
						}
					}
				} else {
					for range plan.DemoteT1Budget {
						v := pickT1(now, plan.DemoteT1MinIdle)
						if v == nil {
							break
						}
						demoteT1(v, now)
					}
				}
				for range plan.EvictT2Budget {
					v := pickT2(now, plan.EvictT2MinIdle, plan.DiskBoundT2)
					if v == nil {
						break
					}
					evictT2(v, now)
				}
				if plan.AbundantSweep {
					for _, a := range append([]*simActor(nil), actorList...) {
						idle := now.Sub(a.entry.LastAccess)
						if idle >= plan.AbundantEvictAge && a.entry.CanEvictT2() {
							evictT2(a, now)
						} else if idle >= plan.AbundantHotIdle && a.entry.CanDemoteT1() {
							demoteT1(a, now)
						}
					}
				}
			}
			nextTickSec += 1.0
		}

		if sc.ExtMemCurve != nil {
			extMemMB = sc.ExtMemCurve(ev.TimeSec)
		} else if ev.ExtMemMB > 0 {
			extMemMB = ev.ExtMemMB
		}
		now := toTime(ev.TimeSec)
		flushExpired(now)
		res.TotalReqs++
		prof := sc.Profiles[ev.ActorID]
		a, exists := actors[ev.ActorID]
		var latMS float64

		if !exists {
			actual := int64(2.0 * prof.ActualSizeMB * (1 << 20))
			reserved := actual + growthReserve
			if !ensureActor(now) || !ensureOpen(now) || !ensureDisk(reserved, now) {
				res.Shed429++
				continue
			}
			a = &simActor{
				profile:      prof,
				reservedDisk: reserved,
				entry: Entry{
					ID:              ev.ActorID,
					Open:            true,
					Pinned:          prof.Pinned,
					AdmitTime:       now,
					LastAccess:      now,
					ActualDiskBytes: actual,
					RestoreMS:       prof.ColdRestoreMS,
					RestoreGETs:     prof.RestoreGETs,
					ringIdx:         -1,
				},
			}
			a.entry.Payload = a
			actors[ev.ActorID] = a
			actorList = append(actorList, a)
			openDBs++
			reservedDisk += reserved
			actualDisk += actual
			res.ColdMisses++
			res.StorePUTs++
			res.StoreGETs += int64(prof.RestoreGETs)
			latMS = prof.ColdRestoreMS
			if pol != nil {
				pol.OnAdmit(&a.entry, now)
			}
		} else if !a.entry.Open {
			if !ensureOpen(now) || !ensureDisk(growthReserve, now) {
				res.Shed429++
				continue
			}
			a.entry.Open = true
			openDBs++
			a.reservedDisk += growthReserve
			reservedDisk += growthReserve
			res.WarmReopens++
			latMS = 3.0
			if pol != nil {
				pol.OnHit(&a.entry, true, now)
			}
		} else {
			res.HotHits++
			if pol != nil {
				pol.OnHit(&a.entry, false, now)
			}
		}

		if ev.IsWrite {
			if prof.WriteBehindSec > 0 {
				latMS += 0.8
				if !a.entry.Dirty {
					a.dirtyUntil = now.Add(time.Duration(prof.WriteBehindSec * float64(time.Second)))
					a.entry.Dirty = true
					dirtyCount++
				}
			} else {
				latMS += 12.0
				res.StorePUTs++
			}
		} else {
			latMS += 0.6
		}
		a.entry.Hits++
		if a.entry.HitHint < 3 {
			a.entry.HitHint++
		}
		a.entry.LastAccess = now
		latencies = append(latencies, latMS)

		if openDBs > res.PeakOpenDBs {
			res.PeakOpenDBs = openDBs
		}
		if len(actors) > res.PeakActors {
			res.PeakActors = len(actors)
		}
	}

	if len(latencies) > 0 {
		slices.Sort(latencies)
		var sum float64
		for _, v := range latencies {
			sum += v
		}
		res.MeanMS = sum / float64(len(latencies))
		res.P50MS = simPercentile(latencies, 0.50)
		res.P95MS = simPercentile(latencies, 0.95)
		res.P99MS = simPercentile(latencies, 0.99)
	}
	okReqs := float64(max(1, res.HotHits+res.WarmReopens+res.ColdMisses))
	scale := 1_000_000.0 / okReqs
	res.R2CostPerM = (float64(res.StorePUTs)*4.50/1e6 + float64(res.StoreGETs)*0.36/1e6) * scale
	res.S3CostPerM = (float64(res.StorePUTs)*5.00/1e6 + float64(res.StoreGETs)*0.40/1e6) * scale
	return res
}

func simPercentile(sorted []float64, p float64) float64 {
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	return sorted[max(0, min(len(sorted)-1, idx))]
}

func TestControllerDimensionRoutingAndHysteresis(t *testing.T) {
	capSpec := Capacity{MaxActors: 100, MaxOpenDBs: 100, MaxDirtyActors: 50, DiskHighBytes: 1 << 30, DiskLowBytes: 700 << 20}
	cfg := Config{MemLowPct: 50, MemHighPct: 90, FDLowPct: 50, FDHighPct: 90, DiskLowPct: 60, DiskHighPct: 90, SampleK: 8}
	ctrl := NewController(capSpec, cfg)

	// High OpenDBs (95%) with low RAM (20%) and low ActualDisk (10%) MUST route ONLY to Tier 1 (0 Tier-2 evictions!).
	plan := ctrl.Evaluate(Snapshot{
		OpenDBs: 95, Actors: 95,
		ReservedDiskBytes: 900 << 20, ActualDiskBytes: 100 << 20,
		MemUsedBytes: 20, MemLimitBytes: 100, HasMem: true,
	}, OSSample{}, 15*time.Second, 30*time.Second)
	if plan.DemoteT1Budget <= 0 {
		t.Fatalf("expected Tier-1 demotion under 95%% OpenDBs, got %+v", plan)
	}
	if plan.EvictT2Budget != 0 {
		t.Fatalf("FD/reserved-disk pressure must NOT trigger Tier-2 cold evictions, got EvictT2Budget=%d", plan.EvictT2Budget)
	}

	// Sustained 90% RAM climbs to BandCritical and relaxes via 3-tick hysteresis.
	for range 12 {
		plan = ctrl.Evaluate(Snapshot{MemUsedBytes: 90, MemLimitBytes: 100, HasMem: true, Actors: 50}, OSSample{}, 15*time.Second, 30*time.Second)
	}
	if plan.Report.Band != BandCritical || !plan.DemoteAllIdleT1 || plan.EvictT2Budget == 0 {
		t.Fatalf("sustained 90%% RAM plan = %+v", plan)
	}
	for i := range 2 {
		plan = ctrl.Evaluate(Snapshot{MemUsedBytes: 10, MemLimitBytes: 100, HasMem: true, Actors: 50}, OSSample{}, 15*time.Second, 30*time.Second)
		if plan.Report.Band != BandCritical {
			t.Fatalf("tick %d dropped Critical too early: %v", i+1, plan.Report.Band)
		}
	}
	plan = ctrl.Evaluate(Snapshot{MemUsedBytes: 10, MemLimitBytes: 100, HasMem: true, Actors: 50}, OSSample{}, 15*time.Second, 30*time.Second)
	if plan.Report.Band != BandScarce {
		t.Fatalf("3rd low tick band = %v, want BandScarce", plan.Report.Band)
	}
}

func TestPolicyRegistryAndAllPoliciesInvariants(t *testing.T) {
	for _, name := range append([]string{PolicyStatic, PolicyAdaptive}, PolicyNames()...) {
		if !ValidPolicy(name) {
			t.Errorf("ValidPolicy(%q) = false", name)
		}
		if _, err := NewPolicy(name, Capacity{MaxActors: 128}, Config{}); err != nil {
			t.Errorf("NewPolicy(%q) err = %v", name, err)
		}
	}
	if ValidPolicy("bogus") {
		t.Fatal("ValidPolicy(bogus) should be false")
	}
	if _, err := NewPolicy("bogus", Capacity{MaxActors: 128}, Config{}); err == nil {
		t.Fatal("NewPolicy(bogus) should error")
	}
}

func downsampleScenario(sc simScenario, stride int) simScenario {
	if stride <= 1 || len(sc.Events) <= 4500 {
		return sc
	}
	ev := make([]simEvent, 0, (len(sc.Events)+stride-1)/stride)
	for i := 0; i < len(sc.Events); i += stride {
		ev = append(ev, sc.Events[i])
	}
	sc.Events = ev
	return sc
}

func TestEvictionSimulationMatrix(t *testing.T) {
	scenarios := buildSimScenarios()
	full := os.Getenv("EVICTION_SIM_FULL") == "1"
	if !full {
		if testing.Short() {
			scenarios = []simScenario{scenarios[0], scenarios[2], scenarios[3], scenarios[5], scenarios[7]}
		}
		for i := range scenarios {
			stride := 4
			if scenarios[i].ID == "S6" {
				stride = 2
			}
			scenarios[i] = downsampleScenario(scenarios[i], stride)
		}
	}
	policies := append([]string{PolicyStatic}, PolicyNames()...)

	type job struct{ si, pi int }
	results := make([][]simResult, len(scenarios))
	for si := range scenarios {
		results[si] = make([]simResult, len(policies))
	}
	jobs := make(chan job, len(scenarios)*len(policies))
	for si := range scenarios {
		for pi := range policies {
			jobs <- job{si, pi}
		}
	}
	close(jobs)

	var wg sync.WaitGroup
	workers := min(len(scenarios)*len(policies), max(1, runtime.GOMAXPROCS(0)))
	for range workers {
		wg.Go(func() {
			for j := range jobs {
				results[j.si][j.pi] = runProductionSim(t, scenarios[j.si], policies[j.pi])
			}
		})
	}
	wg.Wait()

	agg := make(map[string][]simResult, len(policies))
	for si, sc := range scenarios {
		if testing.Verbose() {
			fmt.Printf("\n=== %s: %s (%d reqs) ===\n", sc.ID, sc.Name, len(sc.Events))
			fmt.Printf("%-14s %7s %7s %7s %6s | %6s %6s %6s | %7s %7s | %6s %6s %5s\n",
				"Policy", "Hot%", "W+H%", "Cold%", "429%", "p50ms", "p95ms", "mean", "R2$/M", "S3$/M", "T1Dem", "T2Ev", "Flush")
		}
		for pi, p := range policies {
			r := results[si][pi]
			agg[p] = append(agg[p], r)
			if r.PeakOpenDBs > sc.Pod.MaxOpenDBs || r.PeakActors > sc.Pod.MaxActors {
				t.Fatalf("%s/%s exceeded capacity: open=%d/%d actors=%d/%d",
					sc.ID, p, r.PeakOpenDBs, sc.Pod.MaxOpenDBs, r.PeakActors, sc.Pod.MaxActors)
			}
			// Every non-static policy must achieve 0% 429s across all 8 scenarios (including S8 via early-flush!).
			if p != PolicyStatic && r.Shed429 > 0 {
				t.Errorf("%s/%s had %d unexpected 429 sheds", sc.ID, p, r.Shed429)
			}
			if testing.Verbose() {
				fmt.Printf("%-14s %6.2f%% %6.2f%% %6.2f%% %5.2f%% | %6.2f %6.2f %6.2f | $%6.2f $%6.2f | %6d %6d %5d\n",
					r.Policy, r.hotPct(), r.warmOrHotPct(), r.coldPct(), r.shedPct(),
					r.P50MS, r.P95MS, r.MeanMS, r.R2CostPerM, r.S3CostPerM,
					r.DemotionsT1, r.EvictionsT2, r.EarlyFlushes)
			}
		}
	}

	if testing.Verbose() && !testing.Short() {
		fmt.Printf("\n=== AGGREGATE ACROSS ALL %d SCENARIOS (PRODUCTION internal/eviction) ===\n", len(scenarios))
		fmt.Printf("%-14s %8s %8s %7s %9s %9s %9s %9s\n", "Policy", "AvgW+H%", "AvgCold%", "Avg429%", "AvgMeanMS", "AvgR2$/M", "AvgS3$/M", "TotT2Ev")
		for _, p := range policies {
			rs := agg[p]
			var wh, cold, shed, ms, r2, s3 float64
			var t2 int
			for _, r := range rs {
				wh += r.warmOrHotPct()
				cold += r.coldPct()
				shed += r.shedPct()
				ms += r.MeanMS
				r2 += r.R2CostPerM
				s3 += r.S3CostPerM
				t2 += r.EvictionsT2
			}
			n := float64(len(rs))
			fmt.Printf("%-14s %7.2f%% %7.2f%% %6.2f%% %9.2f $%8.2f $%8.2f %9d\n",
				p, wh/n, cold/n, shed/n, ms/n, r2/n, s3/n, t2)
		}
	}

	// Regression assertions: cost_wtinylfu and cost_s3fifo must substantially outperform static.
	if !testing.Short() {
		var staticR2, cwtR2, cs3R2 float64
		for i := range scenarios {
			staticR2 += agg[PolicyStatic][i].R2CostPerM
			cwtR2 += agg[PolicyCostWTinyLFU][i].R2CostPerM
			cs3R2 += agg[PolicyCostS3FIFO][i].R2CostPerM
		}
		if cwtR2 >= staticR2*0.72 || cs3R2 >= staticR2*0.74 {
			t.Fatalf("expected substantial R2 cost savings vs static: static=%.2f cost_wtinylfu=%.2f cost_s3fifo=%.2f",
				staticR2/8, cwtR2/8, cs3R2/8)
		}
	}
}
