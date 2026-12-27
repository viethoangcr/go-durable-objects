package actor

import (
	"cmp"
	"hash/maphash"
	"slices"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/eviction"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

// EvictionConfig selects the idle-actor eviction algorithm and tunes pressure
// watermarks, sampling, and cold-restore concurrency.
type EvictionConfig struct {
	// Policy selects the idle-actor eviction algorithm: "static" (default),
	// "adaptive" (alias for "cost_wtinylfu"), "sieve", "s3fifo", "wtinylfu",
	// "hyperbolic", "gdsf", "cost_s3fifo", or "cost_wtinylfu".
	Policy string
	// MaxConcurrentRestores bounds simultaneous Stage-1 cold activations in
	// non-static eviction modes (0 defaults to max(16, MaxOpenDBs/4) for
	// non-static policies and unlimited in static mode).
	MaxConcurrentRestores int

	MemLowPct, MemHighPct   int
	FDLowPct, FDHighPct     int
	DiskLowPct, DiskHighPct int
	SampleK                 int
	// AbundantEvictAge overrides the 60m default idle eviction floor in
	// non-static policies when not under pressure (0 keeps the 60m floor).
	AbundantEvictAge time.Duration

	// Optional hooks for deterministic unit testing; nil uses OS samplers.
	SampleMem func() (used, limit int64, ok bool)
	SampleFD  func() (open, limit int, ok bool)
	Now       func() time.Time
}

func (c EvictionConfig) toInternal() eviction.Config {
	return eviction.Config{
		MemLowPct:        c.MemLowPct,
		MemHighPct:       c.MemHighPct,
		FDLowPct:         c.FDLowPct,
		FDHighPct:        c.FDHighPct,
		DiskLowPct:       c.DiskLowPct,
		DiskHighPct:      c.DiskHighPct,
		SampleK:          c.SampleK,
		AbundantEvictAge: c.AbundantEvictAge,
		SampleMem:        c.SampleMem,
		SampleFD:         c.SampleFD,
		Now:              c.Now,
	}
}

const adaptiveRestoreDefault = 16 << 20

func (m *Manager) evictionNow() time.Time {
	if m.evictCtrl != nil {
		return m.evictCtrl.Now()
	}
	return time.Now()
}

func (m *Manager) actorEvictID(key Key) uint64 {
	var h maphash.Hash
	h.SetSeed(m.evictSeed)
	h.WriteString(key.Namespace)
	_ = h.WriteByte(0)
	h.WriteString(key.ID)
	return h.Sum64()
}

func (a *instance) setActualDiskLocked(n int64) {
	if n < 0 {
		n = 0
	}
	a.m.actualDisk += n - a.actualDisk
	a.actualDisk = n
	a.evictEntry.ActualDiskBytes = n
}

func (m *Manager) evictionSnapshotLocked(now time.Time) eviction.Snapshot {
	return eviction.Snapshot{
		Now:               now,
		Actors:            len(m.actors),
		OpenDBs:           m.open,
		DirtyActors:       int(m.dirtyActors.Load()),
		ReservedDiskBytes: m.disk,
		ActualDiskBytes:   m.actualDisk,
	}
}

func (m *Manager) pickVictimLocked(openOnly bool, minAge time.Duration, diskPressure bool, now time.Time) *instance {
	return m.pickVictimFilterLocked(openOnly, minAge, diskPressure, now, nil)
}

func (m *Manager) pickVictimFilterLocked(
	openOnly bool,
	minAge time.Duration,
	diskPressure bool,
	now time.Time,
	extra func(*instance) bool,
) *instance {
	var e *eviction.Entry
	if openOnly {
		e = m.evictPolicy.PickVictimT1(now, minAge, func(e *eviction.Entry) bool {
			a := e.Payload.(*instance)
			return a.idle() && a.open && (extra == nil || extra(a))
		})
	} else {
		e = m.evictPolicy.PickVictimT2(now, minAge, diskPressure, func(e *eviction.Entry) bool {
			a := e.Payload.(*instance)
			return a.evictable() && (extra == nil || extra(a))
		})
	}
	if e == nil {
		return nil
	}
	return e.Payload.(*instance)
}

func (m *Manager) triggerEarlyFlushLocked(budget int) int {
	if budget <= 0 {
		return 0
	}
	var dirty []*instance
	for _, a := range m.actors {
		if !a.closed && !a.closing && a.dirty.Load() {
			dirty = append(dirty, a)
		}
	}
	if len(dirty) == 0 {
		return 0
	}
	slices.SortFunc(dirty, func(a, b *instance) int {
		return cmp.Compare(a.dirtySince.Load(), b.dirtySince.Load())
	})
	n := min(budget, len(dirty))
	for i := range n {
		dirty[i].requestEarlyFlush()
	}
	return n
}

func (m *Manager) sweepAdaptiveLocked(now time.Time, sample eviction.OSSample) eviction.SweepPlan {
	plan := m.evictCtrl.Evaluate(m.evictionSnapshotLocked(now), sample, m.opts.Cache.IdleDBClose, m.opts.Cache.IdleEvict)
	r := plan.Report
	telemetry.PressureScore.WithLabelValues("mem").Set(r.Mem)
	telemetry.PressureScore.WithLabelValues("disk").Set(r.Disk)
	telemetry.PressureScore.WithLabelValues("fd").Set(r.FD)
	telemetry.PressureScore.WithLabelValues("actors").Set(r.Actors)
	telemetry.PressureScore.WithLabelValues("dirty").Set(r.Dirty)
	telemetry.PressureScore.WithLabelValues("composite").Set(r.Composite)
	telemetry.EvictionBand.Set(float64(r.Band))
	telemetry.ResidentActors.Set(float64(len(m.actors)))
	m.lastBand.Store(int32(r.Band))

	if plan.EarlyFlushBudget > 0 {
		m.triggerEarlyFlushLocked(plan.EarlyFlushBudget)
	}
	if plan.DemoteAllIdleT1 {
		for _, a := range m.actors {
			if a.idle() && a.open {
				a.requestClose()
			}
		}
	} else if plan.DemoteT1Budget > 0 {
		for range plan.DemoteT1Budget {
			v := m.pickVictimLocked(true, plan.DemoteT1MinIdle, false, now)
			if v == nil {
				break
			}
			v.requestClose()
		}
	}
	if plan.EvictT2Budget > 0 {
		for range plan.EvictT2Budget {
			v := m.pickVictimLocked(false, plan.EvictT2MinIdle, plan.DiskBoundT2, now)
			if v == nil {
				break
			}
			m.evictIdleLocked(v)
		}
	}
	if plan.AbundantSweep {
		for _, a := range m.actors {
			if !a.idle() {
				continue
			}
			age := now.Sub(a.last)
			evictAge := plan.AbundantEvictAge
			if a.def.IdleTTL > 0 && a.def.IdleTTL < evictAge {
				evictAge = a.def.IdleTTL
			}
			if age >= evictAge && a.hub.empty() {
				m.evictIdleLocked(a)
			} else if a.open && age >= plan.AbundantHotIdle {
				a.requestClose()
			}
		}
	} else {
		for _, a := range m.actors {
			if a.def.IdleTTL > 0 && a.evictable() && now.Sub(a.last) >= a.def.IdleTTL {
				m.evictIdleLocked(a)
			}
		}
	}
	return plan
}

// PressureBand returns the most recently sampled adaptive eviction band
// (0=abundant, 1=elevated, 2=scarce, 3=critical). Static mode returns 0.
func (m *Manager) PressureBand() int {
	return int(m.lastBand.Load())
}

// Saturated reports whether the most recently sampled adaptive eviction band
// is BandScarce or higher, indicating the pod should shed new cold placements
// and handoffs to healthier peers.
func (m *Manager) Saturated() bool {
	return eviction.Band(m.lastBand.Load()) >= eviction.BandScarce
}

func (m *Manager) evictIdleLocked(a *instance) {
	a.releasing.Store(true)
	a.drain()
	telemetry.ActorDemotions.WithLabelValues("warm_to_evicted").Inc()
}

func (m *Manager) recordKnownSizeLocked(key Key, size int64) {
	if size <= 0 || m.lastKnownSize == nil {
		return
	}
	maxEntries := max(4096, 4*m.opts.Cache.MaxActors)
	if _, exists := m.lastKnownSize[key]; !exists && len(m.lastKnownSize) >= maxEntries {
		for k := range m.lastKnownSize {
			delete(m.lastKnownSize, k)
			break
		}
	}
	m.lastKnownSize[key] = size
}
