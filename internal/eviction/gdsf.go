package eviction

import (
	"math"
	"math/rand/v2"
	"time"
)

const (
	gdsfT1HalfLifeS        = 60.0
	gdsfT2HalfLifeS        = 90.0
	gdsfGhostMinCapacity   = 64
	gdsfGhostCapacityScale = 2
	gdsfBaseHitRate        = 1.0
	gdsfGhostBoost         = 2.0
	gdsfOneHitPenalty      = 0.25
	gdsfOpenWeight         = 2.0
	gdsfClockWeight        = 0.1
	gdsfMinSampleK         = 8
	gdsfRNGSeedA           = 123
	gdsfRNGSeedB           = 456
	hyperbolicRNGSeedA     = 77
	hyperbolicRNGSeedB     = 88

	hitHintOneHitMax  = 1
	hitHintGhostBoost = 2

	hyperbolicMinAgeS         = 1.0
	hyperbolicMinHits         = 1.0
	hyperbolicMinIdleS        = 0.5
	hyperbolicTier1AgeWeight  = 0.5
	hyperbolicTier1IdleWeight = 0.5
	hyperbolicOpenWeight      = 2.0
)

// gdsfPolicy implements fixed FaasCache GDSF v2 (Fuerst & Sharma, ASPLOS '21):
//   - Actual on-disk DB size (ActualDiskBytes), NEVER transient GrowthReserveBytes
//     (fixes PR #32's 32x Hot-vs-WarmDormant score inversion).
//   - Single EWMA decay + logical eviction clock (no double exponential decay).
//   - Ghost key history boosts returning actors on re-activation.
//   - O(k) randomized sampling over entryRing.
//
// ELI5: Give each binder a fading recent-hit speed and a shipping-cost sticker
// (restore latency + GETs). Value per shelf inch is
// (speed * shipping cost) / actual thickness. One-hit wonders get a 0.25x
// discount, returning ghost actors get a 2x boost, and we sample k actors and
// evict the lowest score.
type gdsfPolicy struct {
	ring    entryRing
	ghost   *ghostFIFO
	clockT2 float64
	sampleK int
	rng     *rand.Rand
}

func newGDSF(maxActors, sampleK int) Policy {
	return &gdsfPolicy{
		ghost:   newGhostFIFO(max(gdsfGhostMinCapacity, maxActors*gdsfGhostCapacityScale)),
		sampleK: max(gdsfMinSampleK, sampleK),
		rng:     rand.New(rand.NewPCG(gdsfRNGSeedA, gdsfRNGSeedB)),
	}
}

func (p *gdsfPolicy) Name() string { return PolicyGDSF }

func (p *gdsfPolicy) touch(e *Entry, now time.Time, ghostBoost bool) {
	if !e.rateAt.IsZero() {
		if dt := now.Sub(e.rateAt).Seconds(); dt > 0 {
			e.rate *= math.Exp(-math.Ln2 * dt / gdsfT2HalfLifeS)
		}
	}
	inc := gdsfBaseHitRate
	if ghostBoost {
		inc = gdsfGhostBoost
		if e.HitHint < hitHintGhostBoost {
			e.HitHint = hitHintGhostBoost
		}
	}
	e.rate += inc
	e.rateAt = now
	e.priority = p.clockT2 + (e.rate*restoreCostScore(e))/actualDiskMB(e)
}

func (p *gdsfPolicy) OnAdmit(e *Entry, now time.Time) {
	p.ring.add(e)
	boost := p.ghost.has(e.ID)
	if boost {
		p.ghost.remove(e.ID)
	}
	p.touch(e, now, boost)
}

func (p *gdsfPolicy) OnHit(e *Entry, _ bool, now time.Time) {
	p.touch(e, now, false)
}

func (p *gdsfPolicy) OnDemoteT1(*Entry, time.Time) {}

func (p *gdsfPolicy) OnEvictT2(e *Entry, _ time.Time) {
	if e.priority > p.clockT2 {
		p.clockT2 = e.priority
	}
	p.ghost.add(e.ID)
	p.ring.remove(e)
}

func (p *gdsfPolicy) scoreT1(e *Entry, now time.Time) float64 {
	rate := e.rate
	if !e.rateAt.IsZero() {
		if dt := now.Sub(e.rateAt).Seconds(); dt > 0 {
			rate *= math.Exp(-math.Ln2 * dt / gdsfT1HalfLifeS)
		}
	}
	if e.HitHint <= hitHintOneHitMax {
		rate *= gdsfOneHitPenalty
	}
	return rate
}

func (p *gdsfPolicy) scoreT2(e *Entry, now time.Time) float64 {
	rate := e.rate
	if !e.rateAt.IsZero() {
		if dt := now.Sub(e.rateAt).Seconds(); dt > 0 {
			rate *= math.Exp(-math.Ln2 * dt / gdsfT2HalfLifeS)
		}
	}
	val := (rate * restoreCostScore(e)) / actualDiskMB(e)
	if e.HitHint <= hitHintOneHitMax {
		val *= gdsfOneHitPenalty
	}
	sc := p.clockT2*gdsfClockWeight + val
	if e.Open {
		// Prefer evicting already-WarmDormant actors over Hot open actors.
		sc *= gdsfOpenWeight
	}
	return sc
}

func (p *gdsfPolicy) PickVictimT1(now time.Time, minIdle time.Duration, eligible func(*Entry) bool) *Entry {
	return p.ring.sampleMin(
		p.rng, p.sampleK,
		func(e *Entry) bool { return canDemoteT1(e, now, minIdle, eligible) },
		func(e *Entry) float64 { return p.scoreT1(e, now) },
	)
}

func (p *gdsfPolicy) PickVictimT2(now time.Time, minIdle time.Duration, _ bool, eligible func(*Entry) bool) *Entry {
	return p.ring.sampleMin(
		p.rng, p.sampleK,
		func(e *Entry) bool { return canEvictT2(e, now, minIdle, eligible) },
		func(e *Entry) float64 { return p.scoreT2(e, now) },
	)
}

// hyperbolicPolicy implements Hyperbolic / LHD Caching (Blankstein et al.
// USENIX ATC '17; Beckmann et al. NSDI '18): parameter-free O(k)-sampled
// expected cost-density `(hits * restoreCost) / (age * actualDiskMB)`.
//
// ELI5: Sample a few binders and compute a simple batting average:
// (times opened * cost to ship back) / (age on shelf * how heavy it is).
// Evict the lowest score. This needs no tuning knobs but can overvalue
// brand-new one-shot actors because their age divisor is tiny.
type hyperbolicPolicy struct {
	ring    entryRing
	sampleK int
	rng     *rand.Rand
}

func newHyperbolic(sampleK int) Policy {
	return &hyperbolicPolicy{
		sampleK: max(gdsfMinSampleK, sampleK),
		rng:     rand.New(rand.NewPCG(hyperbolicRNGSeedA, hyperbolicRNGSeedB)),
	}
}

func (p *hyperbolicPolicy) Name() string                    { return PolicyHyperbolic }
func (p *hyperbolicPolicy) OnAdmit(e *Entry, _ time.Time)   { p.ring.add(e) }
func (p *hyperbolicPolicy) OnHit(*Entry, bool, time.Time)   {}
func (p *hyperbolicPolicy) OnDemoteT1(*Entry, time.Time)    {}
func (p *hyperbolicPolicy) OnEvictT2(e *Entry, _ time.Time) { p.ring.remove(e) }

func (p *hyperbolicPolicy) score(e *Entry, now time.Time, t1 bool) float64 {
	age := max(hyperbolicMinAgeS, now.Sub(e.AdmitTime).Seconds())
	hits := max(hyperbolicMinHits, float64(e.Hits))
	if t1 {
		idle := max(hyperbolicMinIdleS, now.Sub(e.LastAccess).Seconds())
		return hits / (hyperbolicTier1AgeWeight*age + hyperbolicTier1IdleWeight*idle)
	}
	sc := (hits * restoreCostScore(e)) / (age * actualDiskMB(e))
	if e.Open {
		sc *= hyperbolicOpenWeight
	}
	return sc
}

func (p *hyperbolicPolicy) PickVictimT1(now time.Time, minIdle time.Duration, eligible func(*Entry) bool) *Entry {
	return p.ring.sampleMin(
		p.rng, p.sampleK,
		func(e *Entry) bool { return canDemoteT1(e, now, minIdle, eligible) },
		func(e *Entry) float64 { return p.score(e, now, true) },
	)
}

func (p *hyperbolicPolicy) PickVictimT2(now time.Time, minIdle time.Duration, _ bool, eligible func(*Entry) bool) *Entry {
	return p.ring.sampleMin(
		p.rng, p.sampleK,
		func(e *Entry) bool { return canEvictT2(e, now, minIdle, eligible) },
		func(e *Entry) float64 { return p.score(e, now, false) },
	)
}
