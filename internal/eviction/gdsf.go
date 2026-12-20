package eviction

import (
	"math"
	"math/rand/v2"
	"time"
)

const (
	gdsfT1HalfLifeS = 60.0
	gdsfT2HalfLifeS = 90.0
)

// gdsfPolicy implements fixed FaasCache GDSF v2 (Fuerst & Sharma, ASPLOS '21):
//   - Actual on-disk DB size (ActualDiskBytes), NEVER transient GrowthReserveBytes
//     (fixes PR #32's 32x Hot-vs-WarmDormant score inversion).
//   - Single EWMA decay + logical eviction clock (no double exponential decay).
//   - Ghost key history boosts returning actors on re-activation.
//   - O(k) randomized sampling over entryRing.
type gdsfPolicy struct {
	ring    entryRing
	ghost   *ghostFIFO
	clockT2 float64
	sampleK int
	rng     *rand.Rand
}

func newGDSF(maxActors, sampleK int) Policy {
	return &gdsfPolicy{
		ghost:   newGhostFIFO(max(64, maxActors*2)),
		sampleK: max(8, sampleK),
		rng:     rand.New(rand.NewPCG(123, 456)),
	}
}

func (p *gdsfPolicy) Name() string { return PolicyGDSF }

func (p *gdsfPolicy) touch(e *Entry, now time.Time, ghostBoost bool) {
	if !e.rateAt.IsZero() {
		if dt := now.Sub(e.rateAt).Seconds(); dt > 0 {
			e.rate *= math.Exp(-math.Ln2 * dt / gdsfT2HalfLifeS)
		}
	}
	inc := 1.0
	if ghostBoost {
		inc = 2.0
		if e.HitHint < 2 {
			e.HitHint = 2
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
	if e.HitHint <= 1 {
		rate *= 0.25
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
	if e.HitHint <= 1 {
		val *= 0.25
	}
	sc := p.clockT2*0.1 + val
	if e.Open {
		// Prefer evicting already-WarmDormant actors over Hot open actors.
		sc *= 2.0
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
type hyperbolicPolicy struct {
	ring    entryRing
	sampleK int
	rng     *rand.Rand
}

func newHyperbolic(sampleK int) Policy {
	return &hyperbolicPolicy{
		sampleK: max(8, sampleK),
		rng:     rand.New(rand.NewPCG(77, 88)),
	}
}

func (p *hyperbolicPolicy) Name() string                    { return PolicyHyperbolic }
func (p *hyperbolicPolicy) OnAdmit(e *Entry, _ time.Time)   { p.ring.add(e) }
func (p *hyperbolicPolicy) OnHit(*Entry, bool, time.Time)   {}
func (p *hyperbolicPolicy) OnDemoteT1(*Entry, time.Time)    {}
func (p *hyperbolicPolicy) OnEvictT2(e *Entry, _ time.Time) { p.ring.remove(e) }

func (p *hyperbolicPolicy) score(e *Entry, now time.Time, t1 bool) float64 {
	age := max(1.0, now.Sub(e.AdmitTime).Seconds())
	hits := max(1.0, float64(e.Hits))
	if t1 {
		idle := max(0.5, now.Sub(e.LastAccess).Seconds())
		return hits / (0.5*age + 0.5*idle)
	}
	sc := (hits * restoreCostScore(e)) / (age * actualDiskMB(e))
	if e.Open {
		sc *= 2.0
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
