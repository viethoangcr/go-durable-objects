package eviction

import "time"

// sieveTier1 provides shared O(1) SIEVE management for Tier-1 (Hot -> WarmDormant).
type sieveTier1 struct {
	t1 *sieveQueue
}

func newSieveTier1() sieveTier1 {
	return sieveTier1{t1: newSieveQueue()}
}

func (s *sieveTier1) admitT1(e *Entry) {
	e.visitedT1 = false
	s.t1.push(e)
}

func (s *sieveTier1) hitT1(e *Entry, wasWarmReopen bool) {
	if wasWarmReopen {
		e.visitedT1 = false
		s.t1.push(e)
		return
	}
	e.visitedT1 = true
}

func (s *sieveTier1) demoteT1(e *Entry) {
	s.t1.remove(e.ID)
}

func (s *sieveTier1) pickT1(now time.Time, minIdle time.Duration, eligible func(*Entry) bool) *Entry {
	return s.t1.evict(
		func(e *Entry) bool { return canDemoteT1(e, now, minIdle, eligible) },
		func(e *Entry) bool { return e.visitedT1 },
		func(e *Entry) { e.visitedT1 = false },
	)
}

// sievePolicy implements SIEVE (Zhang et al., NSDI '24) on both Tier 1 and
// Tier 2.
//
// ELI5: Line all actors up once in arrival order. Every use sticks a
// "visited" Post-it on the actor. The eviction hand sweeps from the oldest end:
// when it finds a note it peels it off (second chance) and keeps walking; the
// first actor with no note gets evicted.
type sievePolicy struct {
	sieveTier1
	t2 *sieveQueue
}

func newSIEVE() Policy {
	return &sievePolicy{
		sieveTier1: newSieveTier1(),
		t2:         newSieveQueue(),
	}
}

func (p *sievePolicy) Name() string { return PolicySIEVE }

func (p *sievePolicy) OnAdmit(e *Entry, _ time.Time) {
	p.admitT1(e)
	e.visitedT2 = false
	p.t2.push(e)
}

func (p *sievePolicy) OnHit(e *Entry, wasWarmReopen bool, _ time.Time) {
	p.hitT1(e, wasWarmReopen)
	e.visitedT2 = true
}

func (p *sievePolicy) OnDemoteT1(e *Entry, _ time.Time) { p.demoteT1(e) }

func (p *sievePolicy) OnEvictT2(e *Entry, _ time.Time) {
	p.demoteT1(e)
	p.t2.remove(e.ID)
}

func (p *sievePolicy) PickVictimT1(now time.Time, minIdle time.Duration, eligible func(*Entry) bool) *Entry {
	return p.pickT1(now, minIdle, eligible)
}

func (p *sievePolicy) PickVictimT2(now time.Time, minIdle time.Duration, _ bool, eligible func(*Entry) bool) *Entry {
	// Prefer already-WarmDormant actors over Hot open actors.
	if v := p.t2.evict(
		func(e *Entry) bool { return !e.Open && canEvictT2(e, now, minIdle, eligible) },
		func(e *Entry) bool { return e.visitedT2 },
		func(e *Entry) { e.visitedT2 = false },
	); v != nil {
		return v
	}
	return p.t2.evict(
		func(e *Entry) bool { return canEvictT2(e, now, minIdle, eligible) },
		func(e *Entry) bool { return e.visitedT2 },
		func(e *Entry) { e.visitedT2 = false },
	)
}
