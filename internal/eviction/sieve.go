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
