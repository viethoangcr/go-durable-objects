package eviction

import "time"

// staticPolicy implements the legacy fixed-timer policy. The actor runtime
// drives IdleDBClose and IdleEvict sweeps; this policy only tracks resident
// entries and picks the oldest eligible victim.
//
// ELI5: Every binder gets two egg timers: after 15 seconds untouched it goes on
// the bookshelf (WarmDormant); after 30 seconds untouched it is boxed up and
// shipped to the warehouse (Evicted)—even if the office is empty. If space runs
// out early, evict whichever binder sat untouched the longest.
type staticPolicy struct {
	ring entryRing
}

func newStatic() Policy {
	return &staticPolicy{}
}

func (*staticPolicy) Name() string { return PolicyStatic }

func (p *staticPolicy) OnAdmit(e *Entry, _ time.Time) { p.ring.add(e) }

func (*staticPolicy) OnHit(*Entry, bool, time.Time) {}

func (*staticPolicy) OnDemoteT1(*Entry, time.Time) {}

func (p *staticPolicy) OnEvictT2(e *Entry, _ time.Time) { p.ring.remove(e) }

func (p *staticPolicy) PickVictimT1(now time.Time, minIdle time.Duration, eligible func(*Entry) bool) *Entry {
	return p.ring.oldest(func(e *Entry) bool {
		return canDemoteT1(e, now, minIdle, eligible)
	})
}

func (p *staticPolicy) PickVictimT2(now time.Time, minIdle time.Duration, _ bool, eligible func(*Entry) bool) *Entry {
	return p.ring.oldest(func(e *Entry) bool {
		return canEvictT2(e, now, minIdle, eligible)
	})
}
