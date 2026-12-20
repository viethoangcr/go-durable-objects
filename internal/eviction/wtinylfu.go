package eviction

import (
	"container/list"
	"math/rand/v2"
	"time"
)

const (
	queueWindow    uint8 = 0
	queueProbation uint8 = 1
	queueProtected uint8 = 2
)

// wTinyLFUPolicy implements SIEVE on Tier 1 + W-TinyLFU (Einziger et al. /
// Caffeine) on Tier 2: 4-bit Count-Min Sketch + Window LRU (10%) + SLRU
// (Probation 20% / Protected 80%).
type wTinyLFUPolicy struct {
	sieveTier1
	cms       *countMinSketch
	window    *list.List
	probation *list.List
	protected *list.List
	nodes     map[uint64]*list.Element
	winCap    int
	protCap   int
}

func newWTinyLFU(maxActors int) *wTinyLFUPolicy {
	if maxActors <= 0 {
		maxActors = 256
	}
	winCap := max(4, maxActors/10)
	protCap := max(16, (maxActors-winCap)*8/10)
	return &wTinyLFUPolicy{
		sieveTier1: newSieveTier1(),
		cms:        newCountMinSketch(maxActors),
		window:     list.New(),
		probation:  list.New(),
		protected:  list.New(),
		nodes:      make(map[uint64]*list.Element),
		winCap:     winCap,
		protCap:    protCap,
	}
}

func (p *wTinyLFUPolicy) Name() string { return PolicyWTinyLFU }

func (p *wTinyLFUPolicy) listFor(kind uint8) *list.List {
	switch kind {
	case queueWindow:
		return p.window
	case queueProbation:
		return p.probation
	default:
		return p.protected
	}
}

func (p *wTinyLFUPolicy) OnAdmit(e *Entry, _ time.Time) {
	p.admitT1(e)
	p.cms.inc(e.ID)
	e.queueKind = queueWindow
	p.nodes[e.ID] = p.window.PushFront(e)
	if p.window.Len() > p.winCap {
		candEl := p.window.Back()
		cand := candEl.Value.(*Entry)
		p.window.Remove(candEl)
		cand.queueKind = queueProbation
		p.nodes[cand.ID] = p.probation.PushFront(cand)
	}
}

func (p *wTinyLFUPolicy) OnHit(e *Entry, wasWarmReopen bool, _ time.Time) {
	p.hitT1(e, wasWarmReopen)
	p.cms.inc(e.ID)
	el, ok := p.nodes[e.ID]
	if !ok {
		return
	}
	switch e.queueKind {
	case queueWindow:
		p.window.MoveToFront(el)
	case queueProbation:
		p.probation.Remove(el)
		e.queueKind = queueProtected
		p.nodes[e.ID] = p.protected.PushFront(e)
		if p.protected.Len() > p.protCap {
			demEl := p.protected.Back()
			dem := demEl.Value.(*Entry)
			p.protected.Remove(demEl)
			dem.queueKind = queueProbation
			p.nodes[dem.ID] = p.probation.PushFront(dem)
		}
	case queueProtected:
		p.protected.MoveToFront(el)
	}
}

func (p *wTinyLFUPolicy) OnDemoteT1(e *Entry, _ time.Time) { p.demoteT1(e) }

func (p *wTinyLFUPolicy) OnEvictT2(e *Entry, _ time.Time) {
	p.demoteT1(e)
	if el, ok := p.nodes[e.ID]; ok {
		p.listFor(e.queueKind).Remove(el)
		delete(p.nodes, e.ID)
	}
}

func (p *wTinyLFUPolicy) PickVictimT1(now time.Time, minIdle time.Duration, eligible func(*Entry) bool) *Entry {
	return p.pickT1(now, minIdle, eligible)
}

func oldestEligibleIn(ll *list.List, now time.Time, minIdle time.Duration, eligible func(*Entry) bool) *Entry {
	for el := ll.Back(); el != nil; el = el.Prev() {
		e := el.Value.(*Entry)
		if canEvictT2(e, now, minIdle, eligible) {
			return e
		}
	}
	return nil
}

func (p *wTinyLFUPolicy) PickVictimT2(now time.Time, minIdle time.Duration, _ bool, eligible func(*Entry) bool) *Entry {
	candW := oldestEligibleIn(p.window, now, minIdle, eligible)
	candP := oldestEligibleIn(p.probation, now, minIdle, eligible)
	if candW != nil && candP != nil {
		if p.cms.est(candW.ID) <= p.cms.est(candP.ID) {
			return candW
		}
		return candP
	}
	if candP != nil {
		return candP
	}
	if candW != nil {
		return candW
	}
	return oldestEligibleIn(p.protected, now, minIdle, eligible)
}

// costWTinyLFUPolicy extends wTinyLFUPolicy with CMS-weighted cost-per-MiB
// density selection whenever actual disk bytes are the binding resource.
type costWTinyLFUPolicy struct {
	*wTinyLFUPolicy
	ring    entryRing
	sampleK int
	rng     *rand.Rand
}

func newCostWTinyLFU(maxActors, sampleK int) Policy {
	return &costWTinyLFUPolicy{
		wTinyLFUPolicy: newWTinyLFU(maxActors),
		sampleK:        max(16, sampleK),
		rng:            rand.New(rand.NewPCG(444, 555)),
	}
}

func (p *costWTinyLFUPolicy) Name() string { return PolicyCostWTinyLFU }

func (p *costWTinyLFUPolicy) OnAdmit(e *Entry, now time.Time) {
	p.wTinyLFUPolicy.OnAdmit(e, now)
	p.ring.add(e)
}

func (p *costWTinyLFUPolicy) OnEvictT2(e *Entry, now time.Time) {
	p.wTinyLFUPolicy.OnEvictT2(e, now)
	p.ring.remove(e)
}

func (p *costWTinyLFUPolicy) PickVictimT2(now time.Time, minIdle time.Duration, diskPressure bool, eligible func(*Entry) bool) *Entry {
	if diskPressure {
		if v := p.ring.sampleMin(
			p.rng, p.sampleK,
			func(e *Entry) bool { return canEvictT2(e, now, minIdle, eligible) },
			func(e *Entry) float64 {
				freq := 1.0 + float64(p.cms.est(e.ID))
				dens := (freq * restoreCostScore(e)) / actualDiskMB(e)
				if e.Open {
					dens *= 2.0
				}
				return dens
			},
		); v != nil {
			return v
		}
	}
	return p.wTinyLFUPolicy.PickVictimT2(now, minIdle, diskPressure, eligible)
}
