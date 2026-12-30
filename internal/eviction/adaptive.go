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

	wTinyDefaultMaxActors = 256
	wTinyWindowPct        = 10
	wTinyProtectedPct     = 80
	wTinyMinWindowCap     = 4
	wTinyMinProtectedCap  = 16
	wTinyBaseFrequency    = 1.0
	wTinyOpenWeight       = 2.0
	wTinyCostRNGSeedA     = 444
	wTinyCostRNGSeedB     = 555
)

// adaptivePolicy implements SIEVE on Tier 1 + W-TinyLFU (Einziger et al. /
// Caffeine) on Tier 2: 4-bit Count-Min Sketch + Window LRU (10%) + SLRU
// (Probation 20% / Protected 80%). While actual disk bytes are the binding
// resource, Tier 2 samples for the lowest cost-per-MiB density instead.
//
// ELI5: New actors enter a tiny foyer (Window LRU) that feeds a main lounge
// split into probation and protected VIP areas. A small pocket tally sheet
// (Count-Min Sketch) remembers rough visit counts even after actors leave and
// halves old counts periodically. When full, the bouncer compares the oldest
// foyer guest with the oldest probation guest and evicts the one with the lower
// tally; probation guests with hits graduate to protected. When real on-disk
// bytes get tight, the bouncer samples a few actors and evicts the one with the
// lowest (tally * restore cost) per actual MiB, so huge low-value DBs never
// crowd out many hot small or expensive-to-restore actors.
type adaptivePolicy struct {
	sieveTier1
	cms       *countMinSketch
	window    *list.List
	probation *list.List
	protected *list.List
	nodes     map[uint64]*list.Element
	winCap    int
	protCap   int

	ring    entryRing
	sampleK int
	rng     *rand.Rand
}

func newAdaptive(maxActors, sampleK int) Policy {
	if maxActors <= 0 {
		maxActors = wTinyDefaultMaxActors
	}
	winCap := max(wTinyMinWindowCap, maxActors*wTinyWindowPct/100)
	protCap := max(wTinyMinProtectedCap, (maxActors-winCap)*wTinyProtectedPct/100)
	return &adaptivePolicy{
		sieveTier1: newSieveTier1(),
		cms:        newCountMinSketch(maxActors),
		window:     list.New(),
		probation:  list.New(),
		protected:  list.New(),
		nodes:      make(map[uint64]*list.Element),
		winCap:     winCap,
		protCap:    protCap,
		sampleK:    max(minCostSampleK, sampleK),
		rng:        rand.New(rand.NewPCG(wTinyCostRNGSeedA, wTinyCostRNGSeedB)),
	}
}

func (p *adaptivePolicy) Name() string { return PolicyAdaptive }

func (p *adaptivePolicy) listFor(kind uint8) *list.List {
	switch kind {
	case queueWindow:
		return p.window
	case queueProbation:
		return p.probation
	default:
		return p.protected
	}
}

func (p *adaptivePolicy) OnAdmit(e *Entry, _ time.Time) {
	p.ring.add(e)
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

func (p *adaptivePolicy) OnHit(e *Entry, wasWarmReopen bool, _ time.Time) {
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

func (p *adaptivePolicy) OnDemoteT1(e *Entry, _ time.Time) { p.demoteT1(e) }

func (p *adaptivePolicy) OnEvictT2(e *Entry, _ time.Time) {
	p.demoteT1(e)
	if el, ok := p.nodes[e.ID]; ok {
		p.listFor(e.queueKind).Remove(el)
		delete(p.nodes, e.ID)
	}
	p.ring.remove(e)
}

func (p *adaptivePolicy) PickVictimT1(now time.Time, minIdle time.Duration, eligible func(*Entry) bool) *Entry {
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

func (p *adaptivePolicy) PickVictimT2(now time.Time, minIdle time.Duration, diskPressure bool, eligible func(*Entry) bool) *Entry {
	if diskPressure {
		if v := p.ring.sampleMin(
			p.rng, p.sampleK,
			func(e *Entry) bool { return canEvictT2(e, now, minIdle, eligible) },
			p.costDensity,
		); v != nil {
			return v
		}
	}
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

// costDensity is the value of keeping e per MiB on disk. Open actors count double.
func (p *adaptivePolicy) costDensity(e *Entry) float64 {
	freq := wTinyBaseFrequency + float64(p.cms.est(e.ID))
	dens := (freq * restoreCostScore(e)) / actualDiskMB(e)
	if e.Open {
		dens *= wTinyOpenWeight
	}
	return dens
}
