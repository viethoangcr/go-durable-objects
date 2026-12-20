package eviction

import (
	"container/list"
	"math/rand/v2"
	"time"
)

// s3fifoPolicy implements SIEVE on Tier 1 + S3-FIFO (Yang et al., SOSP '23) on
// Tier 2: Small probationary FIFO S (10%), Main protected FIFO M (90%), Ghost
// key-only FIFO G (from S evictions only), and 2-bit saturating frequency.
type s3fifoPolicy struct {
	sieveTier1
	sQ     *list.List
	mQ     *list.List
	sNodes map[uint64]*list.Element
	mNodes map[uint64]*list.Element
	ghost  *ghostFIFO
	sCap   int
}

func newS3FIFO(maxActors int) *s3fifoPolicy {
	if maxActors <= 0 {
		maxActors = 256
	}
	return &s3fifoPolicy{
		sieveTier1: newSieveTier1(),
		sQ:         list.New(),
		mQ:         list.New(),
		sNodes:     make(map[uint64]*list.Element),
		mNodes:     make(map[uint64]*list.Element),
		ghost:      newGhostFIFO(maxActors),
		sCap:       max(4, maxActors/10),
	}
}

func (p *s3fifoPolicy) Name() string { return PolicyS3FIFO }

func (p *s3fifoPolicy) OnAdmit(e *Entry, _ time.Time) {
	p.admitT1(e)
	e.freqS3 = 0
	if p.ghost.has(e.ID) {
		p.ghost.remove(e.ID)
		e.inMainS3 = true
		p.mNodes[e.ID] = p.mQ.PushFront(e)
	} else {
		e.inMainS3 = false
		p.sNodes[e.ID] = p.sQ.PushFront(e)
	}
}

func (p *s3fifoPolicy) OnHit(e *Entry, wasWarmReopen bool, _ time.Time) {
	p.hitT1(e, wasWarmReopen)
	if e.freqS3 < 3 {
		e.freqS3++
	}
}

func (p *s3fifoPolicy) OnDemoteT1(e *Entry, _ time.Time) { p.demoteT1(e) }

func (p *s3fifoPolicy) OnEvictT2(e *Entry, _ time.Time) {
	p.demoteT1(e)
	if el, ok := p.sNodes[e.ID]; ok {
		p.sQ.Remove(el)
		delete(p.sNodes, e.ID)
		// S3-FIFO invariant: only evictions from S enter the Ghost queue G.
		p.ghost.add(e.ID)
	}
	if el, ok := p.mNodes[e.ID]; ok {
		p.mQ.Remove(el)
		delete(p.mNodes, e.ID)
	}
}

func (p *s3fifoPolicy) PickVictimT1(now time.Time, minIdle time.Duration, eligible func(*Entry) bool) *Entry {
	return p.pickT1(now, minIdle, eligible)
}

func (p *s3fifoPolicy) evictFromS(now time.Time, minIdle time.Duration, eligible func(*Entry) bool) *Entry {
	limit := p.sQ.Len() + 1
	for range limit {
		back := p.sQ.Back()
		if back == nil {
			return nil
		}
		e := back.Value.(*Entry)
		if !canEvictT2(e, now, minIdle, eligible) {
			p.sQ.MoveToFront(back)
			continue
		}
		if e.freqS3 > 0 {
			p.sQ.Remove(back)
			delete(p.sNodes, e.ID)
			e.freqS3 = 0
			e.inMainS3 = true
			p.mNodes[e.ID] = p.mQ.PushFront(e)
			continue
		}
		return e
	}
	return nil
}

func (p *s3fifoPolicy) evictFromM(now time.Time, minIdle time.Duration, eligible func(*Entry) bool) *Entry {
	limit := 4*p.mQ.Len() + 4
	for range limit {
		back := p.mQ.Back()
		if back == nil {
			return nil
		}
		e := back.Value.(*Entry)
		if !canEvictT2(e, now, minIdle, eligible) {
			p.mQ.MoveToFront(back)
			continue
		}
		if e.freqS3 > 0 {
			e.freqS3--
			p.mQ.MoveToFront(back)
			continue
		}
		return e
	}
	return nil
}

func (p *s3fifoPolicy) PickVictimT2(now time.Time, minIdle time.Duration, _ bool, eligible func(*Entry) bool) *Entry {
	if p.sQ.Len() >= p.sCap {
		if v := p.evictFromS(now, minIdle, eligible); v != nil {
			return v
		}
	}
	if v := p.evictFromM(now, minIdle, eligible); v != nil {
		return v
	}
	return p.evictFromS(now, minIdle, eligible)
}

// costS3FIFOPolicy extends s3fifoPolicy with sampled cost-per-MiB density
// selection whenever actual disk bytes are the binding resource.
type costS3FIFOPolicy struct {
	*s3fifoPolicy
	ring    entryRing
	sampleK int
	rng     *rand.Rand
}

func newCostS3FIFO(maxActors, sampleK int) Policy {
	return &costS3FIFOPolicy{
		s3fifoPolicy: newS3FIFO(maxActors),
		sampleK:      max(16, sampleK),
		rng:          rand.New(rand.NewPCG(222, 333)),
	}
}

func (p *costS3FIFOPolicy) Name() string { return PolicyCostS3FIFO }

func (p *costS3FIFOPolicy) OnAdmit(e *Entry, now time.Time) {
	p.s3fifoPolicy.OnAdmit(e, now)
	p.ring.add(e)
}

func (p *costS3FIFOPolicy) OnEvictT2(e *Entry, now time.Time) {
	p.s3fifoPolicy.OnEvictT2(e, now)
	p.ring.remove(e)
}

func (p *costS3FIFOPolicy) PickVictimT2(now time.Time, minIdle time.Duration, diskPressure bool, eligible func(*Entry) bool) *Entry {
	if diskPressure {
		if v := p.ring.sampleMin(
			p.rng, p.sampleK,
			func(e *Entry) bool { return canEvictT2(e, now, minIdle, eligible) },
			func(e *Entry) float64 {
				freq := 1.0 + float64(e.freqS3)
				if e.inMainS3 {
					freq += 1.5
				}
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
	return p.s3fifoPolicy.PickVictimT2(now, minIdle, diskPressure, eligible)
}
