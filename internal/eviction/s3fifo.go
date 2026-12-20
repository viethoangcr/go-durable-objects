package eviction

import (
	"container/list"
	"math/rand/v2"
	"time"
)

const (
	s3DefaultMaxActors   = 256
	s3MinProbationCap    = 4
	s3ProbationPct       = 10
	s3MaxFrequency       = 3
	s3BaseFrequency      = 1.0
	s3MainRoomWeight     = 1.5
	s3OpenWeight         = 2.0
	s3ScanSlack          = 1
	s3MainEvictScanScale = 4
	s3MainEvictScanSlack = 4
	s3CostRNGSeedA       = 222
	s3CostRNGSeedB       = 333
)

// s3fifoPolicy implements SIEVE on Tier 1 + S3-FIFO (Yang et al., SOSP '23) on
// Tier 2: Small probationary FIFO S (10%), Main protected FIFO M (90%), Ghost
// key-only FIFO G (from S evictions only), and 2-bit saturating frequency.
//
// ELI5: New actors wait in a small probation room (S). Reused actors graduate
// to the main room (M, where each gets up to 3 second chances). Untouched
// newcomers leave and record only their name in a ghost guestbook (G); if that
// actor returns while still in G, it skips probation and enters M directly.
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
		maxActors = s3DefaultMaxActors
	}
	return &s3fifoPolicy{
		sieveTier1: newSieveTier1(),
		sQ:         list.New(),
		mQ:         list.New(),
		sNodes:     make(map[uint64]*list.Element),
		mNodes:     make(map[uint64]*list.Element),
		ghost:      newGhostFIFO(maxActors),
		sCap:       max(s3MinProbationCap, maxActors*s3ProbationPct/100),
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
	if e.freqS3 < s3MaxFrequency {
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
	limit := p.sQ.Len() + s3ScanSlack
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
	limit := s3MainEvictScanScale*p.mQ.Len() + s3MainEvictScanSlack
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
//
// ELI5: Behave like S3-FIFO while disk space is comfortable. When real on-disk
// bytes get tight, weigh a few sampled actors and evict the one with the least
// (popularity * restore cost) per actual MiB, so bulky cheap-to-restore actors
// leave before small or expensive-to-restore ones.
type costS3FIFOPolicy struct {
	*s3fifoPolicy
	ring    entryRing
	sampleK int
	rng     *rand.Rand
}

func newCostS3FIFO(maxActors, sampleK int) Policy {
	return &costS3FIFOPolicy{
		s3fifoPolicy: newS3FIFO(maxActors),
		sampleK:      max(minCostSampleK, sampleK),
		rng:          rand.New(rand.NewPCG(s3CostRNGSeedA, s3CostRNGSeedB)),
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
				freq := s3BaseFrequency + float64(e.freqS3)
				if e.inMainS3 {
					freq += s3MainRoomWeight
				}
				dens := (freq * restoreCostScore(e)) / actualDiskMB(e)
				if e.Open {
					dens *= s3OpenWeight
				}
				return dens
			},
		); v != nil {
			return v
		}
	}
	return p.s3fifoPolicy.PickVictimT2(now, minIdle, diskPressure, eligible)
}
