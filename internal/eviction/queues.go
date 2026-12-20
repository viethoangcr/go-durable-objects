package eviction

import (
	"container/list"
	"math"
	"math/rand/v2"
	"time"
)

// entryRing stores resident entries in a dense slice with O(1) swap-remove for
// O(k) randomized sampling without map iteration overhead.
type entryRing struct {
	items []*Entry
}

func (r *entryRing) add(e *Entry) {
	if e.ringIdx >= 0 && e.ringIdx < len(r.items) && r.items[e.ringIdx] == e {
		return
	}
	e.ringIdx = len(r.items)
	r.items = append(r.items, e)
}

func (r *entryRing) remove(e *Entry) {
	idx := e.ringIdx
	if idx < 0 || idx >= len(r.items) || r.items[idx] != e {
		return
	}
	last := r.items[len(r.items)-1]
	r.items[idx] = last
	last.ringIdx = idx
	r.items[len(r.items)-1] = nil
	r.items = r.items[:len(r.items)-1]
	e.ringIdx = -1
}

// sampleMin picks the lowest-scoring eligible entry in O(k) time.
func (r *entryRing) sampleMin(
	rng *rand.Rand,
	k int,
	canPick func(*Entry) bool,
	score func(*Entry) float64,
) *Entry {
	n := len(r.items)
	if n == 0 {
		return nil
	}
	if k <= 0 {
		k = 8
	}
	var best *Entry
	bestScore := math.Inf(1)
	consider := func(e *Entry) bool {
		if !canPick(e) {
			return false
		}
		sc := score(e)
		if best == nil || sc < bestScore {
			best = e
			bestScore = sc
		}
		return true
	}
	if n <= 2*k {
		for _, e := range r.items {
			consider(e)
		}
		return best
	}
	found := 0
	probes := min(n, 4*k)
	for range probes {
		if consider(r.items[rng.IntN(n)]) {
			found++
			if found >= k {
				return best
			}
		}
	}
	if best != nil {
		return best
	}
	start := rng.IntN(n)
	for i := range n {
		if consider(r.items[(start+i)%n]) {
			found++
			if found >= k {
				break
			}
		}
	}
	return best
}

// sieveQueue implements SIEVE (Zhang et al., NSDI '24): a single FIFO queue
// with a moving eviction hand and a 1-bit visited flag per entry.
type sieveQueue struct {
	ll    *list.List
	nodes map[uint64]*list.Element
	hand  *list.Element
}

func newSieveQueue() *sieveQueue {
	return &sieveQueue{ll: list.New(), nodes: make(map[uint64]*list.Element)}
}

func (q *sieveQueue) push(e *Entry) {
	if _, ok := q.nodes[e.ID]; ok {
		return
	}
	q.nodes[e.ID] = q.ll.PushFront(e)
}

func (q *sieveQueue) remove(id uint64) {
	el, ok := q.nodes[id]
	if !ok {
		return
	}
	if q.hand == el {
		q.hand = el.Prev()
	}
	q.ll.Remove(el)
	delete(q.nodes, id)
}

func (q *sieveQueue) evict(
	canPick func(*Entry) bool,
	isVisited func(*Entry) bool,
	clearVisited func(*Entry),
) *Entry {
	if q.ll.Len() == 0 {
		return nil
	}
	o := q.hand
	if o == nil {
		o = q.ll.Back()
	}
	steps := 2*q.ll.Len() + 2
	for range steps {
		if o == nil {
			o = q.ll.Back()
			if o == nil {
				return nil
			}
		}
		e := o.Value.(*Entry)
		prev := o.Prev()
		if !canPick(e) {
			o = prev
			continue
		}
		if isVisited(e) {
			clearVisited(e)
			o = prev
			continue
		}
		q.hand = prev
		return e
	}
	return nil
}

// ghostFIFO remembers recently evicted keys (no actor data) in bounded FIFO order.
type ghostFIFO struct {
	cap   int
	ll    *list.List
	items map[uint64]*list.Element
}

func newGhostFIFO(cap int) *ghostFIFO {
	return &ghostFIFO{cap: max(16, cap), ll: list.New(), items: make(map[uint64]*list.Element)}
}

func (g *ghostFIFO) has(id uint64) bool {
	_, ok := g.items[id]
	return ok
}

func (g *ghostFIFO) add(id uint64) {
	if el, ok := g.items[id]; ok {
		g.ll.MoveToFront(el)
		return
	}
	g.items[id] = g.ll.PushFront(id)
	for g.ll.Len() > g.cap {
		back := g.ll.Back()
		delete(g.items, back.Value.(uint64))
		g.ll.Remove(back)
	}
}

func (g *ghostFIFO) remove(id uint64) {
	if el, ok := g.items[id]; ok {
		g.ll.Remove(el)
		delete(g.items, id)
	}
}

// countMinSketch is a 4-row, 4-bit saturating Count-Min Sketch with periodic
// halving (Einziger et al. / Caffeine TinyLFU).
type countMinSketch struct {
	width   uint32
	table   [4][]uint8
	samples int
	resetAt int
}

func newCountMinSketch(capacity int) *countMinSketch {
	w := uint32(1)
	for int(w) < max(64, capacity)*4 {
		w <<= 1
	}
	if w < 256 {
		w = 256
	}
	c := &countMinSketch{width: w, resetAt: max(1000, capacity*10)}
	for i := range 4 {
		c.table[i] = make([]uint8, w)
	}
	return c
}

func (c *countMinSketch) idx(row int, key uint64) uint32 {
	x := key*0x9e3779b97f4a7c15 ^ uint64(row+1)*0xbf58476d1ce4e5b9
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	return uint32(x) & (c.width - 1)
}

func (c *countMinSketch) inc(key uint64) {
	for r := range 4 {
		i := c.idx(r, key)
		if c.table[r][i] < 15 {
			c.table[r][i]++
		}
	}
	c.samples++
	if c.samples >= c.resetAt {
		for r := range 4 {
			for i := range c.table[r] {
				c.table[r][i] >>= 1
			}
		}
		c.samples = 0
	}
}

func (c *countMinSketch) est(key uint64) uint8 {
	m := uint8(15)
	for r := range 4 {
		if v := c.table[r][c.idx(r, key)]; v < m {
			m = v
		}
	}
	return m
}

func canDemoteT1(e *Entry, now time.Time, minIdle time.Duration, eligible func(*Entry) bool) bool {
	if !e.CanDemoteT1() {
		return false
	}
	if minIdle > 0 && now.Sub(e.LastAccess) < minIdle {
		return false
	}
	if eligible != nil && !eligible(e) {
		return false
	}
	return true
}

func canEvictT2(e *Entry, now time.Time, minIdle time.Duration, eligible func(*Entry) bool) bool {
	if !e.CanEvictT2() {
		return false
	}
	if minIdle > 0 && now.Sub(e.LastAccess) < minIdle {
		return false
	}
	if eligible != nil && !eligible(e) {
		return false
	}
	return true
}

func restoreCostScore(e *Entry) float64 {
	return max(10.0, e.RestoreMS) + float64(e.RestoreGETs)*5.0
}

func actualDiskMB(e *Entry) float64 {
	return max(0.25, float64(e.ActualDiskBytes)/(1<<20))
}
