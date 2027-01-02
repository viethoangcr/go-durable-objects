package durable

import (
	"errors"
	"math"
	"math/rand/v2"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
)

// edfMinHeap is a zero-boxing min-heap of alarmEntry ordered by dueMs.
type edfMinHeap []alarmEntry

func (h *edfMinHeap) push(e alarmEntry) {
	*h = append(*h, e)
	s := *h
	i := len(s) - 1
	for i > 0 {
		p := (i - 1) / 2
		if !edfLess(s[i], s[p]) {
			break
		}
		s[i], s[p] = s[p], s[i]
		i = p
	}
}

func (h *edfMinHeap) pop() alarmEntry {
	s := *h
	top := s[0]
	last := len(s) - 1
	s[0] = s[last]
	s[last] = alarmEntry{}
	s = s[:last]
	*h = s
	n := len(s)
	i := 0
	for {
		c := 2*i + 1
		if c >= n {
			break
		}
		if c+1 < n && edfLess(s[c+1], s[c]) {
			c++
		}
		if !edfLess(s[c], s[i]) {
			break
		}
		s[i], s[c] = s[c], s[i]
		i = c
	}
	return top
}

func edfLess(a, b alarmEntry) bool {
	if a.dueMs != b.dueMs {
		return a.dueMs < b.dueMs
	}
	return a.hint < b.hint
}

// fairEDFQueue schedules due alarms using Deficit Round-Robin across namespaces
// and Earliest-Deadline-First within each namespace, enforcing an optional
// per-namespace concurrency bulkhead so one slow namespace cannot starve others.
type fairEDFQueue struct {
	queues   map[string]*edfMinHeap
	inFlight map[string]int
	order    []string
	cursor   int
	total    int
	dropped  map[string]struct{}
}

func newFairEDFQueue() *fairEDFQueue {
	return &fairEDFQueue{
		queues:   make(map[string]*edfMinHeap),
		inFlight: make(map[string]int),
		dropped:  make(map[string]struct{}),
	}
}

func (q *fairEDFQueue) len() int { return q.total }

func (q *fairEDFQueue) push(e alarmEntry) {
	delete(q.dropped, e.hint)
	h, ok := q.queues[e.namespaceHash]
	if !ok {
		h = &edfMinHeap{}
		q.queues[e.namespaceHash] = h
		q.order = append(q.order, e.namespaceHash)
	}
	h.push(e)
	q.total++
}

func (q *fairEDFQueue) drop(hint string) {
	q.dropped[hint] = struct{}{}
}

func (q *fairEDFQueue) onStart(ns string) {
	q.inFlight[ns]++
}

func (q *fairEDFQueue) onComplete(ns string) {
	if q.inFlight[ns] > 1 {
		q.inFlight[ns]--
	} else {
		delete(q.inFlight, ns)
	}
}

// pop selects the active namespace with the fewest in-flight deliveries below
// maxPerNS (0 = uncapped), breaking ties by earliest due time and round-robin.
func (q *fairEDFQueue) pop(maxPerNS int) (alarmEntry, bool) {
	for q.total > 0 {
		bestIdx := -1
		bestFlight := math.MaxInt
		bestDue := int64(math.MaxInt64)
		n := len(q.order)
		for off := range n {
			idx := (q.cursor + off) % n
			ns := q.order[idx]
			h := q.queues[ns]
			if h == nil || len(*h) == 0 {
				continue
			}
			fl := q.inFlight[ns]
			if maxPerNS > 0 && fl >= maxPerNS {
				continue
			}
			due := (*h)[0].dueMs
			if fl < bestFlight || (fl == bestFlight && due < bestDue) {
				bestFlight, bestDue, bestIdx = fl, due, idx
			}
		}
		if bestIdx < 0 {
			return alarmEntry{}, false
		}
		ns := q.order[bestIdx]
		h := q.queues[ns]
		entry := h.pop()
		q.total--
		if len(*h) == 0 {
			delete(q.queues, ns)
			last := len(q.order) - 1
			q.order[bestIdx] = q.order[last]
			q.order[last] = ""
			q.order = q.order[:last]
			if len(q.order) > 0 {
				q.cursor = bestIdx % len(q.order)
			} else {
				q.cursor = 0
			}
		} else {
			q.cursor = (bestIdx + 1) % len(q.order)
		}
		if _, dead := q.dropped[entry.hint]; dead {
			delete(q.dropped, entry.hint)
			continue
		}
		return entry, true
	}
	return alarmEntry{}, false
}

type nsRTT struct {
	noLoad  float64
	long    float64
	samples int
}

// deliveryLimiter implements a Vegas/Gradient AIMD concurrency controller
// bounded to [minLimit, maxLimit] with per-namespace RTT baselines so bimodal
// fast/slow alarm handlers across namespaces are not mistaken for congestion.
type deliveryLimiter struct {
	minLimit float64
	maxLimit float64
	limitVal float64
	byNS     map[string]*nsRTT
}

func newDeliveryLimiter(initial, minL, maxL int) *deliveryLimiter {
	return &deliveryLimiter{
		minLimit: float64(minL),
		maxLimit: float64(maxL),
		limitVal: float64(initial),
		byNS:     make(map[string]*nsRTT),
	}
}

func (g *deliveryLimiter) limit() int {
	return max(int(math.Round(g.limitVal)), int(g.minLimit))
}

func (g *deliveryLimiter) observeSuccess(ns string, rtt time.Duration, inFlight int) {
	rttMs := max(float64(rtt)/float64(time.Millisecond), 0.1)
	st := g.byNS[ns]
	if st == nil {
		st = &nsRTT{}
		g.byNS[ns] = st
	}
	st.samples++
	if st.samples == 1 {
		st.noLoad, st.long = rttMs, rttMs
		return
	}
	if rttMs < st.noLoad {
		st.noLoad = rttMs
	} else {
		st.noLoad = st.noLoad*0.999 + rttMs*0.001
	}
	st.long = st.long*0.8 + rttMs*0.2
	gradient := min(1.0, max(0.5, st.noLoad/max(st.long, st.noLoad)))
	queueAllowance := max(4.0, math.Sqrt(g.limitVal))
	if gradient >= 0.85 {
		if float64(inFlight) >= g.limitVal*0.5 {
			g.limitVal = min(g.maxLimit, g.limitVal+1.0)
		}
		return
	}
	next := g.limitVal*gradient + queueAllowance
	g.limitVal = max(g.minLimit, min(g.maxLimit, g.limitVal*0.9+next*0.1))
}

func (g *deliveryLimiter) observeOverload() {
	g.limitVal = max(g.minLimit, g.limitVal*0.75)
}

func isAlarmOverload(err error) bool {
	return errors.Is(err, actor.ErrOverloaded) || errors.Is(err, store.ErrThrottled)
}

func alarmRetryBackoff(attempt int, err error) time.Duration {
	// Clock skew <= 1s (owner rejected early trigger): short jittered retry.
	if errors.Is(err, actor.ErrUnavailable) {
		return 200*time.Millisecond + time.Duration(rand.Int64N(int64(300*time.Millisecond)+1))
	}
	shift := min(max(attempt, 0), 10)
	ceil := alarmRetryMin << shift
	if ceil > alarmRetryMax || ceil <= 0 {
		ceil = alarmRetryMax
	}
	half := ceil / 2
	return half + time.Duration(rand.Int64N(int64(ceil-half)+1))
}
