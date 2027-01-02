package alarmspike

import (
	"container/heap"
	"math"
	"math/rand/v2"
	"time"
)

// RingQueue is a leak-free FIFO ring buffer replacing `a.due = a.due[1:]`.
type RingQueue[T any] struct {
	buf   []T
	head  int
	count int
}

// Len returns the number of queued elements.
func (q *RingQueue[T]) Len() int { return q.count }

// Push appends v to the tail of the ring buffer.
func (q *RingQueue[T]) Push(v T) {
	if q.count == len(q.buf) {
		newCap := max(len(q.buf)*2, 16)
		next := make([]T, newCap)
		if q.count > 0 {
			n := copy(next, q.buf[q.head:])
			copy(next[n:], q.buf[:q.head])
		}
		q.buf = next
		q.head = 0
	}
	tail := (q.head + q.count) % len(q.buf)
	q.buf[tail] = v
	q.count++
}

// Pop removes and returns the head element, zeroing its slot and shrinking when sparse.
func (q *RingQueue[T]) Pop() (T, bool) {
	var zero T
	if q.count == 0 {
		return zero, false
	}
	v := q.buf[q.head]
	q.buf[q.head] = zero // release string/pointer refs immediately
	q.head = (q.head + 1) % len(q.buf)
	q.count--
	// Shrink backing buffer when queue drains far below peak capacity.
	if len(q.buf) > 256 && q.count*4 < len(q.buf) {
		next := make([]T, max(q.count*2, 64))
		if q.count > 0 {
			if q.head+q.count <= len(q.buf) {
				copy(next, q.buf[q.head:q.head+q.count])
			} else {
				n := copy(next, q.buf[q.head:])
				copy(next[n:], q.buf[:q.count-n])
			}
		}
		q.buf = next
		q.head = 0
	}
	return v, true
}

// Cap returns the current backing-slice capacity.
func (q *RingQueue[T]) Cap() int { return cap(q.buf) }

// edfHeap is a min-heap of TimerEntry ordered by DueMs (Earliest Deadline First).
type edfHeap []TimerEntry

func (h edfHeap) Len() int { return len(h) }
func (h edfHeap) Less(i, j int) bool {
	if h[i].DueMs != h[j].DueMs {
		return h[i].DueMs < h[j].DueMs
	}
	return h[i].Hint < h[j].Hint
}
func (h edfHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *edfHeap) Push(x any)   { *h = append(*h, x.(TimerEntry)) }
func (h *edfHeap) Pop() any {
	old := *h
	n := len(old)
	v := old[n-1]
	old[n-1] = TimerEntry{}
	*h = old[:n-1]
	return v
}

// FairEDFQueue schedules due alarms using Deficit Round-Robin (DRR) across namespaces
// and Earliest-Deadline-First (EDF) within each namespace, with per-namespace in-flight
// accounting so one slow namespace cannot monopolize delivery workers.
type FairEDFQueue struct {
	queues   map[string]*edfHeap
	inFlight map[string]int
	order    []string // active namespace ring for round-robin tie breaking
	cursor   int
	total    int
	dropped  map[string]struct{} // tombstones for O(1) drop of queued items
}

// NewFairEDFQueue creates an empty namespace-fair EDF delivery queue.
func NewFairEDFQueue() *FairEDFQueue {
	return &FairEDFQueue{
		queues:   make(map[string]*edfHeap),
		inFlight: make(map[string]int),
		dropped:  make(map[string]struct{}),
	}
}

// Len returns the number of queued items (excluding already-skipped tombstones).
func (q *FairEDFQueue) Len() int { return q.total }

// Push enqueues e into its namespace's EDF min-heap.
func (q *FairEDFQueue) Push(e TimerEntry) {
	delete(q.dropped, e.Hint)
	h, ok := q.queues[e.Namespace]
	if !ok {
		h = &edfHeap{}
		q.queues[e.Namespace] = h
		q.order = append(q.order, e.Namespace)
	}
	heap.Push(h, e)
	q.total++
}

// Drop marks a queued hint cancelled so Pop skips it without running settleHint.
func (q *FairEDFQueue) Drop(hint string) {
	q.dropped[hint] = struct{}{}
}

// OnStart records an active delivery for ns.
func (q *FairEDFQueue) OnStart(ns string) {
	q.inFlight[ns]++
}

// OnComplete releases an active delivery slot for ns.
func (q *FairEDFQueue) OnComplete(ns string) {
	if q.inFlight[ns] > 1 {
		q.inFlight[ns]--
	} else {
		delete(q.inFlight, ns)
	}
}

// PopWithCap picks the active namespace with the fewest in-flight deliveries whose
// in-flight count is strictly below maxPerNS (0 = uncapped), breaking ties by
// earliest due alarm and round-robin cursor.
func (q *FairEDFQueue) PopWithCap(maxPerNS int) (TimerEntry, bool) {
	for q.total > 0 {
		bestIdx := -1
		bestFlight := math.MaxInt
		bestDue := int64(math.MaxInt64)
		n := len(q.order)
		for offset := 0; offset < n; offset++ {
			idx := (q.cursor + offset) % n
			ns := q.order[idx]
			h := q.queues[ns]
			if h == nil || h.Len() == 0 {
				continue
			}
			fl := q.inFlight[ns]
			if maxPerNS > 0 && fl >= maxPerNS {
				continue
			}
			due := (*h)[0].DueMs
			if fl < bestFlight || (fl == bestFlight && due < bestDue) {
				bestFlight = fl
				bestDue = due
				bestIdx = idx
			}
		}
		if bestIdx < 0 {
			return TimerEntry{}, false
		}
		ns := q.order[bestIdx]
		h := q.queues[ns]
		entry := heap.Pop(h).(TimerEntry)
		q.total--
		if h.Len() == 0 {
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
		if _, dead := q.dropped[entry.Hint]; dead {
			delete(q.dropped, entry.Hint)
			continue
		}
		return entry, true
	}
	return TimerEntry{}, false
}

// Pop picks the active namespace with the fewest in-flight deliveries (uncapped).
func (q *FairEDFQueue) Pop() (TimerEntry, bool) {
	return q.PopWithCap(0)
}

// GradientLimiter implements a Vegas / Netflix-Gradient2 style AIMD adaptive concurrency
// controller coupled with overload errors and pod memory pressure.
type GradientLimiter struct {
	minLimit  float64
	maxLimit  float64
	limit     float64
	rttNoLoad float64 // smoothed minimum RTT (ms)
	rttLong   float64 // long-window EWMA RTT (ms)
	smoothing float64
	samples   int
}

// NewGradientLimiter creates a GradientLimiter bounded to [minL, maxL].
func NewGradientLimiter(initial, minL, maxL int) *GradientLimiter {
	return &GradientLimiter{
		minLimit:  float64(minL),
		maxLimit:  float64(maxL),
		limit:     float64(initial),
		smoothing: 0.2,
	}
}

// Limit returns the current adaptive delivery concurrency limit given pod memory pressure.
func (g *GradientLimiter) Limit(memPressurePct float64) int {
	lim := g.limit
	// Soft throttle under pod memory pressure (aligned with internal/eviction bands).
	if memPressurePct >= 90 {
		lim = min(lim, g.minLimit)
	} else if memPressurePct >= 80 {
		scale := 1.0 - (memPressurePct-80.0)/12.0 // linearly scales down toward min
		lim = max(g.minLimit, lim*scale)
	}
	return max(int(math.Round(lim)), int(g.minLimit))
}

// ObserveSuccess feeds a successful delivery RTT into the Vegas/Gradient controller.
func (g *GradientLimiter) ObserveSuccess(rttMs float64, inFlight int) {
	if rttMs < 0.1 {
		rttMs = 0.1
	}
	g.samples++
	if g.samples == 1 {
		g.rttNoLoad = rttMs
		g.rttLong = rttMs
		return
	}
	if rttMs < g.rttNoLoad {
		g.rttNoLoad = rttMs
	} else {
		// Slowly drift baseline up so stale minima decay over regime changes.
		g.rttNoLoad = g.rttNoLoad*0.999 + rttMs*0.001
	}
	g.rttLong = g.rttLong*(1-g.smoothing) + rttMs*g.smoothing

	// Gradient = rtt_min / rtt_observed in [0.5, 1.0].
	// Use a generous queue allowance (sqrt(limit)) so normal handler variance does not collapse limit.
	gradient := min(1.0, max(0.5, g.rttNoLoad/max(g.rttLong, g.rttNoLoad)))
	queueAllowance := math.Max(4.0, math.Sqrt(g.limit))
	if gradient >= 0.85 {
		// Healthy & utilizing capacity: additive increase proportional to utilization.
		if float64(inFlight) >= g.limit*0.5 {
			g.limit = min(g.maxLimit, g.limit+1.0)
		}
	} else {
		next := g.limit*gradient + queueAllowance
		g.limit = max(g.minLimit, min(g.maxLimit, g.limit*0.9+next*0.1))
	}
}

// ObserveOverload applies multiplicative decrease on ErrOverloaded or ErrThrottled.
func (g *GradientLimiter) ObserveOverload() {
	// Multiplicative decrease on ErrOverloaded / ErrThrottled.
	g.limit = max(g.minLimit, g.limit*0.75)
}

// JitteredBackoff returns a full-jitter exponential backoff in [base, maxDelay].
func JitteredBackoff(attempt int, base, maxDelay time.Duration, rng *rand.Rand) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	shift := min(attempt, 10)
	ceil := base << shift
	if ceil > maxDelay || ceil <= 0 {
		ceil = maxDelay
	}
	half := ceil / 2
	if half <= 0 {
		return ceil
	}
	return half + time.Duration(rng.Int64N(int64(ceil-half)+1))
}
