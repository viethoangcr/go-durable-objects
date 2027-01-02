package alarmspike

import (
	"math/bits"
	"sync"
	"time"
)

// TimerEntry represents one scheduled alarm hint in the double-ended priority queue.
type TimerEntry struct {
	Hint      string
	Namespace string
	Shard     int
	DueMs     int64 // Unix milliseconds when this alarm is due
	Retry     int   // transient delivery retry attempt count (for backoff)
}

// ApproxBytes estimates the in-memory footprint of one entry across heap + index map.
func (e TimerEntry) ApproxBytes() int64 {
	// Struct (~64B) + string backing (len(Hint)+len(Namespace)) + map entry (~48B)
	return int64(112 + len(e.Hint) + len(e.Namespace))
}

// MinMaxHeap is a double-ended priority queue keyed by DueMs with O(1) PeekMin/PeekMax,
// O(log n) Push/PopMin/PopMax/DeleteByHint, and O(1) membership lookup.
//
// Level 0 (root) is a min-level, level 1 is a max-level, alternating by floor(log2(i+1)).
type MinMaxHeap struct {
	items []TimerEntry
	index map[string]int // hint -> index in items
	bytes int64
}

// NewMinMaxHeap creates a MinMaxHeap with initial slice/map capacity capHint.
func NewMinMaxHeap(capHint int) *MinMaxHeap {
	if capHint < 16 {
		capHint = 16
	}
	return &MinMaxHeap{
		items: make([]TimerEntry, 0, capHint),
		index: make(map[string]int, capHint),
	}
}

// Len returns the number of entries in the heap.
func (h *MinMaxHeap) Len() int { return len(h.items) }

// Bytes returns the approximate memory footprint of all entries in the heap.
func (h *MinMaxHeap) Bytes() int64 { return h.bytes }

// Has reports whether hint is present in the heap.
func (h *MinMaxHeap) Has(hint string) bool {
	_, ok := h.index[hint]
	return ok
}

// PeekMin returns the earliest-due entry without removing it.
func (h *MinMaxHeap) PeekMin() (TimerEntry, bool) {
	if len(h.items) == 0 {
		return TimerEntry{}, false
	}
	return h.items[0], true
}

// PeekMax returns the latest-due entry without removing it.
func (h *MinMaxHeap) PeekMax() (TimerEntry, bool) {
	n := len(h.items)
	if n == 0 {
		return TimerEntry{}, false
	}
	if n == 1 {
		return h.items[0], true
	}
	if n == 2 || h.less(2, 1) {
		return h.items[1], true
	}
	return h.items[2], true
}

// Push inserts e if not already present. Returns false if hint already exists.
func (h *MinMaxHeap) Push(e TimerEntry) bool {
	if _, exists := h.index[e.Hint]; exists {
		return false
	}
	i := len(h.items)
	h.items = append(h.items, e)
	h.index[e.Hint] = i
	h.bytes += e.ApproxBytes()
	h.siftUp(i)
	return true
}

// PushBounded inserts e while enforcing maxCount and maxBytes (0 = unlimited).
// If at capacity and e is due strictly earlier than the latest-due entry, it evicts
// the latest-due entry and returns (true, evicted, true).
// If at capacity and e is due at or after the latest-due entry, it rejects e and
// returns (false, e, false).
func (h *MinMaxHeap) PushBounded(e TimerEntry, maxCount int, maxBytes int64) (admitted bool, evicted TimerEntry, didEvict bool) {
	if _, exists := h.index[e.Hint]; exists {
		return true, TimerEntry{}, false
	}
	needEvict := (maxCount > 0 && len(h.items) >= maxCount) ||
		(maxBytes > 0 && h.bytes+e.ApproxBytes() > maxBytes && len(h.items) > 0)
	if !needEvict {
		h.Push(e)
		return true, TimerEntry{}, false
	}
	topMax, ok := h.PeekMax()
	if !ok || !entryLess(e, topMax) {
		return false, e, false
	}
	evicted, _ = h.PopMax()
	h.Push(e)
	return true, evicted, true
}

// PopMin removes and returns the earliest-due entry.
func (h *MinMaxHeap) PopMin() (TimerEntry, bool) {
	if len(h.items) == 0 {
		return TimerEntry{}, false
	}
	return h.removeAt(0), true
}

// PopMax removes and returns the latest-due entry.
func (h *MinMaxHeap) PopMax() (TimerEntry, bool) {
	n := len(h.items)
	if n == 0 {
		return TimerEntry{}, false
	}
	idx := 0
	if n == 2 {
		idx = 1
	} else if n >= 3 {
		if h.less(1, 2) {
			idx = 2
		} else {
			idx = 1
		}
	}
	return h.removeAt(idx), true
}

// Delete removes hint from the heap in O(log n) time.
func (h *MinMaxHeap) Delete(hint string) (TimerEntry, bool) {
	i, ok := h.index[hint]
	if !ok {
		return TimerEntry{}, false
	}
	return h.removeAt(i), true
}

func (h *MinMaxHeap) removeAt(i int) TimerEntry {
	removed := h.items[i]
	delete(h.index, removed.Hint)
	h.bytes -= removed.ApproxBytes()
	last := len(h.items) - 1
	if i == last {
		h.items[last] = TimerEntry{}
		h.items = h.items[:last]
		return removed
	}
	h.items[i] = h.items[last]
	h.items[last] = TimerEntry{}
	h.items = h.items[:last]
	h.index[h.items[i].Hint] = i
	// Restore min-max heap property: siftUp first (handles parent/grandparent violation),
	// then siftDown (handles subtree violation, including if siftUp swapped parent into i).
	h.siftUp(i)
	h.siftDown(i)
	return removed
}

func entryLess(a, b TimerEntry) bool {
	if a.DueMs != b.DueMs {
		return a.DueMs < b.DueMs
	}
	return a.Hint < b.Hint
}

func (h *MinMaxHeap) less(i, j int) bool {
	return entryLess(h.items[i], h.items[j])
}

func (h *MinMaxHeap) swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
	h.index[h.items[i].Hint] = i
	h.index[h.items[j].Hint] = j
}

func isMinLevel(i int) bool {
	// floor(log2(i+1)) is even => min level
	level := bits.Len(uint(i+1)) - 1
	return level%2 == 0
}

func (h *MinMaxHeap) siftUp(i int) {
	if i == 0 {
		return
	}
	parent := (i - 1) / 2
	if isMinLevel(i) {
		if h.less(parent, i) {
			h.swap(i, parent)
			h.siftUpMax(parent)
		} else {
			h.siftUpMin(i)
		}
	} else {
		if h.less(i, parent) {
			h.swap(i, parent)
			h.siftUpMin(parent)
		} else {
			h.siftUpMax(i)
		}
	}
}

func (h *MinMaxHeap) siftUpMin(i int) {
	for i >= 3 {
		gp := ((i-1)/2 - 1) / 2
		if h.less(i, gp) {
			h.swap(i, gp)
			i = gp
		} else {
			break
		}
	}
}

func (h *MinMaxHeap) siftUpMax(i int) {
	for i >= 3 {
		gp := ((i-1)/2 - 1) / 2
		if h.less(gp, i) {
			h.swap(i, gp)
			i = gp
		} else {
			break
		}
	}
}

func (h *MinMaxHeap) siftDown(i int) {
	if isMinLevel(i) {
		h.siftDownMin(i)
	} else {
		h.siftDownMax(i)
	}
}

func (h *MinMaxHeap) siftDownMin(i int) {
	n := len(h.items)
	for {
		c1 := 2*i + 1
		if c1 >= n {
			return
		}
		m := c1
		isGrand := false
		if c2 := c1 + 1; c2 < n && h.less(c2, m) {
			m = c2
		}
		gcStart := 2*c1 + 1
		gcEnd := min(gcStart+4, n)
		for gc := gcStart; gc < gcEnd; gc++ {
			if h.less(gc, m) {
				m = gc
				isGrand = true
			}
		}
		if !h.less(m, i) {
			return
		}
		h.swap(i, m)
		if !isGrand {
			return
		}
		parent := (m - 1) / 2
		if h.less(parent, m) {
			h.swap(m, parent)
		}
		i = m
	}
}

func (h *MinMaxHeap) siftDownMax(i int) {
	n := len(h.items)
	for {
		c1 := 2*i + 1
		if c1 >= n {
			return
		}
		m := c1
		isGrand := false
		if c2 := c1 + 1; c2 < n && h.less(m, c2) {
			m = c2
		}
		gcStart := 2*c1 + 1
		gcEnd := min(gcStart+4, n)
		for gc := gcStart; gc < gcEnd; gc++ {
			if h.less(m, gc) {
				m = gc
				isGrand = true
			}
		}
		if !h.less(i, m) {
			return
		}
		h.swap(i, m)
		if !isGrand {
			return
		}
		parent := (m - 1) / 2
		if h.less(m, parent) {
			h.swap(m, parent)
		}
		i = m
	}
}

// SingleTimerWheel wraps MinMaxHeap with a single Go time.Timer for real-runtime
// benchmarking and concurrency verification against map[string]*time.Timer.
type SingleTimerWheel struct {
	mu       sync.Mutex
	heap     *MinMaxHeap
	maxCount int
	maxBytes int64
	timer    *time.Timer
	nextDue  int64
	stopped  bool
	onFire   func(TimerEntry)
}

// NewSingleTimerWheel creates a bounded single-timer wheel backed by MinMaxHeap.
func NewSingleTimerWheel(maxCount int, maxBytes int64, onFire func(TimerEntry)) *SingleTimerWheel {
	return &SingleTimerWheel{
		heap:     NewMinMaxHeap(min(maxCount, 1024)),
		maxCount: maxCount,
		maxBytes: maxBytes,
		onFire:   onFire,
	}
}

// Set inserts e into the wheel, evicting the latest-due entry when saturated.
func (w *SingleTimerWheel) Set(e TimerEntry) (admitted bool, evicted TimerEntry, didEvict bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped {
		return true, TimerEntry{}, false
	}
	admitted, evicted, didEvict = w.heap.PushBounded(e, w.maxCount, w.maxBytes)
	if admitted {
		w.armLocked()
	}
	return admitted, evicted, didEvict
}

// Drop removes hint from the wheel if pending.
func (w *SingleTimerWheel) Drop(hint string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, ok := w.heap.Delete(hint)
	if ok {
		w.armLocked()
	}
	return ok
}

// Stop cancels the underlying timer and clears pending entries.
func (w *SingleTimerWheel) Stop() {
	w.mu.Lock()
	w.stopped = true
	if w.timer != nil {
		w.timer.Stop()
		w.timer = nil
	}
	w.heap = NewMinMaxHeap(16)
	w.mu.Unlock()
}

func (w *SingleTimerWheel) armLocked() {
	top, ok := w.heap.PeekMin()
	if !ok {
		if w.timer != nil {
			w.timer.Stop()
			w.timer = nil
		}
		w.nextDue = 0
		return
	}
	if w.timer != nil && w.nextDue == top.DueMs {
		return
	}
	wait := max(time.Until(time.UnixMilli(top.DueMs)), 0)
	w.nextDue = top.DueMs
	if w.timer == nil {
		w.timer = time.AfterFunc(wait, w.drain)
	} else {
		w.timer.Reset(wait)
	}
}

func (w *SingleTimerWheel) drain() {
	for {
		w.mu.Lock()
		if w.stopped {
			w.mu.Unlock()
			return
		}
		nowMs := time.Now().UnixMilli()
		top, ok := w.heap.PeekMin()
		if !ok || top.DueMs > nowMs {
			w.nextDue = 0
			w.armLocked()
			w.mu.Unlock()
			return
		}
		entry, _ := w.heap.PopMin()
		w.mu.Unlock()
		if w.onFire != nil {
			w.onFire(entry)
		}
	}
}
