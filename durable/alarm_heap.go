package durable

import (
	"math/bits"
)

// alarmEntry is one pending or retrying alarm scheduled in memory.
type alarmEntry struct {
	hint          string
	namespaceHash string
	shard         int
	dueMs         int64
	retry         int
}

func (e alarmEntry) approxBytes() int64 {
	return int64(112 + len(e.hint) + len(e.namespaceHash))
}

// alarmMinMaxHeap is a double-ended priority queue ordered by dueMs with O(1)
// peekMin/peekMax and O(log n) push/popMin/popMax/delete.
type alarmMinMaxHeap struct {
	items []alarmEntry
	index map[string]int
	bytes int64
}

func newAlarmMinMaxHeap(capHint int) *alarmMinMaxHeap {
	if capHint < 16 {
		capHint = 16
	}
	return &alarmMinMaxHeap{
		items: make([]alarmEntry, 0, capHint),
		index: make(map[string]int, capHint),
	}
}

func (h *alarmMinMaxHeap) len() int   { return len(h.items) }
func (h *alarmMinMaxHeap) mem() int64 { return h.bytes }
func (h *alarmMinMaxHeap) has(k string) bool {
	_, ok := h.index[k]
	return ok
}

func (h *alarmMinMaxHeap) peekMin() (alarmEntry, bool) {
	if len(h.items) == 0 {
		return alarmEntry{}, false
	}
	return h.items[0], true
}

func (h *alarmMinMaxHeap) peekMax() (alarmEntry, bool) {
	n := len(h.items)
	if n == 0 {
		return alarmEntry{}, false
	}
	if n == 1 {
		return h.items[0], true
	}
	if n == 2 || h.less(2, 1) {
		return h.items[1], true
	}
	return h.items[2], true
}

func (h *alarmMinMaxHeap) push(e alarmEntry) bool {
	if _, exists := h.index[e.hint]; exists {
		return false
	}
	i := len(h.items)
	h.items = append(h.items, e)
	h.index[e.hint] = i
	h.bytes += e.approxBytes()
	h.siftUp(i)
	return true
}

// pushBounded inserts e while enforcing maxCount and maxBytes (0 = uncapped).
// When full and e.dueMs is strictly earlier than the latest-due entry, it evicts
// that latest-due entry so urgent alarms are never starved by far-future bursts.
func (h *alarmMinMaxHeap) pushBounded(e alarmEntry, maxCount int, maxBytes int64) (admitted bool, evicted alarmEntry, didEvict bool) {
	if _, exists := h.index[e.hint]; exists {
		return true, alarmEntry{}, false
	}
	overCount := maxCount > 0 && len(h.items) >= maxCount
	overBytes := maxBytes > 0 && len(h.items) > 0 && h.bytes+e.approxBytes() > maxBytes
	if !overCount && !overBytes {
		h.push(e)
		return true, alarmEntry{}, false
	}
	topMax, ok := h.peekMax()
	if !ok || e.dueMs >= topMax.dueMs {
		return false, e, false
	}
	evicted, _ = h.popMax()
	h.push(e)
	return true, evicted, true
}

func (h *alarmMinMaxHeap) popMin() (alarmEntry, bool) {
	if len(h.items) == 0 {
		return alarmEntry{}, false
	}
	return h.removeAt(0), true
}

func (h *alarmMinMaxHeap) popMax() (alarmEntry, bool) {
	n := len(h.items)
	if n == 0 {
		return alarmEntry{}, false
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

func (h *alarmMinMaxHeap) remove(hint string) (alarmEntry, bool) {
	i, ok := h.index[hint]
	if !ok {
		return alarmEntry{}, false
	}
	return h.removeAt(i), true
}

func (h *alarmMinMaxHeap) removeAt(i int) alarmEntry {
	removed := h.items[i]
	delete(h.index, removed.hint)
	h.bytes -= removed.approxBytes()
	last := len(h.items) - 1
	if i == last {
		h.items[last] = alarmEntry{}
		h.items = h.items[:last]
		return removed
	}
	h.items[i] = h.items[last]
	h.items[last] = alarmEntry{}
	h.items = h.items[:last]
	h.index[h.items[i].hint] = i
	// Restore ancestor invariants first, then subtree invariants.
	h.siftUp(i)
	h.siftDown(i)
	return removed
}

func (h *alarmMinMaxHeap) less(i, j int) bool {
	if h.items[i].dueMs != h.items[j].dueMs {
		return h.items[i].dueMs < h.items[j].dueMs
	}
	return h.items[i].hint < h.items[j].hint
}

func (h *alarmMinMaxHeap) swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
	h.index[h.items[i].hint] = i
	h.index[h.items[j].hint] = j
}

func isMinLevel(i int) bool {
	return (bits.Len(uint(i+1))-1)%2 == 0
}

func (h *alarmMinMaxHeap) siftUp(i int) {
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

func (h *alarmMinMaxHeap) siftUpMin(i int) {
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

func (h *alarmMinMaxHeap) siftUpMax(i int) {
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

func (h *alarmMinMaxHeap) siftDown(i int) {
	if isMinLevel(i) {
		h.siftDownMin(i)
	} else {
		h.siftDownMax(i)
	}
}

func (h *alarmMinMaxHeap) siftDownMin(i int) {
	n := len(h.items)
	for {
		c1 := 2*i + 1
		if c1 >= n {
			return
		}
		m, isGrand := c1, false
		if c2 := c1 + 1; c2 < n && h.less(c2, m) {
			m = c2
		}
		gcStart := 2*c1 + 1
		for gc := gcStart; gc < min(gcStart+4, n); gc++ {
			if h.less(gc, m) {
				m, isGrand = gc, true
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

func (h *alarmMinMaxHeap) siftDownMax(i int) {
	n := len(h.items)
	for {
		c1 := 2*i + 1
		if c1 >= n {
			return
		}
		m, isGrand := c1, false
		if c2 := c1 + 1; c2 < n && h.less(m, c2) {
			m = c2
		}
		gcStart := 2*c1 + 1
		for gc := gcStart; gc < min(gcStart+4, n); gc++ {
			if h.less(m, gc) {
				m, isGrand = gc, true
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
