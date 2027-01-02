package durable

import (
	"sync"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

const (
	maxAlarmTimers      = 100_000
	maxAlarmTimerBytes  = 32 << 20 // 32 MiB byte ceiling for timer metadata
	minAlarmDeliveries  = 4
	baseAlarmDeliveries = 64
	maxAlarmDeliveries  = 256
	alarmRetryDelay     = 5 * time.Second
	alarmRetryMin       = time.Second
	alarmRetryMax       = 30 * time.Second
)

// alarmTimers delivers the alarms of this node that are due soon using a single
// Go timer over a bounded EDF min-max heap, a multi-tenant fair bulkhead queue,
// and a Vegas/Gradient adaptive concurrency limiter. The hints in the bucket
// remain the source of truth.
type alarmTimers struct {
	mu           sync.Mutex
	started      bool
	handled      map[string]string // namespaces with an alarm handler, by hash
	deliver      func(hint string) error
	horizon      time.Duration // default alarmHorizon; configurable for adaptive scan
	onOverflow   func(shard int, due time.Time)
	onDrainLow   func() // invoked when heap utilization drops <= 75% after saturation
	wasSaturated bool

	heap       *alarmMinMaxHeap
	timer      *time.Timer
	nextDueMs  int64
	active     map[string]alarmEntry // queued or currently executing hints
	queue      *fairEDFQueue
	limiter    *deliveryLimiter
	deliveries int
	running    sync.WaitGroup
}

func (a *alarmTimers) start(handled map[string]string, deliver func(hint string) error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.started = true
	a.handled = handled
	a.deliver = deliver
	if a.horizon <= 0 {
		a.horizon = alarmHorizon
	}
	a.heap = newAlarmMinMaxHeap(1024)
	a.active = make(map[string]alarmEntry, baseAlarmDeliveries)
	a.queue = newFairEDFQueue()
	a.limiter = newDeliveryLimiter(baseAlarmDeliveries, minAlarmDeliveries, maxAlarmDeliveries)
	a.nextDueMs = 0
	a.wasSaturated = false
}

// stop drops all pending timers and waits for in-flight deliveries to finish.
func (a *alarmTimers) stop() {
	a.mu.Lock()
	a.started = false
	if a.timer != nil {
		a.timer.Stop()
		a.timer = nil
	}
	a.heap = nil
	a.active = nil
	a.queue = nil
	a.nextDueMs = 0
	a.mu.Unlock()
	a.running.Wait()
}

// set schedules a timer if due within the configured horizon. It reports whether
// the alarm was admitted into memory (or did not need a timer yet).
func (a *alarmTimers) set(hint string) bool {
	admitted, _ := a.setWithHorizon(hint, 0)
	return admitted
}

func (a *alarmTimers) setWithHorizon(hint string, horizon time.Duration) (admitted bool, beyondHorizon bool) {
	h, ok := store.ParseHint(hint)
	if !ok {
		return true, false
	}
	a.mu.Lock()
	if !a.started || a.handled[h.NamespaceHash] == "" {
		a.mu.Unlock()
		return true, false
	}
	if horizon <= 0 {
		horizon = a.horizon
	}
	due := h.Due()
	if time.Until(due) > horizon {
		a.mu.Unlock()
		return true, true
	}
	if a.heap.has(hint) {
		a.mu.Unlock()
		return true, false
	}
	if _, running := a.active[hint]; running {
		a.mu.Unlock()
		return true, false
	}
	entry := alarmEntry{
		hint:          hint,
		namespaceHash: h.NamespaceHash,
		shard:         int(h.Actor.Shard()),
		dueMs:         int64(h.Millis),
	}
	admitted, shed, didEvict := a.heap.pushBounded(entry, maxAlarmTimers, maxAlarmTimerBytes)
	if admitted {
		a.armLocked()
	}
	if didEvict || !admitted {
		a.wasSaturated = true
	}
	cb := a.onOverflow
	a.mu.Unlock()
	if cb != nil && (didEvict || !admitted) {
		cb(shed.shard, time.UnixMilli(shed.dueMs))
	}
	return admitted, false
}

// drop removes a replaced or cancelled alarm from both the pending heap and
// queued deliveries.
func (a *alarmTimers) drop(hint string) {
	a.mu.Lock()
	if !a.started {
		a.mu.Unlock()
		return
	}
	var drainLow func()
	if _, removed := a.heap.remove(hint); removed {
		a.armLocked()
		drainLow = a.checkDrainLowLocked()
	}
	if _, queued := a.active[hint]; queued {
		a.queue.drop(hint)
		delete(a.active, hint)
	}
	a.mu.Unlock()
	if drainLow != nil {
		drainLow()
	}
}

func (a *alarmTimers) utilization() float64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.started || a.heap == nil {
		return 0
	}
	c := float64(a.heap.len()) / float64(maxAlarmTimers)
	b := float64(a.heap.mem()) / float64(maxAlarmTimerBytes)
	return max(c, b)
}

func (a *alarmTimers) armLocked() {
	top, ok := a.heap.peekMin()
	if !ok {
		if a.timer != nil {
			a.timer.Stop()
			a.timer = nil
		}
		a.nextDueMs = 0
		return
	}
	if a.timer != nil && a.nextDueMs == top.dueMs {
		return
	}
	wait := max(time.Until(time.UnixMilli(top.dueMs)), 0)
	a.nextDueMs = top.dueMs
	if a.timer == nil {
		a.timer = time.AfterFunc(wait, a.onTick)
	} else {
		a.timer.Reset(wait)
	}
}

func (a *alarmTimers) onTick() {
	a.mu.Lock()
	if !a.started {
		a.mu.Unlock()
		return
	}
	nowMs := time.Now().UnixMilli()
	for {
		top, ok := a.heap.peekMin()
		if !ok || top.dueMs > nowMs {
			break
		}
		entry, _ := a.heap.popMin()
		if _, running := a.active[entry.hint]; running {
			continue
		}
		a.active[entry.hint] = entry
		a.queue.push(entry)
	}
	a.nextDueMs = 0
	a.armLocked()
	drainLow := a.checkDrainLowLocked()
	a.spawnWorkersLocked()
	a.mu.Unlock()
	if drainLow != nil {
		drainLow()
	}
}

func (a *alarmTimers) checkDrainLowLocked() func() {
	if !a.wasSaturated || a.onDrainLow == nil || a.heap == nil {
		return nil
	}
	c := float64(a.heap.len()) / float64(maxAlarmTimers)
	b := float64(a.heap.mem()) / float64(maxAlarmTimerBytes)
	if max(c, b) <= 0.75 {
		a.wasSaturated = false
		return a.onDrainLow
	}
	return nil
}

func (a *alarmTimers) maxPerNSLocked(limit int) int {
	if len(a.handled) <= 1 {
		return 0
	}
	return max(minAlarmDeliveries, (limit*3)/4)
}

func (a *alarmTimers) spawnWorkersLocked() {
	limit := a.limiter.limit()
	for a.deliveries < limit && a.queue.len() > 0 {
		a.deliveries++
		a.running.Go(a.deliverDue)
	}
}

// deliverDue drains queued alarms respecting the adaptive concurrency limit and
// per-namespace bulkhead, without leaking backing slices or spawning per-alarm goroutines.
func (a *alarmTimers) deliverDue() {
	a.mu.Lock()
	defer func() {
		a.deliveries--
		a.mu.Unlock()
	}()
	for a.started {
		limit := a.limiter.limit()
		if a.deliveries > limit {
			return
		}
		entry, ok := a.queue.pop(a.maxPerNSLocked(limit))
		if !ok {
			return
		}
		if _, still := a.active[entry.hint]; !still {
			continue
		}
		a.queue.onStart(entry.namespaceHash)
		inFlight := a.deliveries
		deliverFn := a.deliver
		a.mu.Unlock()

		start := time.Now()
		err := deliverFn(entry.hint)
		rtt := time.Since(start)

		a.mu.Lock()
		if !a.started {
			return
		}
		a.queue.onComplete(entry.namespaceHash)
		delete(a.active, entry.hint)
		if err != nil {
			if isAlarmOverload(err) {
				a.limiter.observeOverload()
			}
			retryEntry := entry
			retryEntry.dueMs = time.Now().Add(alarmRetryBackoff(entry.retry, err)).UnixMilli()
			retryEntry.retry++
			admitted, shed, didEvict := a.heap.pushBounded(retryEntry, maxAlarmTimers, maxAlarmTimerBytes)
			if admitted {
				a.armLocked()
			}
			if didEvict || !admitted {
				a.wasSaturated = true
				cb := a.onOverflow
				a.mu.Unlock()
				if cb != nil {
					cb(shed.shard, time.UnixMilli(shed.dueMs))
				}
				a.mu.Lock()
			}
		} else {
			a.limiter.observeSuccess(entry.namespaceHash, rtt, inFlight)
		}
		a.spawnWorkersLocked()
	}
}
