package actor

import (
	"math/rand/v2"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

func markProvisional(r *result) {
	if r.err != nil {
		return
	}
	if r.response == nil {
		r.response = &Response{}
	}
	if r.response.Metadata == nil {
		r.response.Metadata = map[string]string{"provisional": "true"}
	} else {
		r.response.Metadata["provisional"] = "true"
	}
}

// wbState tracks per-instance opt-in write-behind deadlines, dirty gauges, and
// flush scheduling inside the actor's turn loop.
type wbState struct {
	a        *instance
	window   time.Duration
	deadline time.Time
	missed   bool
}

func newWBState(a *instance) wbState {
	return wbState{a: a, window: a.def.WriteBehindWindow}
}

func (w *wbState) enabled() bool { return w.window > 0 }

func (w *wbState) clearDirty() {
	if w.a.dirty.CompareAndSwap(true, false) {
		w.a.dirtySince.Store(0)
		w.a.m.tel.WriteBehindDirty.Dec()
		w.a.m.dirtyActors.Add(-1)
	}
	w.deadline = time.Time{}
}

func (w *wbState) checkDeadline(now time.Time) bool {
	if w.window > 0 && !w.deadline.IsZero() && now.After(w.deadline) {
		w.missed = true
		return true
	}
	return false
}

func (w *wbState) forceDurable(c *call) bool {
	return c.method.RequireDurable || c.stream != nil || c.method.alarmHint != ""
}

func (w *wbState) extendBatchDeadline(deadline time.Time, c *call) time.Time {
	if w.window <= 0 || w.forceDurable(c) {
		return deadline
	}
	if minWB := time.Now().Add(w.window + 10*time.Second); minWB.After(deadline) {
		deadline = minWB
	}
	if !w.deadline.IsZero() {
		if minWB := w.deadline.Add(10 * time.Second); minWB.After(deadline) {
			deadline = minWB
		}
	}
	return deadline
}

func (w *wbState) canProvisional(c *call, pending *batch, next Head, r result) bool {
	ok := w.window > 0 && !w.missed && !w.forceDurable(c) &&
		next.Schema == pending.base.Schema && next.Alarm == pending.base.Alarm &&
		len(r.events) == 0 && len(r.effects) == 0 && r.err == nil && w.a.m.live()
	if ok && !w.a.dirty.Load() && w.a.m.opts.Durability.MaxDirtyActors > 0 &&
		int(w.a.m.dirtyActors.Load()) >= w.a.m.opts.Durability.MaxDirtyActors {
		return false
	}
	return ok
}

func (w *wbState) flushTimer(until time.Time) <-chan time.Time {
	maxJitter := min(500*time.Millisecond, w.window/10)
	var jitter time.Duration
	if maxJitter > 0 {
		jitter = rand.N(maxJitter)
	}
	reserve := min(time.Second, w.window/5) + jitter
	if rem := time.Until(until) - reserve; rem > 0 {
		return time.After(rem)
	}
	return nil
}

// recordMutation marks the actor dirty, updates retained provisional bytes,
// extends batch deadline, and returns the updated flush channel.
func (w *wbState) recordMutation(pending *batch, dataLen int, flush <-chan time.Time) <-chan time.Time {
	now := time.Now()
	if pending.firstDirtyAt.IsZero() {
		pending.firstDirtyAt = now
	}
	if w.a.dirty.CompareAndSwap(false, true) {
		w.deadline = now.Add(w.window)
		w.a.dirtySince.Store(now.UnixNano())
		w.a.m.dirtyActors.Add(1)
		w.a.m.tel.WriteBehindDirty.Inc()
		flush = w.flushTimer(w.deadline)
	}
	if minDL := w.deadline.Add(10 * time.Second); minDL.After(pending.deadline) {
		pending.deadline = minDL
	}
	pending.provisional = true
	pending.retainedBytes += dataLen
	if pending.dataBytes >= store.MaxBatchBytes/2 || pending.retainedBytes >= w.a.m.opts.Admission.MaxBytes/2 {
		flush = nil
	}
	return flush
}

func (w *wbState) onFlightDone(pending *batch, flush <-chan time.Time) <-chan time.Time {
	if pending == nil || len(pending.files) == 0 {
		w.clearDirty()
		w.missed = false
		return flush
	}
	if w.window > 0 && !pending.firstDirtyAt.IsZero() {
		w.deadline = pending.firstDirtyAt.Add(w.window)
		w.a.dirtySince.Store(pending.firstDirtyAt.UnixNano())
		if len(pending.results) > 0 {
			return nil // callers wait for this group: publish it now
		}
		return w.flushTimer(w.deadline)
	}
	return flush
}
