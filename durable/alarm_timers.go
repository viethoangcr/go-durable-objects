package durable

import (
	"sync"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

const (
	maxAlarmTimers     = 100_000
	maxAlarmDeliveries = 64
	alarmRetryDelay    = 5 * time.Second
)

// alarmTimers delivers the alarms of this node that are due soon. It only saves time:
// the hints in the bucket are the truth, and the next list read finds what is not here.
type alarmTimers struct {
	mu         sync.Mutex
	handled    map[string]string // namespaces with an alarm handler, by hash
	deliver    func(hint string) error
	timers     map[string]*time.Timer // by hint, until it is delivered; nil while stopped
	due        []string
	deliveries int
	running    sync.WaitGroup
}

func (a *alarmTimers) start(handled map[string]string, deliver func(hint string) error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.handled, a.deliver, a.timers = handled, deliver, make(map[string]*time.Timer)
}

// stop drops all timers and waits for the deliveries in progress.
func (a *alarmTimers) stop() {
	a.mu.Lock()
	for _, t := range a.timers {
		t.Stop()
	}
	a.timers, a.due = nil, nil
	a.mu.Unlock()
	a.running.Wait()
}

// set starts a timer, unless the next list read finds the alarm early enough. It
// reports whether there was room for one.
func (a *alarmTimers) set(hint string) bool {
	h, ok := store.ParseHint(hint)
	wait := time.Until(h.Due())
	if !ok || wait > alarmHorizon {
		return true
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.timers == nil || a.timers[hint] != nil || a.handled[h.NamespaceHash] == "" {
		return true
	}
	if len(a.timers) >= maxAlarmTimers {
		return false
	}
	a.timers[hint] = time.AfterFunc(wait, func() { a.fire(hint) })
	return true
}

// drop removes the timer of an alarm that was replaced.
func (a *alarmTimers) drop(hint string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if t := a.timers[hint]; t != nil && t.Stop() {
		delete(a.timers, hint)
	}
}

func (a *alarmTimers) fire(hint string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.timers == nil {
		return
	}
	a.due = append(a.due, hint)
	if a.deliveries < maxAlarmDeliveries {
		a.deliveries++
		a.running.Go(a.deliverDue)
	}
}

// deliverDue delivers until no alarm is due. Alarms wait in a queue, not in goroutines.
func (a *alarmTimers) deliverDue() {
	a.mu.Lock()
	defer a.mu.Unlock()
	for len(a.due) > 0 {
		hint := a.due[0]
		a.due = a.due[1:]
		a.mu.Unlock()
		err := a.deliver(hint)
		a.mu.Lock()
		switch {
		case a.timers == nil:
		case err != nil:
			a.timers[hint] = time.AfterFunc(alarmRetryDelay, func() { a.fire(hint) })
		default:
			delete(a.timers, hint)
		}
	}
	a.deliveries--
}
