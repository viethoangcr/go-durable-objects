package durable

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

const (
	maxRetiredHints   = 65_536
	maxRetiredWorkers = 16
)

// retiredHintPool deduplicates and buffers replaced alarm hints in a bounded ring
// queue and drains them with 1..maxRetiredWorkers dynamically scaled goroutines.
type retiredHintPool struct {
	mu      sync.Mutex
	buf     []string
	head    int
	count   int
	queued  map[string]struct{}
	wake    chan struct{}
	workers int
}

func newRetiredHintPool() *retiredHintPool {
	return &retiredHintPool{
		queued: make(map[string]struct{}, 256),
		wake:   make(chan struct{}, 1),
	}
}

func (r *retiredHintPool) push(key string) {
	r.mu.Lock()
	if _, dup := r.queued[key]; dup || r.count >= maxRetiredHints {
		r.mu.Unlock()
		return
	}
	if r.count == len(r.buf) {
		next := make([]string, max(len(r.buf)*2, 64))
		if r.count > 0 {
			n := copy(next, r.buf[r.head:])
			copy(next[n:], r.buf[:r.head])
		}
		r.buf = next
		r.head = 0
	}
	r.buf[(r.head+r.count)%len(r.buf)] = key
	r.count++
	r.queued[key] = struct{}{}
	r.mu.Unlock()
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

func (r *retiredHintPool) pop() (string, int, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.count == 0 {
		return "", 0, false
	}
	key := r.buf[r.head]
	r.buf[r.head] = ""
	r.head = (r.head + 1) % len(r.buf)
	r.count--
	delete(r.queued, key)
	if len(r.buf) > 256 && r.count*4 < len(r.buf) {
		next := make([]string, max(r.count*2, 64))
		if r.count > 0 {
			if r.head+r.count <= len(r.buf) {
				copy(next, r.buf[r.head:r.head+r.count])
			} else {
				n := copy(next, r.buf[r.head:])
				copy(next[n:], r.buf[:r.count-n])
			}
		}
		r.buf = next
		r.head = 0
	}
	return key, r.count, true
}

// alarmReplaced follows a saved change of an actor's alarm. Either hint may be empty.
func (p *Publisher) alarmReplaced(old, hint string) {
	p.setAlarmTimer(hint)
	if old == "" {
		return
	}
	p.alarms.drop(old)
	p.retiredHints.push(old)
}

// setAlarmTimer sets a timer for an alarm that this node has just saved or taken over. If
// there are too many, only the next read of its list finds it.
func (p *Publisher) setAlarmTimer(hint string) {
	admitted, beyond := p.alarms.setWithHorizon(hint, 0)
	if !admitted {
		p.tel.Alarms.WithLabelValues("no_timer").Inc()
		return
	}
	if beyond {
		if h, ok := store.ParseHint(hint); ok {
			p.alarmScan.noteLocalUncached(int(h.Actor.Shard()), h.Due())
		}
	}
}

func (p *Publisher) cleanHints(ctx context.Context) {
	var helpers sync.WaitGroup
	defer helpers.Wait()
	r := p.retiredHints
	deleteOne := func(key string) {
		if err := p.data.DeleteImmutable(ctx, key); err != nil && ctx.Err() == nil {
			p.tel.Alarms.WithLabelValues("cleanup_error").Inc()
		}
	}
	spawnHelpers := func(depth int) {
		want := min(maxRetiredWorkers-1, depth/64)
		r.mu.Lock()
		for r.workers < want {
			r.workers++
			helpers.Go(func() {
				defer func() {
					r.mu.Lock()
					r.workers--
					r.mu.Unlock()
				}()
				for ctx.Err() == nil {
					key, _, ok := r.pop()
					if !ok {
						return
					}
					deleteOne(key)
				}
			})
		}
		r.mu.Unlock()
	}
	for {
		for ctx.Err() == nil {
			key, rem, ok := r.pop()
			if !ok {
				break
			}
			if rem >= 64 {
				spawnHelpers(rem)
			}
			deleteOne(key)
		}
		select {
		case <-ctx.Done():
			return
		case <-r.wake:
		}
	}
}

var errAlarmUnsettled = errors.New("the save that sets this alarm may still succeed")

// deliverAlarm runs a due alarm, or deletes its hint if the actor does not want it. An
// error asks for another try soon.
func (p *Publisher) deliverAlarm(ctx context.Context, names map[string]string, hint string, dispatch func(context.Context, actor.Key, string) error) error {
	h, ok := store.ParseHint(hint)
	if !ok {
		return nil
	}
	if !p.hasAlarm(h.Actor, hint) {
		if wanted, err := p.settleHint(telemetry.WithPurpose(ctx, "alarm"), h, hint); !wanted {
			return err
		}
	}
	call, cancel := context.WithTimeout(ctx, 16*time.Minute)
	defer cancel()
	call, done := p.tel.Start(call, "alarm.dispatch")
	err := dispatch(call, actor.Key{Namespace: names[h.NamespaceHash], ID: h.ID}, hint)
	done(err)
	return err
}

// hasAlarm reports whether a session of this node has the alarm. Another node may have
// taken over unnoticed, so false does not mean that the alarm is not wanted.
func (p *Publisher) hasAlarm(k store.ActorKey, hint string) bool {
	v, _ := p.active.Load(k)
	s, ok := v.(*session)
	if !ok || !s.mu.TryLock() { // a save or compaction can hold the lock for long
		return false
	}
	defer s.mu.Unlock()
	return !s.closed && !s.released && s.m.Latest.Head.Alarm == hint
}

// settleHint reads from the bucket whether the actor wants the alarm, and deletes the
// hint if it never will. A hint is written before its save, and holds the one transition
// that this save can replace. While the manifest still has it, the save may succeed.
func (p *Publisher) settleHint(ctx context.Context, h store.AlarmHint, hint string) (wanted bool, err error) {
	m, _, err := p.read(ctx, h.Actor)
	if err != nil {
		return false, err
	}
	if !m.Deleted && m.Generation == h.Generation && m.Latest.Head.Alarm == hint {
		return true, nil
	}
	guard, _, err := p.data.Get(ctx, hint)
	if err == nil && string(guard) == m.Transition.String() {
		if time.Since(h.Due()) > alarmScanInterval {
			return false, nil // probably left by a crash: each list read looks again
		}
		return false, errAlarmUnsettled
	}
	if err == nil {
		err = p.data.DeleteImmutable(ctx, hint)
	}
	if errors.Is(err, store.ErrNotFound) {
		err = nil
	}
	return false, err
}
