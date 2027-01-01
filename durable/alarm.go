package durable

import (
	"context"
	"errors"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

// alarmReplaced follows a saved change of an actor's alarm. Either hint may be empty.
func (p *Publisher) alarmReplaced(old, hint string) {
	p.setAlarmTimer(hint)
	if old == "" {
		return
	}
	p.alarms.drop(old)
	select {
	case p.retiredHints <- old:
	default: // It is deleted when it falls due.
	}
}

// setAlarmTimer sets a timer for an alarm that this node has just saved or taken over. If
// there are too many, only the next read of its list finds it.
func (p *Publisher) setAlarmTimer(hint string) {
	if !p.alarms.set(hint) {
		p.tel.Alarms.WithLabelValues("no_timer").Inc()
	}
}

func (p *Publisher) cleanHints(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case key := <-p.retiredHints:
			if err := p.data.DeleteImmutable(ctx, key); err != nil {
				p.tel.Alarms.WithLabelValues("cleanup_error").Inc()
			}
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
