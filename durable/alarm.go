package durable

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

func (p *Publisher) retireHint(key string) {
	if key == "" {
		return
	}
	select {
	case p.retiredHints <- key:
	default: // The due scan also collects abandoned and superseded hints.
	}
}

func (p *Publisher) cleanHints(ctx context.Context) {
	st, ok := p.data.(collector)
	if !ok {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case key := <-p.retiredHints:
			if err := st.DeleteImmutable(ctx, key); err != nil {
				telemetry.Alarms.WithLabelValues("cleanup_error").Inc()
			}
		}
	}
}

// scanAlarms streams pages, retaining no fleet-sized list. A hint may
// precede its manifest CAS. Its body names the one guard under which that
// CAS can still succeed; wait for a different transition before deleting.
func (p *Publisher) scanAlarms(ctx context.Context, shard int, now time.Time, visit func(store.AlarmHint, string) error) error {
	st, ok := p.data.(collector)
	if !ok || shard < 0 || shard >= 16 {
		return actor.ErrInvalid
	}
	var failure error
	err := st.Walk(ctx, fmt.Sprintf("meta/alarms/%02x/", shard), func(item store.ObjectMeta) error {
		h, ok := store.ParseHint(item.Key)
		if !ok || int64(h.Millis) > now.UnixMilli() {
			return nil
		}
		m, _, err := p.read(ctx, h.Actor)
		switch {
		case err != nil:
			failure = err
		case !m.Deleted && m.Generation == h.Generation && m.Latest.Head.Alarm == item.Key:
			if err := visit(h, item.Key); err != nil {
				failure = err
			}
		default:
			guard, _, err := p.data.Get(ctx, item.Key)
			if err == nil && string(guard) != m.Transition.String() {
				err = st.DeleteImmutable(ctx, item.Key)
			}
			if err != nil && !errors.Is(err, store.ErrNotFound) {
				failure = err
			}
		}
		return ctx.Err()
	})
	return errors.Join(err, failure)
}

// RepairAlarms walks the authoritative directory independently of the
// wake index. Evicted actors and even a completely empty index recover
// without traffic. A racing replacement can only leave a stale unique key.
func (p *Publisher) RepairAlarms(ctx context.Context) error {
	st, ok := p.data.(collector)
	if !ok {
		return actor.ErrInvalid
	}
	var failure error
	err := st.Walk(ctx, "meta/do/", func(item store.ObjectMeta) error {
		if k, ok := store.ParseLeader(item.Key); ok {
			if err := p.repairAlarm(ctx, k); err != nil {
				failure = err
			}
		}
		return ctx.Err()
	})
	return errors.Join(err, failure)
}

func (p *Publisher) repairAlarm(ctx context.Context, k store.ActorKey) error {
	m, _, err := p.read(ctx, k)
	key := m.Latest.Head.Alarm
	if err != nil || m.Deleted || key == "" {
		return err
	}
	if _, _, err := p.data.Get(ctx, key); !errors.Is(err, store.ErrNotFound) {
		return err
	}
	_, created, err := store.PutIfSettled(ctx, p.data, key, []byte(m.Transition.String()), "")
	if created {
		telemetry.Alarms.WithLabelValues("repaired").Inc()
	}
	return err
}
