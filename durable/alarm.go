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
		p.tel.Alarms.WithLabelValues("cleanup_dropped").Inc()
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

// scanAlarms streams pages, retaining no fleet-sized list. A hint may
// precede its manifest CAS. Its body names the one guard under which that
// CAS can still succeed; wait for a different transition before deleting.
// It reads only hints of namespaces with an alarm handler here, or, if
// registered is false, only the others.
func (p *Publisher) scanAlarms(ctx context.Context, shard int, now time.Time, registered bool, visit func(store.AlarmHint, string) error) error {
	if shard < 0 || shard >= store.MaxAlarmShards {
		return actor.ErrInvalid
	}
	var failure error
	err := p.data.Walk(telemetry.WithPurpose(ctx, "alarm"), fmt.Sprintf("meta/alarms/%02x/", shard), func(item store.ObjectMeta) error {
		h, ok := store.ParseHint(item.Key)
		if !ok {
			return nil
		}
		// asc(atMillis) is pure lowercase ASCII hex (verified by startup probe),
		// so the first future hint terminates the scan cleanly.
		if int64(h.Millis) > now.UnixMilli() {
			return store.ErrStopWalk
		}
		if ns := p.alarmNamespaces.Load(); ns != nil && (*ns)[h.NamespaceHash] != registered {
			return nil
		}
		m, _, err := p.read(telemetry.WithPurpose(ctx, "alarm"), h.Actor)
		switch {
		case err != nil:
			failure = err
		case !m.Deleted && m.Generation == h.Generation && m.Latest.Head.Alarm == item.Key:
			if err := visit(h, item.Key); err != nil {
				failure = err
			}
		default:
			guard, _, err := p.data.Get(telemetry.WithPurpose(ctx, "alarm"), item.Key)
			if err == nil && string(guard) != m.Transition.String() {
				err = p.data.DeleteImmutable(telemetry.WithPurpose(ctx, "alarm"), item.Key)
			}
			if err != nil && !errors.Is(err, store.ErrNotFound) {
				failure = err
			}
		}
		return ctx.Err()
	})
	return errors.Join(err, failure)
}

// repairAlarms walks the authoritative directory independently of the
// wake index. When alarmNamespaces is populated it scans only those namespace
// prefixes rather than every actor in the bucket.
func (p *Publisher) repairAlarms(ctx context.Context) error {
	prefixes := []string{"meta/do/"}
	if nsPtr := p.alarmNamespaces.Load(); nsPtr != nil && len(*nsPtr) > 0 {
		prefixes = prefixes[:0]
		for nsHash := range *nsPtr {
			prefixes = append(prefixes, "meta/do/"+nsHash+"/")
		}
	}
	var failure error
	actx := telemetry.WithPurpose(ctx, "alarm")
	for _, prefix := range prefixes {
		err := p.data.Walk(actx, prefix, func(item store.ObjectMeta) error {
			if k, ok := store.ParseLeader(item.Key); ok {
				if err := p.repairAlarm(actx, k); err != nil {
					failure = err
				}
			}
			return ctx.Err()
		})
		failure = errors.Join(failure, err)
	}
	return errors.Join(failure, p.sweepUnregistered(ctx))
}

// sweepUnregistered deletes outdated hints of namespaces without an alarm handler
// here. The 5 s scan skips them, so that they cannot delay the alarms it delivers.
// Due ones stay, since another release may still handle them.
func (p *Publisher) sweepUnregistered(ctx context.Context) error {
	if p.alarmNamespaces.Load() == nil {
		return nil
	}
	due := 0
	var failure error
	for shard := range store.MaxAlarmShards {
		failure = errors.Join(failure, p.scanAlarms(ctx, shard, time.Now(), false, func(store.AlarmHint, string) error {
			due++
			return nil
		}))
	}
	if due > 0 {
		p.tel.Log().Warn("due alarms belong to namespaces without an alarm handler", "alarms", due)
	}
	return failure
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
		p.tel.Alarms.WithLabelValues("repaired").Inc()
	}
	return err
}
