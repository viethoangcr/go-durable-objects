package durable

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/seal"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

const (
	alarmScanInterval = 5 * time.Minute
	// alarmHorizon is how far ahead timers are set. It exceeds the interval, to cover a
	// slow LIST and the clocks of two nodes.
	alarmHorizon = alarmScanInterval + 30*time.Second
	// shardRetryDelay is the wait after a failed read, and between ownership checks.
	shardRetryDelay = 5 * time.Second
)

// gcRouter spreads the deletion of old objects over the nodes.
type gcRouter interface {
	// OwnsAlarmShard reports whether this node follows the alarm hints and cleanup
	// reminders of a shard.
	OwnsAlarmShard(int) bool
	// OwnsGC reports whether this is the node that collects what no actor owns.
	OwnsGC() bool
}

// shardOwner spreads the work on the 16 lists over the nodes.
type shardOwner interface {
	OwnsAlarmShard(int) bool
	// MembersChanged returns a channel that closes when a node joins, drains or is gone.
	MembersChanged() <-chan struct{}
}

// alarmRouter separates advisory shard placement from the actor's fenced
// delivery. Dispatch must preserve the exact hint across the peer hop.
type alarmRouter interface {
	gcRouter
	shardOwner
	DispatchAlarm(context.Context, actor.Key, string) error
}

// RunAlarms delivers due alarms to m until ctx is canceled or the lease is lost.
// Share the manager's immutable registry and stop before closing the manager.
func (p *Publisher) RunAlarms(ctx context.Context, m *actor.Manager, registry actor.Registry) {
	p.runAlarms(ctx, m, registry, nil)
}

// runAlarms delivers through router, or directly to m if it is nil.
func (p *Publisher) runAlarms(ctx context.Context, m *actor.Manager, registry actor.Registry, router alarmRouter) {
	if router != nil {
		p.setGCRouter(router)
	}
	names := make(map[string]string)
	for name, def := range registry {
		if def.Alarm != nil {
			names[store.NamespaceHash(name)] = name
		}
	}
	if len(names) == 0 {
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-p.Done():
			cancel()
		case <-ctx.Done():
		}
	}()
	dispatch := func(ctx context.Context, key actor.Key, hint string) error {
		return m.Cluster(seal.Token{}).TriggerAlarm(ctx, key, 0, hint)
	}
	if router != nil {
		dispatch = router.DispatchAlarm
	}
	p.alarms.start(names, func(hint string) error { return p.deliverAlarm(ctx, names, hint, dispatch) })
	defer p.alarms.stop()
	p.readShards(ctx, router, func(ctx context.Context, shard int) error {
		ctx, done := p.tel.Start(ctx, "alarm.scan")
		err := p.scanAlarms(ctx, shard, names)
		done(err)
		return err
	})
}

// readShards reads each list that this node owns now, every alarmScanInterval, and when
// the members change: a node that is gone took its timers with it, and its lists have a
// new owner. A nil owner means that there is only one node. It returns when ctx ends.
func (p *Publisher) readShards(ctx context.Context, owner shardOwner, read func(ctx context.Context, shard int) error) {
	var group sync.WaitGroup
	for shard := range store.AlarmShards {
		group.Go(func() {
			for ctx.Err() == nil {
				var changed <-chan struct{}
				if owner != nil {
					changed = owner.MembersChanged() // before the check, to miss no change
				}
				wait := shardRetryDelay
				if p.Ready() && (owner == nil || owner.OwnsAlarmShard(shard)) && read(ctx, shard) == nil {
					wait = alarmScanInterval
				}
				select {
				case <-ctx.Done():
				case <-changed:
				case <-time.After(wait):
				}
			}
		})
	}
	group.Wait()
}

var errTooManyAlarms = errors.New("too many alarms are due soon; some will be late")

// scanAlarms sets timers for the alarms of a list that are due before the next scan. The
// keys sort by time, so it reads only the beginning.
func (p *Publisher) scanAlarms(ctx context.Context, shard int, names map[string]string) error {
	now := time.Now()
	unhandled := 0
	err := p.data.Walk(telemetry.WithPurpose(ctx, "alarm"), store.AlarmShardPrefix(shard), func(item store.ObjectMeta) error {
		h, ok := store.ParseHint(item.Key)
		switch {
		case !ok:
		case h.Due().After(now.Add(alarmHorizon)):
			return store.ErrStopWalk
		case names[h.NamespaceHash] == "":
			if !h.Due().After(now) {
				unhandled++
			}
		case !p.alarms.set(item.Key):
			return errTooManyAlarms // read again soon: there is room once some are delivered
		}
		return ctx.Err()
	})
	if unhandled > 0 {
		p.tel.Log().Warn("due alarms belong to namespaces without an alarm handler", "shard", shard, "alarms", unhandled)
	}
	if errors.Is(err, errTooManyAlarms) {
		p.tel.Log().Warn(err.Error(), "shard", shard)
	}
	return err
}
