package durable

import (
	"context"
	"sync"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/seal"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

const (
	alarmScanInterval     = 5 * time.Second
	defaultRepairInterval = 24 * time.Hour
	maxRepairCheck        = time.Hour
	// An empty legacy shard is polled after legacyScanMin, then half as
	// often after each empty scan, up to once per legacyScanMax.
	legacyScanMin = 15 * time.Second
	legacyScanMax = 15 * time.Minute
)

// gcRouter spreads the deletion of old objects over the nodes.
type gcRouter interface {
	// OwnsAlarmShard reports whether this node follows the alarm hints and cleanup
	// reminders of a shard.
	OwnsAlarmShard(int) bool
	// OwnsGC reports whether this is the node that collects what no actor owns.
	OwnsGC() bool
}

// alarmRouter separates advisory shard placement from the actor's fenced
// delivery. Dispatch must preserve the exact hint across the peer hop.
type alarmRouter interface {
	gcRouter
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
	nsMap := make(map[string]bool, len(names))
	for nsHash := range names {
		nsMap[nsHash] = true
	}
	p.alarmNamespaces.Store(&nsMap)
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
	// run works at once and then every interval, however long the work takes, or at every
	// check if interval is 0. A failed run, or a shard gained when one is overdue, waits
	// only for the next check.
	run := func(shard int, check, interval time.Duration, name string, work func(context.Context) error) {
		ticker := time.NewTicker(check)
		defer ticker.Stop()
		var next time.Time
		for {
			if now := time.Now(); !now.Before(next) && p.Ready() && (router == nil || router.OwnsAlarmShard(shard)) {
				call, done := p.tel.Start(ctx, name)
				err := work(call)
				done(err)
				if err == nil {
					next = now.Add(interval - check/2) // the nearest check
				}
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}
	shards := p.AlarmShards()
	repairInterval := p.alarmRepairInterval
	if repairInterval <= 0 {
		repairInterval = defaultRepairInterval
	}
	var group sync.WaitGroup
	// Split the interval evenly into checks at most maxRepairCheck apart.
	repairCheck := repairInterval / ((repairInterval-1)/maxRepairCheck + 1)
	group.Go(func() { run(0, repairCheck, repairInterval, "alarm.repair", p.repairAlarms) })
	for shard := range shards {
		group.Go(func() {
			s := alarmScanner{pub: p, shard: shard, names: names, slots: make(chan struct{}, 4), dispatch: dispatch}
			run(shard, alarmScanInterval, 0, "alarm.scan", s.scan)
			s.calls.Wait()
		})
	}
	// Older writers, and pods with more active shards, can still add hints
	// to a legacy shard. Back off while it stays empty.
	for shard := shards; shard < store.MaxAlarmShards; shard++ {
		group.Go(func() {
			s := alarmScanner{pub: p, shard: shard, names: names, slots: make(chan struct{}, 4), dispatch: dispatch}
			// The ticker stays fast so that gaining the shard is noticed at once.
			ticker := time.NewTicker(alarmScanInterval)
			defer ticker.Stop()
			var backoff, wait time.Duration
			for {
				if !p.Ready() || (router != nil && !router.OwnsAlarmShard(shard)) {
					backoff, wait = 0, 0
				} else if wait -= alarmScanInterval; wait <= 0 {
					if empty, _ := s.scanLegacy(ctx); empty {
						backoff = min(max(2*backoff, legacyScanMin), legacyScanMax)
					} else {
						backoff = 0
					}
					wait = backoff
				}
				select {
				case <-ctx.Done():
					s.calls.Wait()
					return
				case <-ticker.C:
				}
			}
		})
	}
	group.Wait()
}

type alarmScanner struct {
	pub      *Publisher
	shard    int
	names    map[string]string
	slots    chan struct{}
	calls    sync.WaitGroup
	dispatch func(context.Context, actor.Key, string) error
}

func (s *alarmScanner) scan(ctx context.Context) error {
	return s.pub.scanAlarms(ctx, s.shard, time.Now(), true, func(h store.AlarmHint, hint string) error {
		key := actor.Key{Namespace: s.names[h.NamespaceHash], ID: h.ID}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case s.slots <- struct{}{}:
		}
		s.calls.Go(func() {
			defer func() { <-s.slots }()
			call, cancel := context.WithTimeout(ctx, 16*time.Minute)
			defer cancel()
			call, done := s.pub.tel.Start(call, "alarm.dispatch")
			done(s.dispatch(call, key, hint))
		})
		return nil
	})
}

func (s *alarmScanner) scanLegacy(ctx context.Context) (empty bool, err error) {
	hasAny := false
	err = s.pub.data.Walk(telemetry.WithPurpose(ctx, "alarm"), store.AlarmShardPrefix(s.shard), func(store.ObjectMeta) error {
		hasAny = true
		return store.ErrStopWalk
	})
	if err != nil || !hasAny {
		return err == nil && !hasAny, err
	}
	return false, s.scan(ctx)
}
