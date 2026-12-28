package durable

import (
	"context"
	"sync"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

// AlarmRouter separates advisory shard placement from the actor's fenced
// delivery. Dispatch must preserve the exact hint across the peer hop.
type AlarmRouter interface {
	OwnsAlarmShard(int) bool
	DispatchAlarm(context.Context, actor.Key, string) error
	// OwnsGC reports whether this node is the one that collects garbage.
	OwnsGC() bool
}

// RunAlarms scans until canceled or fenced. Pass nil for standalone use.
// Share the manager's immutable registry and stop before closing the manager.
func (p *Publisher) RunAlarms(ctx context.Context, m *actor.Manager, registry actor.Registry, router AlarmRouter) {
	if router != nil {
		p.SetGCOwner(router.OwnsGC)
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
		return m.TriggerAlarm(ctx, key, 0, hint)
	}
	if router != nil {
		dispatch = router.DispatchAlarm
	}
	run := func(shard int, interval time.Duration, name string, work func(context.Context) error) {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			if p.Ready() && (router == nil || router.OwnsAlarmShard(shard)) {
				call, done := p.tel.Start(ctx, name)
				done(work(call))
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
		repairInterval = time.Minute
	}
	var group sync.WaitGroup
	group.Go(func() { run(0, repairInterval, "alarm.repair", p.RepairAlarms) })
	for shard := range shards {
		group.Go(func() {
			s := alarmScanner{pub: p, shard: shard, names: names, slots: make(chan struct{}, 4), dispatch: dispatch}
			run(shard, 5*time.Second, "alarm.scan", s.scan)
			s.calls.Wait()
		})
	}
	// Older writers can add hints after an empty scan during a rolling
	// upgrade. Poll empty legacy shards less often until they have work.
	for shard := shards; shard < store.MaxAlarmShards; shard++ {
		group.Go(func() {
			s := alarmScanner{pub: p, shard: shard, names: names, slots: make(chan struct{}, 4), dispatch: dispatch}
			ticker := time.NewTicker(5 * time.Second)
			defer ticker.Stop()
			for {
				if p.Ready() && (router == nil || router.OwnsAlarmShard(shard)) {
					empty, _ := s.scanLegacy(ctx)
					if empty {
						ticker.Reset(15 * time.Second)
					} else {
						ticker.Reset(5 * time.Second)
					}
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
	return s.pub.scanAlarms(ctx, s.shard, time.Now(), func(h store.AlarmHint, hint string) error {
		key := actor.Key{Namespace: s.names[h.NamespaceHash], ID: h.ID}
		if key.Namespace == "" {
			return actor.ErrNotFound
		}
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
