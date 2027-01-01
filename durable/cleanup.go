package durable

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

// Nobody looks at all actors to find the few that need cleaning. Whoever creates work
// for the cleanup writes a reminder first, and a pass reads only the reminders that are
// due. A reminder goes away only once nothing is left to delete.
const (
	cleanupInterval = time.Hour
	cleanupWorkers  = 32 // actors at a time
)

// pace is how fast history ages. Only tests change it.
type pace struct {
	// day is how far apart the reminders of an actor are, and the kept snapshots of a
	// small one.
	day time.Duration
	// A reminder falls due at least margin after the window of what it covers. Within
	// half of that, the work that it announces ends.
	margin time.Duration
}

// cleanupDue is when everything that is replaced now has left the window. It is a
// midnight, so that an actor gets at most one reminder a day.
func (p *Publisher) cleanupDue(now time.Time, window time.Duration) time.Time {
	return now.Add(window + p.clockError + p.pace.margin).Truncate(p.pace.day).Add(p.pace.day)
}

// remind makes sure that the actor is cleaned at due. A reminder that exists is fine.
func (p *Publisher) remind(ctx context.Context, k store.ActorKey, due time.Time) error {
	_, _, err := store.PutIfSettled(telemetry.WithPurpose(ctx, "gc"), p.data, k.Cleanup(due), []byte("1"), "")
	return classify(err)
}

func (p *Publisher) runCleanup(ctx context.Context) {
	tick := time.NewTicker(cleanupInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-tick.C:
			if err := p.cleanDue(telemetry.WithPurpose(ctx, "gc"), now); err != nil && ctx.Err() == nil {
				p.tel.Log().Warn("retention failed", "error", err)
			}
		}
	}
}

// cleanDue cleans the actors whose reminder is due, in the shards of this node. It
// costs one LIST for each shard, and nothing for an actor without a due reminder.
func (p *Publisher) cleanDue(ctx context.Context, now time.Time) error {
	var (
		group   sync.WaitGroup
		slots   = make(chan struct{}, cleanupWorkers)
		refused atomic.Int64 // failed deletes in a row
		mu      sync.Mutex
		failure error // the last one, to keep the result small
	)
	clean := func(k store.ActorKey, reminder string) {
		err := p.cleanActor(ctx, k, reminder, now)
		switch {
		case err == nil:
			refused.Store(0)
			return
		case errors.Is(err, errNotDeleted):
			refused.Add(1)
		}
		mu.Lock()
		defer mu.Unlock()
		failure = fmt.Errorf("%s: %w", k.Leader(), err)
	}
	var walks error
	for shard := range store.AlarmShards {
		if r := p.gcRouter.Load(); r != nil && !(*r).OwnsAlarmShard(shard) {
			continue
		}
		err := p.data.Walk(ctx, store.CleanupPrefix(shard), func(item store.ObjectMeta) error {
			k, due, ok := store.ParseCleanup(item.Key)
			if !ok {
				return nil
			}
			if due.After(now) {
				return store.ErrStopWalk
			}
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return ctx.Err()
			}
			if refused.Load() >= maxDeleteFailures {
				<-slots
				return errors.New("stopped: the store refuses deletes")
			}
			group.Go(func() {
				defer func() { <-slots }()
				clean(k, item.Key)
			})
			return nil
		})
		walks = errors.Join(walks, err)
	}
	group.Wait()
	return errors.Join(failure, walks)
}

// cleanActor cleans one actor and then deletes its reminder. If anything is left, it
// writes the next reminder before.
func (p *Publisher) cleanActor(ctx context.Context, k store.ActorKey, reminder string, now time.Time) error {
	next, failed := p.collect(ctx, k, now)
	if failed != nil {
		if !p.lease.live() {
			return failed // leave the reminder to a node that can use it
		}
		next = p.cleanupDue(now, 0) // try again tomorrow
	}
	if !next.IsZero() {
		if err := p.remind(ctx, k, next); err != nil {
			return errors.Join(failed, err)
		}
	}
	if err := p.data.DeleteImmutable(ctx, reminder); err != nil {
		return errors.Join(failed, fmt.Errorf("%w: %s: %w", errNotDeleted, reminder, err))
	}
	return failed
}
