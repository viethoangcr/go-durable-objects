package durable

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

// Neither a fast reader nor a fast collector may shorten the window.
func (p *Publisher) recoveryCutoff(now time.Time) time.Time {
	return now.Add(-retention - p.clockError)
}

// probeAge is how long the objects of a startup probe stay. A probe takes seconds.
const probeAge = 24 * time.Hour

// sweepProbes deletes the objects that startup probes left behind.
func (p *Publisher) sweepProbes(ctx context.Context, now time.Time) error {
	var refused error
	failures := 0
	err := p.data.Walk(ctx, store.ProbePrefix, func(item store.ObjectMeta) error {
		if !store.IsProbe(item.Key) || now.Sub(item.LastModified) < probeAge {
			return nil
		}
		if err := p.data.DeleteImmutable(ctx, item.Key); err != nil {
			refused = fmt.Errorf("delete %s: %w", item.Key, err)
			if failures++; failures == maxDeleteFailures {
				return fmt.Errorf("stopped after %d failed deletes in a row", failures)
			}
			return nil
		}
		failures = 0
		return nil
	})
	return errors.Join(refused, err)
}

// maxDeleteFailures actors, heartbeats or probes in a row with a failed delete end the
// pass: the store probably refuses all deletes.
const maxDeleteFailures = 5

// collection is what one pass knows about the actor it has reached. An empty
// manifest matches no object, so clearing m skips the rest of the actor.
type collection struct {
	actor              store.ActorKey
	m                  manifest
	floor              reference
	searched, verified bool // floor was looked up, and its body checked
}

// LIST discovers candidates only. The floor can only advance: every future
// snapshot must cover a later batch, and a generation is never resurrected.
//
// Finding the floor costs reads and verifying it downloads a whole snapshot, so
// each happens once per actor and only when a key is there to delete. If either
// fails, or a delete does, the pass goes on with the next actor.
func (p *Publisher) collect(ctx context.Context, now time.Time) error {
	var c collection
	var failure, refused error // the last of each, to keep the result small
	failures := 0
	err := p.data.Walk(ctx, "data/do/", func(item store.ObjectMeta) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		d, ok := store.ParseDataKey(item.Key)
		if !ok {
			return nil
		}
		if c.actor != d.Actor {
			c = collection{actor: d.Actor}
			m, _, err := p.read(ctx, c.actor)
			if err != nil {
				failure = fmt.Errorf("%s: %w", c.actor.Leader(), err)
				return nil
			}
			c.m = m
		}
		// No floor is above the installed snapshot, so a key that this
		// one would keep is kept by every floor.
		if !c.m.collectable(d, c.m.Snapshot) {
			return nil
		}
		if !c.searched && !c.m.Deleted {
			floor, err := p.floor(ctx, c.actor, c.m, p.recoveryCutoff(now))
			if err != nil {
				c.m, failure = manifest{}, err
				return nil
			}
			c.floor, c.searched = floor, true
		}
		if !c.m.collectable(d, c.floor) {
			return nil
		}
		// Recheck the durable replacement before any destructive I/O.
		if !c.verified && c.floor.Batch > 1 {
			if err := p.verifySnapshot(ctx, c.actor, c.m.Generation, c.floor); err != nil {
				failure = fmt.Errorf("%s: %w", c.floor.key(c.actor, c.m.Generation), err)
				c.m = manifest{}
				return nil
			}
			c.verified = true
		}
		if err := p.data.DeleteImmutable(ctx, item.Key); err != nil {
			c.m, refused = manifest{}, fmt.Errorf("delete %s: %w", item.Key, err)
			if failures++; failures == maxDeleteFailures {
				return fmt.Errorf("stopped after failed deletes for %d actors in a row", failures)
			}
			return nil
		}
		failures = 0
		return nil
	})
	return errors.Join(failure, refused, err)
}

// collectable reports whether d may be deleted once floor, a snapshot of m's
// generation or the zero reference, is verified and older than the window.
func (m manifest) collectable(d store.DataKey, floor reference) bool {
	// A later generation observed on another page has a strictly
	// higher epoch. It was not retired by this manifest.
	retired := d.Epoch < m.Epoch && (d.Generation != m.Generation || m.Deleted)
	// Single-object .seg files are covered atomically once their highest
	// TXID is at or below the verified 7-day snapshot floor.
	tx := uint64(floor.Head.Pos.TXID)
	covered := d.Generation == m.Generation &&
		(d.TXID < tx || (d.Extension == "ltx" || d.Segment) && !d.Snapshot && d.TXID == tx)
	// Only an ended epoch can be proven unable to install its staged suffix:
	// a prior one, or the current one once released, since the release used up
	// its guard and the next claim takes a new epoch. Never infer orphanhood
	// from the age of a pending upload.
	ended := d.Epoch < m.Epoch || d.Epoch == m.Epoch && m.Owner == (store.ID{})
	frontier := m.Latest
	if d.Snapshot {
		frontier = m.Snapshot
	}
	orphan := ended && d.Generation == m.Generation &&
		d.TXID > uint64(frontier.Head.Pos.TXID)
	return retired || covered || orphan
}

// floor returns the newest snapshot whose batch was confirmed by cutoff, or the
// zero reference if none was. The caller verifies its body.
func (p *Publisher) floor(ctx context.Context, k store.ActorKey, m manifest, cutoff time.Time) (reference, error) {
	for r := m.Snapshot; r.Batch > 1; {
		link, err := p.previous(ctx, k, m.Generation, r)
		if err != nil {
			return reference{}, fmt.Errorf("%s: %w", indexKey(r.key(k, m.Generation)), err)
		}
		confirmed, err := p.confirmedByLink(ctx, k, m.Generation, m, link)
		if err != nil {
			return reference{}, fmt.Errorf("publication time of %s: %w", r.key(k, m.Generation), err)
		}
		if !confirmed.After(cutoff) {
			return r, nil
		}
		r = link.Previous
	}
	return reference{}, nil
}
