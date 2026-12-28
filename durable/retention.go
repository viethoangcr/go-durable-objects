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

// maxDeleteFailures failed deletes in a row end the walk: the store refuses
// all deletes, and the next daily walk tries again.
const maxDeleteFailures = 5

// LIST discovers candidates only. The floor can only advance: every future
// snapshot must cover a later batch, and a generation is never resurrected.
//
// Finding the floor costs reads and verifying it downloads a whole snapshot, so
// each happens once per actor and only when a key is there to delete. If either
// fails, nothing more of that actor is deleted.
func (p *Publisher) collect(ctx context.Context, now time.Time) error {
	var actor store.ActorKey
	var m manifest
	var floor reference
	var searched, verified bool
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
		if actor != d.Actor {
			actor, floor, searched, verified = d.Actor, reference{}, false, false
			var err error
			if m, _, err = p.read(ctx, actor); err != nil {
				m, failure = manifest{}, err
			}
		}
		// No floor is above the installed snapshot, so a key that this
		// one would keep is kept by every floor.
		if !m.collectable(d, m.Snapshot) {
			return nil
		}
		if !searched && !m.Deleted {
			var err error
			if floor, err = p.floor(ctx, actor, m, p.recoveryCutoff(now)); err != nil {
				m, failure = manifest{}, err
				return nil
			}
			searched = true
		}
		if !m.collectable(d, floor) {
			return nil
		}
		// Recheck the durable replacement before any destructive I/O.
		if !verified && floor.Batch > 1 {
			if err := p.verifySnapshot(ctx, actor, m.Generation, floor); err != nil {
				m, failure = manifest{}, err
				return nil
			}
			verified = true
		}
		if err := p.data.DeleteImmutable(ctx, item.Key); err != nil {
			refused = err
			if failures++; failures == maxDeleteFailures {
				return fmt.Errorf("stopped after %d failed deletes in a row", failures)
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
	// Only a prior epoch can be proven unable to install its staged
	// suffix. Never infer orphanhood from the age of a pending upload.
	frontier := m.Latest
	if d.Snapshot {
		frontier = m.Snapshot
	}
	orphan := d.Epoch < m.Epoch && d.Generation == m.Generation &&
		d.TXID > uint64(frontier.Head.Pos.TXID)
	return retired || covered || orphan
}

// floor returns the newest snapshot whose batch was confirmed by cutoff, or the
// zero reference if none was. The caller verifies its body.
func (p *Publisher) floor(ctx context.Context, k store.ActorKey, m manifest, cutoff time.Time) (reference, error) {
	for r := m.Snapshot; r.Batch > 1; {
		link, err := p.previous(ctx, k, m.Generation, r)
		if err != nil {
			return reference{}, err
		}
		confirmed, err := p.confirmedByLink(ctx, k, m.Generation, m, link)
		if err != nil {
			return reference{}, err
		}
		if !confirmed.After(cutoff) {
			return r, nil
		}
		r = link.Previous
	}
	return reference{}, nil
}
