package durable

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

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

var errNotDeleted = errors.New("object not deleted")

// collect deletes the objects of one actor that neither its newest version nor the
// window needs. It returns when to look again for what it left, if anything.
//
// LIST discovers candidates only. The floor can only advance: every future
// snapshot must cover a later batch, and a generation is never resurrected.
//
// Finding the floor costs reads and verifying it downloads a whole snapshot, so
// each happens only when a key is there to delete. The first failure ends the pass.
func (p *Publisher) collect(ctx context.Context, k store.ActorKey, now time.Time) (next time.Time, err error) {
	m, v, err := p.read(ctx, k)
	if errors.Is(err, store.ErrNotFound) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, err
	}
	fenced := false // nobody can still write the pointer that they read before now
	// Release for an owner that is gone. Only then is an object that it has not
	// installed certain to stay unused.
	if m.Owner != (store.ID{}) && m.Owner != p.lease.node && p.lease.eligible(ctx, m.Owner) == nil {
		m.Owner = store.ID{}
		if _, err := p.transition(ctx, k, &m, v); err != nil {
			return time.Time{}, err
		}
		fenced = true
	}
	left, pending := false, false
	var (
		floor    reference
		unneeded map[string]bool
	)
	searched, verified := m.Deleted, false
	inUse := strings.TrimSuffix(m.Snapshot.key(k, m.Generation), ".ltx")
	remove := func(key string) error {
		if err := p.data.DeleteImmutable(ctx, key); err != nil {
			return fmt.Errorf("%w: %s: %w", errNotDeleted, key, err)
		}
		return nil
	}
	err = p.data.Walk(ctx, k.AllData(), func(item store.ObjectMeta) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		d, ok := store.ParseDataKey(item.Key)
		if !ok {
			return nil
		}
		// A snapshot must cover a later batch than the one in use. So another copy of
		// that one, from a failed upload or an owner that is gone, is never used.
		if !m.Deleted && d.Snapshot && d.Generation == m.Generation &&
			d.TXID == uint64(m.Snapshot.Head.Pos.TXID) && !strings.HasPrefix(item.Key, inUse) {
			if m.Snapshot.Batch > 1 {
				if err := p.verifySnapshot(ctx, k, m.Generation, m.Snapshot); err != nil {
					return fmt.Errorf("%s: %w", m.Snapshot.key(k, m.Generation), err)
				}
			}
			return remove(item.Key)
		}
		// No floor is above the installed snapshot, so a key that this
		// one would keep is kept by every floor.
		if !m.collectable(d, m.Snapshot) {
			pending = pending || m.pending(d)
			return nil
		}
		if !searched {
			// A claim may have read its clock before now and not have landed yet. It could
			// still promise what is too old by now, so let it fail.
			if m.Owner == (store.ID{}) && !fenced && m.hasHistory() {
				if _, err := p.transition(ctx, k, &m, v); err != nil {
					return err
				}
			}
			if floor, unneeded, err = p.floor(ctx, k, m, now); err != nil {
				return err
			}
			searched = true
		}
		if !m.collectable(d, floor) && !unneeded[item.Key] {
			left = true
			return nil
		}
		// Recheck the durable replacement before any destructive I/O.
		if !verified && floor.Batch > 1 {
			if err := p.verifySnapshot(ctx, k, m.Generation, floor); err != nil {
				return fmt.Errorf("%s: %w", floor.key(k, m.Generation), err)
			}
			verified = true
		}
		return remove(item.Key)
	})
	switch {
	case pending:
		// Its owner installs it soon, or is gone, which a node can tell only when it
		// looks twice. Do not wait for a whole window, or a restart can come between.
		next = p.cleanupDue(now, 0)
	case left:
		next = p.cleanupDue(now, p.keeps(m, now))
	}
	return next, err
}

// pending reports whether d is newer than what m uses: an upload that its owner may
// still install, or that it left behind.
func (m manifest) pending(d store.DataKey) bool {
	frontier := m.Latest
	if d.Snapshot {
		frontier = m.Snapshot
	}
	return d.Generation == m.Generation && d.TXID > uint64(frontier.Head.Pos.TXID)
}

// collectable reports whether d may be deleted once floor, a snapshot of m's
// generation or the zero reference, is verified and older than the window.
func (m manifest) collectable(d store.DataKey, floor reference) bool {
	// A later generation observed on another page has a strictly
	// higher epoch. It was not retired by this manifest.
	retired := d.Epoch < m.Epoch && (d.Generation != m.Generation || m.Deleted)
	// Single-object .seg files are covered atomically once their highest
	// TXID is at or below the verified floor.
	tx := uint64(floor.Head.Pos.TXID)
	covered := d.Generation == m.Generation &&
		(d.TXID < tx || (d.Extension == "ltx" || d.Segment) && !d.Snapshot && d.TXID == tx)
	// Only an ended epoch can be proven unable to install its staged suffix:
	// a prior one, or the current one once released, since the release used up
	// its guard and the next claim takes a new epoch. Never infer orphanhood
	// from the age of a pending upload.
	ended := d.Epoch < m.Epoch || d.Epoch == m.Epoch && m.Owner == (store.ID{})
	return retired || covered || ended && m.pending(d)
}

// floor returns the snapshot from which everything inside the window restores, or the
// zero reference if everything stays. Without a window it is the one in use. The caller
// verifies its body. unneeded are the keys of snapshots inside the window that no restore
// uses. One from before the window stays until the floor has passed it.
func (p *Publisher) floor(ctx context.Context, k store.ActorKey, m manifest, now time.Time) (_ reference, unneeded map[string]bool, _ error) {
	if p.keeps(m, now) == 0 && !m.hasHistory() {
		return m.Snapshot, nil, nil
	}
	unneeded = map[string]bool{}
	cutoff, base := p.cutoff(m, now), m.Snapshot
	var checked reference // the last base that was looked up, and whether it is there
	there := false
	for r := m.Snapshot; r.Batch > 1; {
		link, err := p.previous(ctx, k, m.Generation, r)
		if errors.Is(err, store.ErrNotFound) && r != m.Snapshot {
			return reference{}, unneeded, nil // history was off until after r
		}
		if err != nil {
			return reference{}, nil, fmt.Errorf("%s: %w", indexKey(r.key(k, m.Generation)), err)
		}
		confirmed, err := p.confirmedByLink(ctx, k, m.Generation, m, link)
		if err != nil {
			return reference{}, nil, fmt.Errorf("publication time of %s: %w", r.key(k, m.Generation), err)
		}
		old := !confirmed.After(cutoff)
		// The owner may be uploading a snapshot whose history starts at the base of the one
		// in use. Otherwise, a base other than the previous snapshot makes that one unneeded.
		// The base exists, unless history was off.
		look := old && r == m.Snapshot && m.Owner != (store.ID{}) || !old && link.base() != link.Previous
		if look && link.base() != checked {
			if there, err = p.exists(ctx, link.base().key(k, m.Generation)); err != nil {
				return reference{}, nil, fmt.Errorf("base of %s: %w", r.key(k, m.Generation), err)
			}
			checked = link.base()
		}
		if old {
			if look && there {
				base = link.base()
			}
			if base.Batch == 1 {
				return reference{}, unneeded, nil
			}
			return base, unneeded, nil
		}
		base = link.base()
		if look && there {
			unneeded[link.Previous.key(k, m.Generation)] = true
		}
		r = link.Previous
	}
	return reference{}, unneeded, nil
}

// exists returns an error if it cannot find out: unknown is not missing.
func (p *Publisher) exists(ctx context.Context, key string) (bool, error) {
	body, err := p.openBatch(ctx, key)
	if errors.Is(err, store.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	_ = body.Close() // closing early can fail, and says nothing about the object
	return true, nil
}
