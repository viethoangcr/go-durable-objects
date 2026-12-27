package durable

import (
	"context"
	"errors"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

type collector interface {
	Walk(context.Context, string, func(store.ObjectMeta) error) error
	DeleteImmutable(context.Context, string) error
}

// Neither a fast reader nor a fast collector may shorten the window.
func (p *Publisher) recoveryCutoff(now time.Time) time.Time {
	return now.Add(-retention - p.clockError)
}

// LIST discovers candidates only. The floor can only advance: every future
// snapshot must cover a later batch, and a generation is never resurrected.
// Retain predecessor receipts for settlement even after LTX reclamation.
func (p *Publisher) collect(ctx context.Context, now time.Time) error {
	st, ok := p.data.(collector)
	if !ok {
		return errors.New("store lacks immutable collection support")
	}
	var actor store.ActorKey
	var m manifest
	var floor uint64
	var failure error
	err := st.Walk(ctx, "data/do/", func(item store.ObjectMeta) error {
		d, ok := store.ParseDataKey(item.Key)
		if !ok {
			return nil
		}
		if actor != d.Actor {
			actor = d.Actor
			var err error
			m, _, err = p.read(ctx, actor)
			floor = 0
			if err == nil && !m.Deleted && m.Snapshot.Batch > 1 {
				floor, err = p.floor(ctx, actor, m, p.recoveryCutoff(now))
			}
			if err != nil {
				m = manifest{}
				failure = err
			}
		}
		// A later generation observed on another page has a strictly
		// higher epoch. It was not retired by this manifest.
		retired := d.Epoch < m.Epoch && (d.Generation != m.Generation || m.Deleted)
		// Single-object .seg files are covered atomically once their highest
		// TXID is at or below the verified 7-day snapshot floor.
		covered := d.Generation == m.Generation && d.Extension != "json" &&
			(d.TXID < floor || (d.Extension == "ltx" || d.Segment) && !d.Snapshot && d.TXID == floor)
		// Only a prior epoch can be proven unable to install its staged
		// suffix. Never infer orphanhood from the age of a pending upload.
		frontier := m.Latest
		if d.Snapshot {
			frontier = m.Snapshot
		}
		orphan := d.Epoch < m.Epoch && d.Generation == m.Generation &&
			d.TXID > uint64(frontier.Head.Pos.TXID)
		if retired || covered || orphan {
			if err := st.DeleteImmutable(ctx, item.Key); err != nil {
				return err
			}
		}
		return nil
	})
	handoffErr := st.Walk(ctx, "meta/handoff/", func(item store.ObjectMeta) error {
		if _, _, ok := store.ParseHandoffKey(item.Key); !ok {
			return nil
		}
		if !item.LastModified.IsZero() && now.Sub(item.LastModified) > handoffOrphanTTL {
			return st.DeleteImmutable(ctx, item.Key)
		}
		return nil
	})
	return errors.Join(failure, err, handoffErr)
}

func (p *Publisher) floor(ctx context.Context, k store.ActorKey, m manifest, cutoff time.Time) (uint64, error) {
	for r := m.Snapshot; r.Batch > 1; {
		if r.Started == 0 {
			break
		}
		link, err := p.previous(ctx, k, m.Generation, r)
		if err != nil {
			return 0, err
		}
		confirmed, err := p.confirmedByLink(ctx, k, m.Generation, m, link)
		if err != nil {
			return 0, err
		}
		if !confirmed.After(cutoff) {
			// Recheck the durable replacement before any destructive I/O.
			if err := p.verifySnapshot(ctx, k, m.Generation, r); err != nil {
				return 0, err
			}
			return uint64(r.Head.Pos.TXID), nil
		}
		r = link.Previous
	}
	return 0, nil
}
