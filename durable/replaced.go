package durable

import (
	"context"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

const (
	replacedQueue   = 16384 // keys that wait for deletion on this node
	replacedWorkers = 8
)

// object is one that a later snapshot can replace.
type object struct {
	batch uint64 // the newest that it holds
	key   string
}

// remember notes an object that the newest version uses. Without history, the owner
// deletes what it replaces, and so needs no LIST to find it.
func (s *session) remember(batch uint64, key string) {
	if s.p.window == 0 {
		s.objects = append(s.objects, object{batch, key})
	}
}

func (s *session) rememberSnapshot(m manifest) {
	r := m.Snapshot
	key := r.key(s.key, m.Generation)
	s.remember(r.Batch, key)
	if r.Batch > 1 {
		s.remember(r.Batch, indexKey(key))
	}
}

// deleteOlder deletes what the snapshot of m has replaced. Call it only after the CAS
// that installed m is known to have succeeded. The reminder from before the
// upload covers what this misses: a full queue, a failed delete, a crash, or an older
// setting that still promises history.
func (s *session) deleteOlder(m manifest) {
	if s.unneeded != (reference{}) {
		s.deleteSoon(s.unneeded.key(s.key, m.Generation))
		s.unneeded = reference{}
	}
	if s.p.window != 0 {
		return
	}
	// Not time.Now: the CAS is over, and the next owner may have read its clock before
	// this, while the old setting still promised history, and have extended it.
	promised := s.p.keeps(m, time.Unix(0, m.Latest.Started)) != 0
	kept := s.objects[:0]
	for _, o := range s.objects {
		if o.batch > m.Snapshot.Batch {
			kept = append(kept, o)
			continue
		}
		if promised {
			continue
		}
		s.deleteSoon(o.key)
	}
	s.objects = kept
	s.rememberSnapshot(m)
}

func (s *session) deleteSoon(key string) {
	select {
	case s.p.replaced <- key:
	default:
	}
}

func (p *Publisher) deleteReplaced(ctx context.Context) {
	ctx = telemetry.WithPurpose(ctx, "gc")
	for {
		select {
		case <-ctx.Done():
			return
		case key := <-p.replaced:
			_ = p.data.DeleteImmutable(ctx, key)
		}
	}
}
