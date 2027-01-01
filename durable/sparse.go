package durable

import (
	"context"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

// A new snapshot makes the next start fast. History does not need each of them: it can
// also replay more changes from an earlier one. A snapshot stays in the history only
// if the changes since the last one that stayed are at least keepRatio times its size.
// For a small actor, that is also at most one a day, unless it changed by keepBytes.
const (
	keepRatio = 2
	keepBytes = 16 << 20
	keepAge   = 24 * time.Hour
	// maxHistoryBytes bounds what a restore of history replays, as atLimit does for
	// the newest version.
	maxHistoryBytes = 240 << 20
)

// historyBase decides whether history needs m.Snapshot, now that a snapshot of m
// replaces it. If not, it returns the earlier snapshot from which the batches up to
// m.Latest restore, and the bytes of changes since. logs is the part after m.Snapshot.
func (p *Publisher) historyBase(ctx context.Context, k store.ActorKey, m manifest, logs int64, now time.Time) (base reference, changes int64) {
	r := m.Snapshot
	// What is older than the history may be deleted at any time.
	if p.keeps(m, now) == 0 || r.Batch <= 1 || !time.Unix(0, r.Started).After(p.starts(m, now)) {
		return reference{}, logs
	}
	link, err := p.previous(ctx, k, m.Generation, r)
	if err != nil {
		return reference{}, logs // keeping one more is always safe
	}
	base, changes = link.base(), link.Changes
	old := time.Duration(r.Started-base.Started) >= keepAge
	if changes >= keepRatio*r.Size && (old || changes >= keepBytes) ||
		changes+logs > maxHistoryBytes || m.Latest.Batch-base.Batch > maxSegment/2 {
		return reference{}, logs
	}
	return base, changes + logs
}
