package actor

import (
	"math/bits"

	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
)

// largeDatabase is the size from which a database is reported as large. It is
// far below the limit: snapshots, restores and disk reservations all cost in
// proportion to the size, and splitting an actor takes time.
const largeDatabase = 10 << 20

// sizeLevel is 0 below largeDatabase, 1 from there, and one more per doubling.
func sizeLevel(size int64) int { return bits.Len64(uint64(size / largeDatabase)) }

// noteSize records the database size and logs each level once, the first time
// this pod sees the actor reach it.
func (a *instance) noteSize(size int64) {
	a.dbBytes.Store(size)
	level := sizeLevel(size)
	if level <= a.loggedSize {
		return
	}
	a.loggedSize = level
	a.m.mu.Lock()
	a.m.recordKnownSizeLocked(a.key, size) // so a reload does not log it again
	a.m.mu.Unlock()
	a.m.tel.Log().Warn("actor database is large", "namespace", a.key.Namespace, "actor", a.key.ID,
		"bytes", size, "limit_bytes", int64(ltxlog.MaxPages*ltxlog.PageSize))
}
