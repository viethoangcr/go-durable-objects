package actor

import (
	"context"
	"os"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
	"github.com/viethoangcr/go-durable-objects/internal/sqlite"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

const maxWorkingSet = sqlite.MaxWorkingSet

// Admission, idle selection and transitions all hold Manager.mu. SQLite
// operations (including last-close checkpoint) stay on the turn goroutine.
func (a *instance) idle() bool {
	return !a.closed && !a.closing && !a.dirty.Load() && a.callers == 0 && len(a.calls) == 0 && !a.m.alarms[a.key]
}

func (a *instance) evictable() bool {
	return a.idle() && a.hub.empty()
}

func (m *Manager) oldest(openOnly bool) *instance {
	var oldest *instance
	for _, a := range m.actors {
		if !a.idle() || openOnly && !a.open || !openOnly && !a.hub.empty() {
			continue
		}
		if oldest == nil || a.last.Before(oldest.last) {
			oldest = a
		}
	}
	return oldest
}

func (m *Manager) selectVictimLocked(openOnly bool) *instance {
	if m.eviction != nil {
		return m.pickVictimLocked(openOnly, 0, m.eviction.now())
	}
	return m.oldest(openOnly)
}

// One rejected admission needs one slot. While a prior victim is still
// releasing that resource, retries must not displace more idle actors.
func (m *Manager) reclaimSlot(handle bool) {
	for _, a := range m.actors {
		if handle && a.open && (a.closed || a.closing) || !handle && a.closed {
			return
		}
	}
	if victim := m.selectVictimLocked(handle); victim != nil {
		if handle {
			victim.requestClose()
		} else {
			m.evictIdleLocked(victim)
		}
	}
}

func (a *instance) claimSlot() bool {
	m := a.m
	if m.open >= m.opts.MaxOpenDBs {
		m.reclaimSlot(true)
		return false
	}
	// Restore writes a single temporary file, hard-linked into place. Never
	// assume a small final head means the intermediate database was small.
	size := a.disk
	if size == 0 {
		reserve := m.opts.RestoreReserveBytes
		if m.eviction != nil {
			if reserve <= 0 {
				reserve = adaptiveRestoreDefault
			}
			if known := m.lastKnownSize[a.key]; known > reserve {
				reserve = known
			}
			if maxDB := int64(ltxlog.MaxPages * ltxlog.PageSize); reserve > maxDB {
				reserve = maxDB
			}
		} else if reserve <= 0 {
			reserve = ltxlog.MaxPages * ltxlog.PageSize
		}
		size = a.withImage(reserve)
	}
	if !a.resize(size + 1<<20) {
		return false
	}
	a.open = true
	m.open++
	return true
}

// A durable publisher may maintain a second, folded LTX image. Reserve it
// before restore and growth, and keep it charged while SQLite is closed.
func (a *instance) withImage(size int64) int64 {
	if p, ok := a.m.pub.(interface{ CachesImage() bool }); ok && p.CachesImage() {
		return 2 * size
	}
	return size
}

func (a *instance) resize(n int64) bool {
	m := a.m
	if n-a.disk > m.opts.DiskHigh-m.disk {
		// Credit draining actors only for victim selection, never admission.
		projected := m.disk
		for _, v := range m.actors {
			if v.closed {
				projected -= v.disk
			}
		}
		for projected > min(m.opts.DiskLow, m.opts.DiskHigh-(n-a.disk)) {
			v := m.selectVictimLocked(false)
			if v == nil {
				break
			}
			m.evictIdleLocked(v)
			projected -= v.disk
		}
		return false
	}
	m.disk += n - a.disk
	a.disk = n
	return true
}

func (a *instance) reserveDisk(n int64) error {
	a.m.mu.Lock()
	defer a.m.mu.Unlock()
	// ReserveGrowth includes the DB and a full WAL rewrite plus overhead.
	if !a.resize(n/2 + a.withImage(n/2)) {
		return ErrOverloaded
	}
	return nil
}

func (a *instance) requestClose() {
	a.closing = true
	a.closeDB <- struct{}{}
}

func (a *instance) closedDB(path string) error {
	fi, err := os.Stat(path)
	if err != nil {
		return err
	}
	a.m.mu.Lock()
	defer a.m.mu.Unlock()
	a.m.open--
	a.open, a.closing = false, false
	a.m.recordKnownSizeLocked(a.key, fi.Size())
	telemetry.ActorDemotions.WithLabelValues("hot_to_warm").Inc()
	if !a.resize(a.withImage(fi.Size())) {
		return ErrUnavailable
	}
	return nil
}

func (m *Manager) sweep() {
	ticker := time.NewTicker(min(time.Second, m.opts.IdleDBClose))
	defer ticker.Stop()
	fenced := m.fenced
	for {
		select {
		case <-fenced:
			m.DrainStreams(context.Background(), 0)
			fenced = nil
		case <-m.stop:
			return
		case now := <-ticker.C:
			var sample pressureSample
			if m.eviction != nil {
				sample = m.eviction.sampleOS()
				now = m.eviction.now()
			}
			m.mu.Lock()
			var maxDirtyAge float64
			for _, a := range m.actors {
				if ds := a.dirtySince.Load(); ds > 0 {
					if age := now.Sub(time.Unix(0, ds)).Seconds(); age > maxDirtyAge {
						maxDirtyAge = age
					}
				}
			}
			if m.eviction != nil {
				m.sweepAdaptiveLocked(now, sample)
			} else {
				for _, a := range m.actors {
					if !a.idle() {
						continue
					}
					age := now.Sub(a.last)
					if age >= m.opts.IdleEvict && a.hub.empty() {
						m.evictIdleLocked(a)
					} else if a.open && age >= m.opts.IdleDBClose && !a.dirty.Load() {
						a.requestClose()
					}
				}
			}
			m.mu.Unlock()
			telemetry.WriteBehindAge.Set(maxDirtyAge)
		}
	}
}
