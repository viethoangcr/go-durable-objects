package actor

import (
	"context"
	"os"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/eviction"
	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
	"github.com/viethoangcr/go-durable-objects/internal/sqlite"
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

func (m *Manager) selectVictimLocked(openOnly, diskPressure bool) *instance {
	if !openOnly && !diskPressure && m.evictCtrl != nil {
		diskPressure = m.evictCtrl.IsActualDiskBound(m.actualDisk)
	}
	return m.pickVictimLocked(openOnly, 0, diskPressure, m.evictionNow())
}

// One rejected admission needs one slot. While a prior victim is still
// releasing that resource, retries must not displace more idle actors.
func (m *Manager) reclaimSlot(handle bool) {
	for _, a := range m.actors {
		if handle && a.open && (a.closed || a.closing) || !handle && a.closed {
			return
		}
	}
	if victim := m.selectVictimLocked(handle, false); victim != nil {
		if handle {
			victim.requestClose()
		} else {
			m.evictIdleLocked(victim)
		}
		return
	}
	if handle && m.evictCtrl != nil {
		m.triggerEarlyFlushLocked(1)
	}
}

func (a *instance) claimSlot() bool {
	m := a.m
	if m.open >= m.opts.Cache.MaxOpenDBs {
		m.reclaimSlot(true)
		return false
	}
	// Restore writes a single temporary file, hard-linked into place. Never
	// assume a small final head means the intermediate database was small.
	size := a.disk
	if size == 0 {
		reserve := m.opts.Cache.RestoreReserveBytes
		if m.evictCtrl != nil {
			if reserve <= 0 {
				reserve = adaptiveRestoreDefault
			}
			if known := m.lastKnownSize[a.key]; known > reserve {
				reserve = known
				size = a.openDisk(sqlite.OpenReservation(known, m.opts.Cache.GrowthReserveBytes))
			}
			if maxDB := int64(ltxlog.MaxPages * ltxlog.PageSize); reserve > maxDB {
				reserve = maxDB
			}
		} else if reserve <= 0 {
			reserve = ltxlog.MaxPages * ltxlog.PageSize
		}
		// Take what opening a known large database needs before claiming it.
		// If that can never fit, the restore reports it.
		if first := a.withImage(reserve); size == 0 || size > m.opts.Cache.DiskHigh-1<<20 {
			size = first
		}
	}
	if !a.resize(size + 1<<20) {
		return false
	}
	a.open = true
	a.evictEntry.Open = true
	m.open++
	return true
}

// A durable publisher may maintain a second, folded LTX image. Reserve it
// before restore and growth, and keep it charged while SQLite is closed.
func (a *instance) withImage(size int64) int64 {
	if p := a.m.caps.images; p != nil && p.CachesImage() {
		return 2 * size
	}
	return size
}

func (a *instance) resize(n int64) bool {
	m := a.m
	if n-a.disk > m.opts.Cache.DiskHigh-m.disk {
		// Credit draining/closing actors only for victim selection, never admission.
		projected := m.disk
		for _, v := range m.actors {
			if v.closed {
				projected -= v.disk
			} else if m.evictCtrl != nil && v.closing && v.open && v.disk > v.actualDisk {
				projected -= v.disk - v.actualDisk
			}
		}
		target := min(m.opts.Cache.DiskLow, m.opts.Cache.DiskHigh-(n-a.disk))
		// In non-static policies, first shed transient GrowthReserveBytes via
		// Tier-1 Hot -> WarmDormant demotions (0 S3 PUTs) before cold-evicting.
		if m.evictCtrl != nil {
			now := m.evictionNow()
			for projected > target {
				v := m.pickVictimFilterLocked(true, 0, false, now, func(cand *instance) bool {
					return cand != a && cand.disk > cand.actualDisk
				})
				if v == nil {
					break
				}
				v.requestClose()
				projected -= v.disk - v.actualDisk
			}
		}
		for projected > target {
			v := m.selectVictimLocked(false, true)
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

// openDisk is what an open database charges when SQLite reserves n bytes: the
// database, a full WAL rewrite plus overhead, and the publisher's image.
func (a *instance) openDisk(n int64) int64 { return n/2 + a.withImage(n/2) }

func (a *instance) reserveDisk(n int64) error { return a.charge(a.openDisk(n)) }

// charge sets the actor's disk reservation. An actor that could not fit in an
// empty cache fails for good, not as a temporary overload.
func (a *instance) charge(total int64) error {
	if limit := a.m.opts.Cache.DiskHigh; total > limit {
		a.m.tel.Log().Error("actor needs more than the whole disk budget",
			"namespace", a.key.Namespace, "actor", a.key.ID, "bytes", total, "limit_bytes", limit)
		return ErrStorageFull
	}
	a.m.mu.Lock()
	defer a.m.mu.Unlock()
	if !a.resize(total) {
		return ErrOverloaded
	}
	return nil
}

// reserveRestore runs when a restore learns the size of the database, before it
// writes that much. If the first reservation is too small, it takes all that
// opening the database will need, so that no large download is wasted.
func (a *instance) reserveRestore(size int64) error {
	a.m.mu.Lock()
	enough := a.withImage(size)+1<<20 <= a.disk
	a.m.mu.Unlock()
	if enough {
		return nil
	}
	err := a.charge(a.openDisk(sqlite.OpenReservation(size, a.m.opts.Cache.GrowthReserveBytes)))
	if err != nil {
		a.noteSize(size)
		a.m.mu.Lock()
		a.m.recordKnownSizeLocked(a.key, size) // so the next attempt is refused before it claims
		a.m.mu.Unlock()
	}
	return err
}

func (a *instance) requestClose() {
	a.closing = true
	a.closeDB <- struct{}{}
}

func (a *instance) requestEarlyFlush() {
	if a.flushWB == nil {
		return
	}
	select {
	case a.flushWB <- struct{}{}:
	default:
	}
}

func (a *instance) closedDB(path string) error {
	fi, err := os.Stat(path)
	if err != nil {
		return err
	}
	a.m.mu.Lock()
	defer a.m.mu.Unlock()
	now := a.m.evictionNow()
	a.m.open--
	a.open, a.closing = false, false
	a.evictEntry.Open = false
	actual := a.withImage(fi.Size())
	a.setActualDiskLocked(actual)
	a.m.recordKnownSizeLocked(a.key, fi.Size())
	if a.admitted {
		a.m.evictPolicy.OnDemoteT1(&a.evictEntry, now)
	}
	a.m.tel.ActorDemotions.WithLabelValues("hot_to_warm").Inc()
	if !a.resize(actual) {
		return ErrUnavailable
	}
	return nil
}

func (m *Manager) sweep() {
	ticker := time.NewTicker(min(time.Second, m.opts.Cache.IdleDBClose))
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
			var sample eviction.OSSample
			if m.evictCtrl != nil {
				sample = m.evictCtrl.SampleOS()
				now = m.evictCtrl.Now()
			}
			m.mu.Lock()
			var maxDirtyAge float64
			var large int
			var largest int64
			for _, a := range m.actors {
				size := a.dbBytes.Load()
				largest = max(largest, size)
				if size >= largeDatabase {
					large++
				}
				if ds := a.dirtySince.Load(); ds > 0 {
					if age := now.Sub(time.Unix(0, ds)).Seconds(); age > maxDirtyAge {
						maxDirtyAge = age
					}
				}
			}
			if m.evictCtrl != nil {
				m.sweepAdaptiveLocked(now, sample)
			} else {
				m.tel.ResidentActors.Set(float64(len(m.actors)))
				for _, a := range m.actors {
					if !a.idle() {
						continue
					}
					age := now.Sub(a.last)
					if age >= m.opts.Cache.IdleEvict && a.hub.empty() {
						m.evictIdleLocked(a)
					} else if a.open && age >= m.opts.Cache.IdleDBClose && !a.dirty.Load() {
						a.requestClose()
					}
				}
			}
			m.mu.Unlock()
			m.tel.WriteBehindAge.Set(maxDirtyAge)
			m.tel.LargeDatabases.Set(float64(large))
			m.tel.LargestDatabase.Set(float64(largest))
		}
	}
}
