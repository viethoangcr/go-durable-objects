package actor

import (
	"context"
	"os"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/eviction"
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

func (a *instance) idleEvictDelay() time.Duration {
	if a.def.IdleTTL > 0 {
		return a.def.IdleTTL
	}
	return a.m.opts.Cache.IdleEvict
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
	a.evictEntry.Open = true
	m.open++
	return true
}

func (a *instance) claimEphemeralDBSlot() bool {
	m := a.m
	if m.open >= m.opts.Cache.MaxOpenDBs {
		m.reclaimSlot(true)
		return false
	}
	size := a.disk
	if size == 0 {
		size = m.opts.Cache.GrowthReserveBytes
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
	if p, ok := a.m.pub.(interface{ CachesImage() bool }); ok && p.CachesImage() {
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

func (a *instance) reserveDisk(n int64) error {
	a.m.mu.Lock()
	defer a.m.mu.Unlock()
	// ReserveGrowth includes the DB and a full WAL rewrite plus overhead.
	if !a.resize(n/2 + a.withImage(n/2)) {
		return ErrOverloaded
	}
	return nil
}

func (a *instance) reserveEphemeralDisk(n int64) error {
	a.m.mu.Lock()
	defer a.m.mu.Unlock()
	if !a.resize(n) {
		return ErrOverloaded
	}
	return nil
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
	telemetry.ActorDemotions.WithLabelValues("hot_to_warm").Inc()
	if !a.resize(actual) {
		return ErrUnavailable
	}
	return nil
}

func (a *instance) closedEphemeralDB(path string) error {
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
	actual := fi.Size()
	a.setActualDiskLocked(actual)
	a.m.recordKnownSizeLocked(a.key, actual)
	if a.admitted {
		a.m.evictPolicy.OnDemoteT1(&a.evictEntry, now)
	}
	telemetry.ActorDemotions.WithLabelValues("hot_to_warm").Inc()
	if !a.resize(actual) {
		return ErrUnavailable
	}
	return nil
}

func (m *Manager) sweepInterval() time.Duration {
	interval := min(time.Second, m.opts.Cache.IdleDBClose)
	for _, def := range m.registry {
		if def.IdleTTL > 0 && def.IdleTTL/2 < interval {
			interval = max(10*time.Millisecond, def.IdleTTL/2)
		}
	}
	return interval
}

func (m *Manager) sweep() {
	ticker := time.NewTicker(m.sweepInterval())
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
			for _, a := range m.actors {
				if ds := a.dirtySince.Load(); ds > 0 {
					if age := now.Sub(time.Unix(0, ds)).Seconds(); age > maxDirtyAge {
						maxDirtyAge = age
					}
				}
			}
			if m.evictCtrl != nil {
				m.sweepAdaptiveLocked(now, sample)
			} else {
				telemetry.ResidentActors.Set(float64(len(m.actors)))
				for _, a := range m.actors {
					if !a.idle() {
						continue
					}
					age := now.Sub(a.last)
					if age >= a.idleEvictDelay() && a.hub.empty() {
						m.evictIdleLocked(a)
					} else if a.open && age >= m.opts.Cache.IdleDBClose && !a.dirty.Load() {
						a.requestClose()
					}
				}
			}
			m.mu.Unlock()
			telemetry.WriteBehindAge.Set(maxDirtyAge)
		}
	}
}
