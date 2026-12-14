package actor

import (
	"os"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
	"github.com/viethoangcr/go-durable-objects/internal/sqlite"
)

const maxWorkingSet = sqlite.MaxWorkingSet

// Admission, idle selection and transitions all hold Manager.mu. SQLite
// operations (including last-close checkpoint) stay on the turn goroutine.
func (a *instance) idle() bool {
	return !a.closed && !a.closing && a.callers == 0 && len(a.calls) == 0
}

func (m *Manager) oldest(openOnly bool) *instance {
	var oldest *instance
	for _, a := range m.actors {
		if a.idle() && (!openOnly || a.open) && (oldest == nil || a.last.Before(oldest.last)) {
			oldest = a
		}
	}
	return oldest
}

func (a *instance) claimSlot() bool {
	m := a.m
	if m.open >= m.opts.MaxOpenDBs {
		if victim := m.oldest(true); victim != nil {
			victim.requestClose()
		}
		return false
	}
	// Restore writes a single temporary file, hard-linked into place. Never
	// assume a small final head means the intermediate database was small.
	size := a.disk
	if size == 0 {
		size = ltxlog.MaxPages * ltxlog.PageSize
	}
	if !a.resize(size + 1<<20) {
		return false
	}
	a.open = true
	m.open++
	return true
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
			v := m.oldest(false)
			if v == nil {
				break
			}
			v.drain()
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
	if !a.resize(n) {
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
	if !a.resize(fi.Size()) {
		return ErrUnavailable
	}
	return nil
}

func (m *Manager) sweep() {
	ticker := time.NewTicker(min(time.Second, m.opts.IdleDBClose))
	defer ticker.Stop()
	for {
		select {
		case <-m.stop:
			return
		case now := <-ticker.C:
			m.mu.Lock()
			for _, a := range m.actors {
				if !a.idle() {
					continue
				}
				age := now.Sub(a.last)
				if age >= m.opts.IdleEvict {
					a.drain()
				} else if a.open && age >= m.opts.IdleDBClose {
					a.requestClose()
				}
			}
			m.mu.Unlock()
		}
	}
}
