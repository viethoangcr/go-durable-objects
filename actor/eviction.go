package actor

import (
	"math"
	"math/rand/v2"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

// EvictionConfig tunes the adaptive pressure-aware eviction controller when
// Options.EvictionPolicy is "adaptive".
type EvictionConfig struct {
	MemLowPct, MemHighPct   int
	FDLowPct, FDHighPct     int
	DiskLowPct, DiskHighPct int
	SampleK                 int

	// Optional hooks for deterministic unit testing; nil uses OS samplers.
	SampleMem func() (used, limit int64, ok bool)
	SampleFD  func() (open, limit int, ok bool)
	Now       func() time.Time
}

type evictionBand int

const (
	bandAbundant evictionBand = iota
	bandElevated
	bandScarce
	bandCritical
)

const (
	evictionEWMAAlpha      = 0.3
	evictionHysteresisNeed = 3
	evictionRateHalfLifeS  = 60.0
	adaptiveRestoreDefault = 16 << 20
)

type pressureSample struct {
	memPct  float64
	hasMem  bool
	fdPct   float64
	hasFD   bool
	sampled bool
}

type evictionController struct {
	cfg            EvictionConfig
	ewmaP          float64
	initialized    bool
	band           evictionBand
	belowExitCount int
	dominantFD     bool
	lastSample     pressureSample
	lastDimensions [5]float64 // mem, disk, fd, actors, dirty
}

func newEvictionController(cfg EvictionConfig) *evictionController {
	return &evictionController{cfg: cfg}
}

func (c *evictionController) now() time.Time {
	if c != nil && c.cfg.Now != nil {
		return c.cfg.Now()
	}
	return time.Now()
}

// sampleOS gathers cgroup memory and process FD utilization outside Manager.mu.
func (c *evictionController) sampleOS() pressureSample {
	var s pressureSample
	s.sampled = true
	memFn := c.cfg.SampleMem
	if memFn == nil {
		memFn = sampleCgroupMem
	}
	if used, limit, ok := memFn(); ok && limit > 0 {
		s.memPct = 100 * float64(used) / float64(limit)
		s.hasMem = true
	}
	fdFn := c.cfg.SampleFD
	if fdFn == nil {
		fdFn = sampleProcessFD
	}
	if open, limit, ok := fdFn(); ok && limit > 0 {
		s.fdPct = 100 * float64(open) / float64(limit)
		s.hasFD = true
	}
	return s
}

func clamp01(v float64) float64 {
	if v <= 0 {
		return 0
	}
	if v >= 1 {
		return 1
	}
	return v
}

func normPct(pct float64, low, high int) float64 {
	if high <= low {
		return 0
	}
	return clamp01((pct - float64(low)) / float64(high-low))
}

// evaluateLocked updates the composite EWMA pressure score, hysteresis band,
// and Prometheus telemetry. Caller must hold m.mu.
func (c *evictionController) evaluateLocked(m *Manager, sample pressureSample) evictionBand {
	if sample.sampled {
		c.lastSample = sample
	}
	var pMem float64
	if c.lastSample.hasMem {
		pMem = normPct(c.lastSample.memPct, c.cfg.MemLowPct, c.cfg.MemHighPct)
	}
	var pDisk float64
	if m.opts.DiskHigh > 0 {
		diskPct := 100 * float64(m.disk) / float64(m.opts.DiskHigh)
		pDisk = normPct(diskPct, c.cfg.DiskLowPct, c.cfg.DiskHighPct)
	}
	var pFD float64
	if c.lastSample.hasFD {
		pFD = normPct(c.lastSample.fdPct, c.cfg.FDLowPct, c.cfg.FDHighPct)
	}
	if m.opts.MaxOpenDBs > 0 {
		openPct := 100 * float64(m.open) / float64(m.opts.MaxOpenDBs)
		if pOpen := normPct(openPct, c.cfg.FDLowPct, c.cfg.FDHighPct); pOpen > pFD {
			pFD = pOpen
		}
	}
	var pActors float64
	if m.opts.MaxActors > 0 {
		actorPct := 100 * float64(len(m.actors)) / float64(m.opts.MaxActors)
		pActors = normPct(actorPct, 60, 90)
	}
	var pDirty float64
	if m.opts.MaxDirtyActors > 0 {
		dirtyPct := 100 * float64(m.dirtyActors.Load()) / float64(m.opts.MaxDirtyActors)
		pDirty = normPct(dirtyPct, 50, 90)
	}

	rawP := max(pMem, pDisk, pFD, pActors, pDirty)
	c.dominantFD = pFD > 0 && pFD >= rawP
	c.lastDimensions = [5]float64{pMem, pDisk, pFD, pActors, pDirty}

	if !c.initialized {
		c.ewmaP = rawP
		c.initialized = true
	} else {
		c.ewmaP = evictionEWMAAlpha*rawP + (1-evictionEWMAAlpha)*c.ewmaP
	}

	target := bandForPressure(c.ewmaP)
	if target > c.band {
		c.band = target
		c.belowExitCount = 0
	} else if target < c.band {
		if c.ewmaP < exitThreshold(c.band) {
			c.belowExitCount++
			if c.belowExitCount >= evictionHysteresisNeed {
				c.band--
				c.belowExitCount = 0
			}
		} else {
			c.belowExitCount = 0
		}
	} else {
		c.belowExitCount = 0
	}

	telemetry.PressureScore.WithLabelValues("mem").Set(pMem)
	telemetry.PressureScore.WithLabelValues("disk").Set(pDisk)
	telemetry.PressureScore.WithLabelValues("fd").Set(pFD)
	telemetry.PressureScore.WithLabelValues("actors").Set(pActors)
	telemetry.PressureScore.WithLabelValues("dirty").Set(pDirty)
	telemetry.PressureScore.WithLabelValues("composite").Set(c.ewmaP)
	telemetry.EvictionBand.Set(float64(c.band))
	return c.band
}

func bandForPressure(p float64) evictionBand {
	switch {
	case p >= 0.90:
		return bandCritical
	case p >= 0.75:
		return bandScarce
	case p >= 0.50:
		return bandElevated
	default:
		return bandAbundant
	}
}

func exitThreshold(b evictionBand) float64 {
	switch b {
	case bandCritical:
		return 0.82
	case bandScarce:
		return 0.67
	case bandElevated:
		return 0.42
	default:
		return 0
	}
}

func decayLambda(b evictionBand) float64 {
	switch b {
	case bandAbundant:
		return 0.001
	case bandElevated:
		return 0.01
	case bandScarce:
		return 0.05
	default:
		return 0.20
	}
}

// touchLocked updates the actor's O(1) EWMA request rate and 2-bit hit hint.
// Caller must hold m.mu.
func (a *instance) touchLocked(now time.Time) {
	if !a.rateAt.IsZero() {
		if dt := now.Sub(a.rateAt).Seconds(); dt > 0 {
			a.rate *= math.Exp(-math.Ln2 * dt / evictionRateHalfLifeS)
		}
	}
	a.rate += 1.0
	a.rateAt = now
	if a.hitHint < 3 {
		a.hitHint++
	}
}

// keepScore computes the scan-resistant GDSF retention score for a. Lower
// scores are demoted/evicted first. Caller must hold m.mu.
func (c *evictionController) keepScore(a *instance, now time.Time, openOnly bool) float64 {
	rate := a.rate
	if !a.rateAt.IsZero() {
		if dt := now.Sub(a.rateAt).Seconds(); dt > 0 {
			rate *= math.Exp(-math.Ln2 * dt / evictionRateHalfLifeS)
		}
	}
	if rate < 0.01 {
		rate = 0.01
	}

	var restoreCost float64
	if openOnly {
		restoreCost = 1.0
	} else {
		sizeMB := max(1.0, float64(a.disk)/(1<<20))
		restoreCost = max(10.0, a.restoreMS) + 5.0*math.Log2(sizeMB)
	}

	footprint := max(float64(a.disk)/(1<<20), 1.0)
	if openOnly && c.dominantFD {
		footprint = 5.4 // empirical FDs per open SQLite actor
	}

	age := max(0.0, now.Sub(a.last).Seconds())
	score := (rate * restoreCost / footprint) * math.Exp(-decayLambda(c.band)*age)
	if a.hitHint <= 1 {
		// S3-FIFO-inspired one-hit wonder penalty defeats Zipf tail scan pollution.
		score *= 0.25
	}
	return score
}

func isCandidate(a *instance, openOnly bool, minAge time.Duration, now time.Time) bool {
	if !a.idle() {
		return false
	}
	if openOnly {
		if !a.open {
			return false
		}
	} else if !a.hub.empty() {
		return false
	}
	if minAge > 0 && now.Sub(a.last) < minAge {
		return false
	}
	return true
}

// pickVictimLocked selects the lowest-KeepScore eligible victim using O(k)
// sampling over m.actorRing. Caller must hold m.mu.
func (m *Manager) pickVictimLocked(openOnly bool, minAge time.Duration, now time.Time) *instance {
	n := len(m.actorRing)
	if n == 0 {
		return nil
	}
	k := m.opts.Eviction.SampleK
	if k <= 0 {
		k = 8
	}
	var best *instance
	bestScore := math.Inf(1)

	consider := func(a *instance) bool {
		if !isCandidate(a, openOnly, minAge, now) {
			return false
		}
		score := m.eviction.keepScore(a, now, openOnly)
		if best == nil || score < bestScore {
			best = a
			bestScore = score
		}
		return true
	}

	if n <= 2*k {
		for _, a := range m.actorRing {
			consider(a)
		}
		return best
	}

	found := 0
	probes := min(n, 4*k)
	for range probes {
		if consider(m.actorRing[rand.IntN(n)]) {
			found++
			if found >= k {
				return best
			}
		}
	}
	if best != nil {
		return best
	}
	// Fallback bounded scan from a random offset if random probes hit only busy actors.
	start := rand.IntN(n)
	for i := range n {
		if consider(m.actorRing[(start+i)%n]) {
			found++
			if found >= k {
				break
			}
		}
	}
	return best
}

func (m *Manager) sweepAdaptiveLocked(now time.Time, sample pressureSample) {
	band := m.eviction.evaluateLocked(m, sample)

	switch band {
	case bandAbundant:
		hotAge := max(10*time.Minute, m.opts.IdleDBClose)
		evictAge := max(60*time.Minute, m.opts.IdleEvict)
		for _, a := range m.actorRing {
			if !a.idle() {
				continue
			}
			age := now.Sub(a.last)
			if age >= evictAge && a.hub.empty() {
				m.evictIdleLocked(a)
			} else if a.open && age >= hotAge {
				a.requestClose()
			}
		}

	case bandElevated:
		hotBudget := max(4, m.open/8)
		for range hotBudget {
			v := m.pickVictimLocked(true, 60*time.Second, now)
			if v == nil {
				break
			}
			v.requestClose()
		}
		evictBudget := max(2, len(m.actors)/16)
		for range evictBudget {
			v := m.pickVictimLocked(false, 15*time.Minute, now)
			if v == nil {
				break
			}
			m.evictIdleLocked(v)
		}

	case bandScarce:
		hotBudget := max(8, m.open/4)
		for range hotBudget {
			v := m.pickVictimLocked(true, 0, now)
			if v == nil {
				break
			}
			v.requestClose()
		}
		evictBudget := max(4, len(m.actors)/8)
		for range evictBudget {
			v := m.pickVictimLocked(false, 2*time.Minute, now)
			if v == nil {
				break
			}
			m.evictIdleLocked(v)
		}

	case bandCritical:
		for _, a := range m.actorRing {
			if a.idle() && a.open {
				a.requestClose()
			}
		}
		evictBudget := max(8, len(m.actors)/4)
		for range evictBudget {
			v := m.pickVictimLocked(false, 0, now)
			if v == nil {
				break
			}
			m.evictIdleLocked(v)
		}
	}
}

func (m *Manager) evictIdleLocked(a *instance) {
	a.releasing.Store(true)
	a.drain()
	telemetry.ActorDemotions.WithLabelValues("warm_to_evicted").Inc()
}

func (m *Manager) recordKnownSizeLocked(key Key, size int64) {
	if size <= 0 || m.lastKnownSize == nil {
		return
	}
	maxEntries := max(4096, 4*m.opts.MaxActors)
	if _, exists := m.lastKnownSize[key]; !exists && len(m.lastKnownSize) >= maxEntries {
		for k := range m.lastKnownSize {
			delete(m.lastKnownSize, k)
			break
		}
	}
	m.lastKnownSize[key] = size
}

func sampleCgroupMem() (used, limit int64, ok bool) {
	curRaw, err := os.ReadFile("/sys/fs/cgroup/memory.current")
	if err != nil {
		return 0, 0, false
	}
	used, err = strconv.ParseInt(strings.TrimSpace(string(curRaw)), 10, 64)
	if err != nil || used < 0 {
		return 0, 0, false
	}
	maxRaw, err := os.ReadFile("/sys/fs/cgroup/memory.max")
	if err == nil {
		s := strings.TrimSpace(string(maxRaw))
		if s != "" && s != "max" {
			if lim, perr := strconv.ParseInt(s, 10, 64); perr == nil && lim > 0 {
				return used, lim, true
			}
		}
	}
	if lim := debug.SetMemoryLimit(-1); lim > 0 && lim < math.MaxInt64 {
		return used, lim, true
	}
	return 0, 0, false
}

func sampleProcessFD() (open, limit int, ok bool) {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return 0, 0, false
	}
	var rl syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &rl); err != nil || rl.Cur == 0 {
		return 0, 0, false
	}
	lim := int(min(rl.Cur, uint64(math.MaxInt32)))
	return len(entries), lim, true
}
