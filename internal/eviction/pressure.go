package eviction

import (
	"math"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Band represents the smoothed composite pressure regime for telemetry and sweep pacing.
type Band int

const (
	// BandAbundant indicates low utilization across all dimensions (< 0.50).
	BandAbundant Band = iota
	// BandElevated indicates moderate pressure (0.50 - 0.75).
	BandElevated
	// BandScarce indicates high pressure (0.75 - 0.90).
	BandScarce
	// BandCritical indicates saturation (>= 0.90).
	BandCritical
)

const (
	percentScale = 100.0

	ewmaAlpha       = 0.3
	hysteresisNeed  = 3
	memSaturatedPct = 92.0

	actualDiskBoundPct   = 65.0
	actorPressureLowPct  = 60
	actorPressureHighPct = 90
	dirtyPressureLowPct  = 50
	dirtyPressureHighPct = 90

	earlyFlushOpenPct  = 80.0
	earlyFlushDirtyPct = 75.0
	earlyFlushMemPct   = 85.0

	criticalMemPct = 88.0
	scarceMemPct   = 75.0
	scarceDiskPct  = 80.0
	highFDPct      = 82.0
	highDiskPct    = 82.0
	warnFDPct      = 65.0
	warnMemPct     = 60.0
	warnDiskPct    = 65.0
	warnMinIdle    = 30 * time.Second

	abundantHotIdle  = 10 * time.Minute
	abundantEvictAge = 60 * time.Minute

	bandElevatedMin  = 0.50
	bandScarceMin    = 0.75
	bandCriticalMin  = 0.90
	bandElevatedExit = 0.42
	bandScarceExit   = 0.67
	bandCriticalExit = 0.82

	earlyFlushBudgetMin     = 4
	earlyFlushBudgetDivisor = 4
	criticalEvictBudgetMin  = 8
	criticalEvictBudgetDiv  = 4
	scarceDemoteBudgetMin   = 6
	scarceDemoteBudgetDiv   = 4
	scarceEvictBudgetMin    = 4
	scarceEvictBudgetDiv    = 12
	highDemoteBudgetMin     = 6
	highDemoteBudgetDiv     = 5
	warnDemoteBudgetMin     = 4
	warnDemoteBudgetDiv     = 10
)

// OSSample holds OS-level readings gathered outside Manager.mu.
type OSSample struct {
	MemUsedBytes  int64
	MemLimitBytes int64
	HasMem        bool
	FDOpen        int
	FDLimit       int
	HasFD         bool
	Sampled       bool
}

// PressureReport contains per-dimension [0,1] scores and the smoothed band.
type PressureReport struct {
	Mem        float64
	Disk       float64
	ActualDisk float64
	FD         float64
	Actors     float64
	Dirty      float64
	Composite  float64
	Band       Band
}

// SweepPlan tells the runtime exactly which tier(s) to reclaim this tick.
// Crucially, FD / OpenDB / Reserved-Disk pressure routes ONLY to Tier 1
// (Hot -> WarmDormant, 0 S3 PUTs) and early write-behind flushing, NEVER to
// Tier-2 cold evictions or multi-second 429 blackouts.
type SweepPlan struct {
	Report           PressureReport
	DemoteAllIdleT1  bool
	DemoteT1Budget   int
	DemoteT1MinIdle  time.Duration
	EvictT2Budget    int
	EvictT2MinIdle   time.Duration
	DiskBoundT2      bool
	EarlyFlushBudget int
	AbundantSweep    bool
	AbundantHotIdle  time.Duration
	AbundantEvictAge time.Duration
}

// Controller manages dimension-routed pressure tracking, EWMA smoothing, and
// hysteresis without holding locks during OS sampling.
type Controller struct {
	cfg            Config
	cap            Capacity
	ewmaP          float64
	initialized    bool
	band           Band
	belowExitCount int
	lastOS         OSSample
}

// NewController constructs a pressure Controller for cap and cfg.
func NewController(cap Capacity, cfg Config) *Controller {
	cfg.Defaults()
	return &Controller{cfg: cfg, cap: cap}
}

// Now returns the configured clock (or time.Now).
func (c *Controller) Now() time.Time {
	if c != nil && c.cfg.Now != nil {
		return c.cfg.Now()
	}
	return time.Now()
}

// SampleOS reads cgroup v2 memory and process FD utilization. Call outside locks.
func (c *Controller) SampleOS() OSSample {
	var s OSSample
	s.Sampled = true
	memFn := c.cfg.SampleMem
	if memFn == nil {
		memFn = SampleCgroupMem
	}
	if used, limit, ok := memFn(); ok && limit > 0 {
		s.MemUsedBytes, s.MemLimitBytes, s.HasMem = used, limit, true
	}
	fdFn := c.cfg.SampleFD
	if fdFn == nil {
		fdFn = SampleProcessFD
	}
	if open, limit, ok := fdFn(); ok && limit > 0 {
		s.FDOpen, s.FDLimit, s.HasFD = open, limit, true
	}
	return s
}

// Band returns the current smoothed operating band.
func (c *Controller) Band() Band { return c.band }

// IsMemSaturated reports instantaneous severe container memory saturation (>= 92%),
// used to shed cold admission ONLY when memory is genuinely exhausted right now
// (no 3-second EWMA hysteresis lockout after pressure recovers).
func (c *Controller) IsMemSaturated(s OSSample) bool {
	if s.Sampled {
		c.lastOS = s
	}
	if !c.lastOS.HasMem || c.lastOS.MemLimitBytes <= 0 {
		return false
	}
	return percentScale*float64(c.lastOS.MemUsedBytes)/float64(c.lastOS.MemLimitBytes) >= memSaturatedPct
}

// IsActualDiskBound reports whether actual on-disk bytes (>= 65% of DiskHigh)
// are the binding constraint so Tier-2 policies prioritize bytes freed per cost.
func (c *Controller) IsActualDiskBound(actualDiskBytes int64) bool {
	if c.cap.DiskHighBytes <= 0 {
		return false
	}
	return percentScale*float64(actualDiskBytes)/float64(c.cap.DiskHighBytes) >= actualDiskBoundPct
}

// Evaluate computes per-dimension pressures, updates EWMA + hysteresis band,
// and returns a dimension-routed SweepPlan.
func (c *Controller) Evaluate(snap Snapshot, osSample OSSample, idleDBClose, idleEvict time.Duration) SweepPlan {
	if osSample.Sampled {
		c.lastOS = osSample
	}
	if snap.HasMem {
		c.lastOS.MemUsedBytes, c.lastOS.MemLimitBytes, c.lastOS.HasMem = snap.MemUsedBytes, snap.MemLimitBytes, true
	}
	if snap.HasFD {
		c.lastOS.FDOpen, c.lastOS.FDLimit, c.lastOS.HasFD = snap.FDOpen, snap.FDLimit, true
	}

	var memPct, pMem float64
	if c.lastOS.HasMem && c.lastOS.MemLimitBytes > 0 {
		memPct = percentScale * float64(c.lastOS.MemUsedBytes) / float64(c.lastOS.MemLimitBytes)
		pMem = normPct(memPct, c.cfg.MemLowPct, c.cfg.MemHighPct)
	}

	var resDiskPct, actDiskPct, pDisk, pActDisk float64
	if c.cap.DiskHighBytes > 0 {
		resDiskPct = percentScale * float64(snap.ReservedDiskBytes) / float64(c.cap.DiskHighBytes)
		actDiskPct = percentScale * float64(snap.ActualDiskBytes) / float64(c.cap.DiskHighBytes)
		pDisk = normPct(resDiskPct, c.cfg.DiskLowPct, c.cfg.DiskHighPct)
		pActDisk = normPct(actDiskPct, c.cfg.DiskLowPct, c.cfg.DiskHighPct)
	}

	var fdPct, openPct, pFD float64
	if c.lastOS.HasFD && c.lastOS.FDLimit > 0 {
		fdPct = percentScale * float64(c.lastOS.FDOpen) / float64(c.lastOS.FDLimit)
		pFD = normPct(fdPct, c.cfg.FDLowPct, c.cfg.FDHighPct)
	}
	if c.cap.MaxOpenDBs > 0 {
		openPct = percentScale * float64(snap.OpenDBs) / float64(c.cap.MaxOpenDBs)
		if pOpen := normPct(openPct, c.cfg.FDLowPct, c.cfg.FDHighPct); pOpen > pFD {
			pFD = pOpen
		}
	}
	maxFDPct := max(fdPct, openPct)

	var pActors float64
	if c.cap.MaxActors > 0 {
		actorPct := percentScale * float64(snap.Actors) / float64(c.cap.MaxActors)
		pActors = normPct(actorPct, actorPressureLowPct, actorPressureHighPct)
	}

	var dirtyPct, pDirty float64
	if c.cap.MaxDirtyActors > 0 {
		dirtyPct = percentScale * float64(snap.DirtyActors) / float64(c.cap.MaxDirtyActors)
		pDirty = normPct(dirtyPct, dirtyPressureLowPct, dirtyPressureHighPct)
	}

	rawP := max(pMem, pDisk, pFD, pActors, pDirty)
	if !c.initialized {
		c.ewmaP = rawP
		c.initialized = true
	} else {
		c.ewmaP = ewmaAlpha*rawP + (1-ewmaAlpha)*c.ewmaP
	}

	target := bandForPressure(c.ewmaP)
	if target > c.band {
		c.band = target
		c.belowExitCount = 0
	} else if target < c.band {
		if c.ewmaP < exitThreshold(c.band) {
			c.belowExitCount++
			if c.belowExitCount >= hysteresisNeed {
				c.band--
				c.belowExitCount = 0
			}
		} else {
			c.belowExitCount = 0
		}
	} else {
		c.belowExitCount = 0
	}

	plan := SweepPlan{
		Report: PressureReport{
			Mem:        pMem,
			Disk:       pDisk,
			ActualDisk: pActDisk,
			FD:         pFD,
			Actors:     pActors,
			Dirty:      pDirty,
			Composite:  c.ewmaP,
			Band:       c.band,
		},
		DiskBoundT2: actDiskPct >= actualDiskBoundPct,
	}

	// Early-flush hint for dirty write-behind actors when open DB handles or dirty
	// quota approach saturation, preventing dirty actors from starving MaxOpenDBs.
	if snap.DirtyActors > 0 && (openPct >= earlyFlushOpenPct || dirtyPct >= earlyFlushDirtyPct || memPct >= earlyFlushMemPct) {
		plan.EarlyFlushBudget = max(earlyFlushBudgetMin, snap.DirtyActors/earlyFlushBudgetDivisor)
	}

	// 1. Critical container RAM: demote all idle Hot DBs, evict Tier-2 aggressively.
	if memPct >= criticalMemPct {
		plan.DemoteAllIdleT1 = true
		plan.EvictT2Budget = max(criticalEvictBudgetMin, snap.Actors/criticalEvictBudgetDiv)
		return plan
	}

	// 2. Scarce RAM or Actual Disk: batch Tier-1 + Tier-2.
	if memPct >= scarceMemPct || actDiskPct >= scarceDiskPct {
		plan.DemoteT1Budget = max(scarceDemoteBudgetMin, snap.OpenDBs/scarceDemoteBudgetDiv)
		plan.EvictT2Budget = max(scarceEvictBudgetMin, snap.Actors/scarceEvictBudgetDiv)
		if memPct < scarceMemPct {
			plan.DiskBoundT2 = true
		}
		return plan
	}

	// 3. FD / OpenDB / Reserved-Disk pressure: Tier 1 ONLY (0 S3 PUTs!).
	// Never cold-evict actors just because SQLite DB handles or growth reserves are high.
	if maxFDPct >= highFDPct || resDiskPct >= highDiskPct {
		plan.DemoteT1Budget = max(highDemoteBudgetMin, snap.OpenDBs/highDemoteBudgetDiv)
	} else if maxFDPct >= warnFDPct || memPct >= warnMemPct || resDiskPct >= warnDiskPct {
		plan.DemoteT1Budget = max(warnDemoteBudgetMin, snap.OpenDBs/warnDemoteBudgetDiv)
		plan.DemoteT1MinIdle = warnMinIdle
	}

	// 4. Gentle abundance sweep.
	plan.AbundantSweep = true
	plan.AbundantHotIdle = max(abundantHotIdle, idleDBClose)
	if c.cfg.AbundantEvictAge > 0 {
		plan.AbundantEvictAge = c.cfg.AbundantEvictAge
	} else {
		plan.AbundantEvictAge = max(abundantEvictAge, idleEvict)
	}
	return plan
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

func bandForPressure(p float64) Band {
	switch {
	case p >= bandCriticalMin:
		return BandCritical
	case p >= bandScarceMin:
		return BandScarce
	case p >= bandElevatedMin:
		return BandElevated
	default:
		return BandAbundant
	}
}

func exitThreshold(b Band) float64 {
	switch b {
	case BandCritical:
		return bandCriticalExit
	case BandScarce:
		return bandScarceExit
	case BandElevated:
		return bandElevatedExit
	default:
		return 0
	}
}

// SampleCgroupMem reads cgroup v2 memory usage and limit (falling back to GOMEMLIMIT).
func SampleCgroupMem() (used, limit int64, ok bool) {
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

// SampleProcessFD counts open file descriptors in /proc/self/fd vs RLIMIT_NOFILE.
func SampleProcessFD() (open, limit int, ok bool) {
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
