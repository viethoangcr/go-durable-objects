// Package eviction implements pluggable, two-tier, dimension-routed idle-actor
// eviction policies for godo.
//
// Tier 1 (Hot -> WarmDormant) closes idle SQLite handles to free file
// descriptors, SQLite page-cache RAM, and transient disk growth reserves at
// zero object-storage PUT cost (~2-5 ms local reopen).
//
// Tier 2 (WarmDormant -> Evicted) releases actor lease ownership and removes
// the local working copy (1 PublishAndRelease PUT; cold restore on return).
//
// Every non-static policy routes those tiers differently:
//   - sieve: one FIFO queue with a moving hand and a visited bit (second chance).
//   - s3fifo: small probation FIFO S + main FIFO M + key-only ghost FIFO G.
//   - wtinylfu: small LRU window + probation/protected SLRU + Count-Min Sketch.
//   - hyperbolic: O(k) sampling by (hits * restore cost) / (age * disk MiB).
//   - gdsf: O(k) sampling by fading hit rate * restore cost / actual disk MiB.
//   - cost_s3fifo, cost_wtinylfu: their base policy, plus cost-density sampling
//     when actual on-disk bytes are the binding constraint.
//
// static keeps legacy fixed timers and oldest-first eviction.
package eviction

import (
	"fmt"
	"slices"
	"time"
)

const (
	// MaxHitHint saturates the per-actor recent-hit hint at 0..3.
	MaxHitHint = 3

	defaultMemLowPct   = 55
	defaultMemHighPct  = 85
	defaultFDLowPct    = 50
	defaultFDHighPct   = 85
	defaultDiskLowPct  = 60
	defaultDiskHighPct = 85
	defaultSampleK     = 8
)

// Config tunes pressure watermarks and sampled eviction policies.
type Config struct {
	MemLowPct, MemHighPct   int
	FDLowPct, FDHighPct     int
	DiskLowPct, DiskHighPct int
	SampleK                 int
	AbundantEvictAge        time.Duration

	// Optional hooks for deterministic testing; nil uses OS samplers.
	SampleMem func() (used, limit int64, ok bool)
	SampleFD  func() (open, limit int, ok bool)
	Now       func() time.Time
}

// DefaultConfig returns a Config populated with RFC defaults.
func DefaultConfig() Config {
	return Config{
		MemLowPct:   defaultMemLowPct,
		MemHighPct:  defaultMemHighPct,
		FDLowPct:    defaultFDLowPct,
		FDHighPct:   defaultFDHighPct,
		DiskLowPct:  defaultDiskLowPct,
		DiskHighPct: defaultDiskHighPct,
		SampleK:     defaultSampleK,
	}
}

// Defaults fills zero-valued configuration fields with RFC defaults.
func (c *Config) Defaults() {
	d := DefaultConfig()
	if c.MemLowPct == 0 && c.MemHighPct == 0 {
		c.MemLowPct, c.MemHighPct = d.MemLowPct, d.MemHighPct
	}
	if c.FDLowPct == 0 && c.FDHighPct == 0 {
		c.FDLowPct, c.FDHighPct = d.FDLowPct, d.FDHighPct
	}
	if c.DiskLowPct == 0 && c.DiskHighPct == 0 {
		c.DiskLowPct, c.DiskHighPct = d.DiskLowPct, d.DiskHighPct
	}
	if c.SampleK == 0 {
		c.SampleK = d.SampleK
	}
}

// Valid reports whether c's percentage bands and sampling parameters are valid.
func (c Config) Valid() bool {
	return c.SampleK >= 1 &&
		c.MemLowPct >= 1 && c.MemHighPct <= 99 && c.MemLowPct < c.MemHighPct &&
		c.FDLowPct >= 1 && c.FDHighPct <= 99 && c.FDLowPct < c.FDHighPct &&
		c.DiskLowPct >= 1 && c.DiskHighPct <= 99 && c.DiskLowPct < c.DiskHighPct
}

// Entry holds the per-actor eviction metadata maintained under Manager.mu.
// Algorithms store only lightweight fields here (zero interface allocations on
// the request hot path).
type Entry struct {
	ID              uint64
	Payload         any // opaque caller handle (e.g., *actor.instance or *SimActor)
	Open            bool
	Pinned          bool // active streams/alarms/in-flight callers (cannot cold-evict)
	Dirty           bool // unpublished write-behind commits (cannot close or evict until flushed)
	AdmitTime       time.Time
	LastAccess      time.Time
	ActualDiskBytes int64   // actual on-disk DB (+ LTX image) size, excluding GrowthReserveBytes
	RestoreMS       float64 // observed cold-restore latency in milliseconds
	RestoreGETs     int     // optional estimate of GETs required for cold restore
	Hits            uint64
	HitHint         uint8 // saturating 0..MaxHitHint

	// Algorithm-private state (owned by the active Policy under Manager.mu).
	ringIdx   int
	rate      float64
	rateAt    time.Time
	priority  float64
	visitedT1 bool
	visitedT2 bool
	freqS3    uint8
	inMainS3  bool
	queueKind uint8 // 0=window, 1=probation, 2=protected
}

// CanDemoteT1 reports whether e can close its SQLite DB to WarmDormant.
func (e *Entry) CanDemoteT1() bool {
	return e.Open && !e.Dirty
}

// CanEvictT2 reports whether e can be cold-evicted and released.
func (e *Entry) CanEvictT2() bool {
	return !e.Pinned && !e.Dirty
}

// Capacity bounds a pod's actor table, open SQLite DBs, and disk budgets.
type Capacity struct {
	MaxActors      int
	MaxOpenDBs     int
	MaxDirtyActors int
	DiskHighBytes  int64
	DiskLowBytes   int64
}

// Snapshot captures instantaneous pod resource usage for one evaluation step.
type Snapshot struct {
	Now               time.Time
	Actors            int
	OpenDBs           int
	DirtyActors       int
	ReservedDiskBytes int64
	ActualDiskBytes   int64
	MemUsedBytes      int64
	MemLimitBytes     int64
	HasMem            bool
	FDOpen            int
	FDLimit           int
	HasFD             bool
}

// Policy selects Tier-1 (Hot -> WarmDormant) and Tier-2 (WarmDormant -> Evicted)
// victims. All methods are invoked while the caller holds its state lock.
type Policy interface {
	Name() string
	OnAdmit(e *Entry, now time.Time)
	OnHit(e *Entry, wasWarmReopen bool, now time.Time)
	OnDemoteT1(e *Entry, now time.Time)
	OnEvictT2(e *Entry, now time.Time)
	// PickVictimT1 picks an open, clean actor to close to WarmDormant (0 PUTs).
	// When minIdle > 0, only actors idle for at least minIdle are eligible.
	// eligible optionally applies caller-side live checks (e.g., !closing, callers==0).
	PickVictimT1(now time.Time, minIdle time.Duration, eligible func(*Entry) bool) *Entry
	// PickVictimT2 picks an idle, unpinned, clean actor to cold-evict (1 PUT).
	// diskPressure indicates that actual on-disk bytes (rather than actor slots)
	// are the binding constraint, allowing cost/size-aware policies to prioritize
	// bytes freed per unit restore cost.
	PickVictimT2(now time.Time, minIdle time.Duration, diskPressure bool, eligible func(*Entry) bool) *Entry
}

// Canonical policy names supported by EVICTION_POLICY.
const (
	PolicyStatic       = "static"
	PolicyAdaptive     = "adaptive" // alias for cost_wtinylfu (best overall aggregate policy)
	PolicySIEVE        = "sieve"
	PolicyS3FIFO       = "s3fifo"
	PolicyWTinyLFU     = "wtinylfu"
	PolicyHyperbolic   = "hyperbolic"
	PolicyGDSF         = "gdsf"
	PolicyCostS3FIFO   = "cost_s3fifo"
	PolicyCostWTinyLFU = "cost_wtinylfu"
)

var validPolicies = []string{
	PolicyStatic,
	PolicyAdaptive,
	PolicySIEVE,
	PolicyS3FIFO,
	PolicyWTinyLFU,
	PolicyHyperbolic,
	PolicyGDSF,
	PolicyCostS3FIFO,
	PolicyCostWTinyLFU,
}

// ValidPolicy reports whether name is a recognized EVICTION_POLICY value.
func ValidPolicy(name string) bool {
	return slices.Contains(validPolicies, name)
}

// PolicyNames returns all supported non-static policy names in canonical order.
func PolicyNames() []string {
	return []string{
		PolicySIEVE,
		PolicyS3FIFO,
		PolicyWTinyLFU,
		PolicyHyperbolic,
		PolicyGDSF,
		PolicyCostS3FIFO,
		PolicyCostWTinyLFU,
	}
}

// NewPolicy constructs a pluggable Policy by name.
func NewPolicy(name string, cap Capacity, cfg Config) (Policy, error) {
	cfg.Defaults()
	switch name {
	case "", PolicyStatic:
		return newStatic(), nil
	case PolicySIEVE:
		return newSIEVE(), nil
	case PolicyS3FIFO:
		return newS3FIFO(cap.MaxActors), nil
	case PolicyWTinyLFU:
		return newWTinyLFU(cap.MaxActors), nil
	case PolicyHyperbolic:
		return newHyperbolic(cfg.SampleK), nil
	case PolicyGDSF:
		return newGDSF(cap.MaxActors, cfg.SampleK), nil
	case PolicyCostS3FIFO:
		return newCostS3FIFO(cap.MaxActors, cfg.SampleK), nil
	case PolicyCostWTinyLFU, PolicyAdaptive:
		return newCostWTinyLFU(cap.MaxActors, cfg.SampleK), nil
	default:
		return nil, fmt.Errorf("unknown eviction policy %q (want static|adaptive|sieve|s3fifo|wtinylfu|hyperbolic|gdsf|cost_s3fifo|cost_wtinylfu)", name)
	}
}
