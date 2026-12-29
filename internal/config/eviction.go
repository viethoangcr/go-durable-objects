package config

import (
	"fmt"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/eviction"
)

// PctBand holds a validated [Low, High] percentage watermark pair.
type PctBand struct {
	Low  int
	High int
}

// EvictionRuntime holds idle-actor eviction policy selection, pressure
// watermarks, and restore concurrency bounds.
type EvictionRuntime struct {
	Policy                string
	Mem                   PctBand
	FD                    PctBand
	Disk                  PctBand
	SampleK               int
	MaxConcurrentRestores int
	AbundantEvictAge      time.Duration
}

var (
	evictDefaults = eviction.DefaultConfig()
	evictPolicy   = SettingDoc{
		Name: "EVICTION_POLICY", Default: eviction.PolicyAdaptive, DurableOnly: true,
		Range:   "static|adaptive|sieve|s3fifo|wtinylfu|hyperbolic|gdsf|cost_s3fifo|cost_wtinylfu",
		Meaning: "Selects two-tier idle-actor eviction policy and dimension-routed pressure controller.",
		Tuning:  "Use adaptive for general workloads, cost_s3fifo for abrupt cohort shifts, or gdsf for extreme DB size skew. Avoid static in production.",
	}
	evictMemLow = intSpec{
		name: "EVICTION_MEM_LOW_PCT", def: evictDefaults.MemLowPct, min: 1, max: 98, durableOnly: true,
		meaning: "Lower bound of container memory pressure normalization band (must be < EVICTION_MEM_HIGH_PCT).",
		tuning:  "Lower to 45 on noisy-neighbor hosts or bursty pods to shed Tier-2 actors earlier before the 92% admission wall.",
	}
	evictMemHigh = intSpec{
		name: "EVICTION_MEM_HIGH_PCT", def: evictDefaults.MemHighPct, min: 2, max: 99, durableOnly: true,
		meaning: "Upper bound of container memory pressure normalization band (must be > EVICTION_MEM_LOW_PCT).",
		tuning:  "Keep below 90 so eviction reaches full pressure before cgroup OOM kills.",
	}
	evictFDLow = intSpec{
		name: "EVICTION_FD_LOW_PCT", def: evictDefaults.FDLowPct, min: 1, max: 98, durableOnly: true,
		meaning: "Lower bound of open FD / MaxOpenDBs pressure band (must be < EVICTION_FD_HIGH_PCT).",
		tuning:  "Lower to 40 on tight ulimit pods so Tier-1 handle closing begins earlier at 0 PUTs.",
	}
	evictFDHigh = intSpec{
		name: "EVICTION_FD_HIGH_PCT", def: evictDefaults.FDHighPct, min: 2, max: 99, durableOnly: true,
		meaning: "Upper bound of open FD / MaxOpenDBs pressure band (must be > EVICTION_FD_LOW_PCT).",
		tuning:  "Keep 75-85 to leave FD headroom for incoming streams and peer connections.",
	}
	evictDiskLow = intSpec{
		name: "EVICTION_DISK_LOW_PCT", def: evictDefaults.DiskLowPct, min: 1, max: 98, durableOnly: true,
		meaning: "Lower bound of disk pressure normalization band (must be < EVICTION_DISK_HIGH_PCT).",
		tuning:  "Pair with DISK_HIGH_MIB/DISK_LOW_MIB to smooth Tier-2 eviction ramps.",
	}
	evictDiskHigh = intSpec{
		name: "EVICTION_DISK_HIGH_PCT", def: evictDefaults.DiskHighPct, min: 2, max: 99, durableOnly: true,
		meaning: "Upper bound of disk pressure normalization band (must be > EVICTION_DISK_LOW_PCT).",
		tuning:  "Keep below 90 so local snapshots and WALs do not fill emptyDir.",
	}
	evictSampleK = intSpec{
		name: "EVICTION_SAMPLE_K", def: evictDefaults.SampleK, min: 1, max: 128, durableOnly: true,
		meaning: "Candidate sample size for sampled eviction policies (gdsf, hyperbolic, cost_*).",
		tuning:  "8 is balanced; raise to 16 for slightly better victim quality under extreme size skew at minimal CPU cost.",
	}
	evictMaxRestores = intSpec{
		name: "EVICTION_MAX_CONCURRENT_RESTORES", def: 0, min: 1, max: 1024, durableOnly: true, defText: "unset (auto)",
		meaning: "Caps concurrent Stage-1 cold restores (unset = max(16, MaxOpenDBs/4) non-static; godo caps durable.Config at 256).",
		tuning:  "Set 16-32 explicitly when large DBs restore simultaneously to prevent disk/RSS spikes.",
	}
	evictAbundantEvictAgeSec = intSpec{
		name: "EVICTION_ABUNDANT_EVICT_AGE_S", def: 0, min: 30, max: 86400, durableOnly: true, defText: "unset (auto: 3600s)",
		meaning: "Overrides the 60m default idle eviction age floor in non-static policies when not under pressure.",
		tuning:  "Lower (e.g. 300-900s) to shed idle actors sooner on scale-up/cost-sensitive clusters; leave unset to avoid cold restores.",
	}
)

func evictionSettingDocs() []SettingDoc {
	return docsFor("Eviction",
		evictPolicy, evictMemLow, evictMemHigh, evictFDLow, evictFDHigh,
		evictDiskLow, evictDiskHigh, evictSampleK, evictMaxRestores, evictAbundantEvictAgeSec,
	)
}

func loadEvictionRuntime(getenv func(string) string) (EvictionRuntime, error) {
	e := EvictionRuntime{Policy: getenv(evictPolicy.Name)}
	if e.Policy == "" {
		e.Policy = eviction.PolicyAdaptive
	} else if !eviction.ValidPolicy(e.Policy) {
		return EvictionRuntime{}, fmt.Errorf("EVICTION_POLICY must be one of static|adaptive|sieve|s3fifo|wtinylfu|hyperbolic|gdsf|cost_s3fifo|cost_wtinylfu")
	}
	var err error
	if e.Mem, err = parsePctBand(getenv, evictMemLow, evictMemHigh); err != nil {
		return EvictionRuntime{}, err
	}
	if e.FD, err = parsePctBand(getenv, evictFDLow, evictFDHigh); err != nil {
		return EvictionRuntime{}, err
	}
	if e.Disk, err = parsePctBand(getenv, evictDiskLow, evictDiskHigh); err != nil {
		return EvictionRuntime{}, err
	}
	if e.SampleK, err = evictSampleK.parse(getenv); err != nil {
		return EvictionRuntime{}, err
	}
	if e.MaxConcurrentRestores, err = evictMaxRestores.parse(getenv); err != nil {
		return EvictionRuntime{}, err
	}
	abundantSec, err := evictAbundantEvictAgeSec.parse(getenv)
	if err != nil {
		return EvictionRuntime{}, err
	}
	e.AbundantEvictAge = time.Duration(abundantSec) * time.Second
	return e, nil
}

func parsePctBand(getenv func(string) string, lowSpec, highSpec intSpec) (PctBand, error) {
	low, err := lowSpec.parse(getenv)
	if err != nil {
		return PctBand{}, err
	}
	high, err := highSpec.parse(getenv)
	if err != nil {
		return PctBand{}, err
	}
	if low >= high {
		return PctBand{}, fmt.Errorf("%s (%d) must be less than %s (%d)", lowSpec.name, low, highSpec.name, high)
	}
	return PctBand{Low: low, High: high}, nil
}
