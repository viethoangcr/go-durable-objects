package eviction

import (
	"testing"
	"time"
)

func TestAbundantEvictAgeOverride(t *testing.T) {
	now := time.Unix(1000, 0)
	sample := OSSample{MemUsedBytes: 100, MemLimitBytes: 1000, HasMem: true, FDOpen: 10, FDLimit: 1000, HasFD: true, Sampled: true}
	snap := Snapshot{Now: now, Actors: 4, OpenDBs: 2}

	defaultCtrl := NewController(Capacity{MaxActors: 100, MaxOpenDBs: 100, DiskHighBytes: 1 << 30, DiskLowBytes: 512 << 20}, DefaultConfig())
	defaultPlan := defaultCtrl.Evaluate(snap, sample, 15*time.Second, 30*time.Second)
	if defaultPlan.AbundantEvictAge != abundantEvictAge {
		t.Fatalf("default AbundantEvictAge = %v, want %v", defaultPlan.AbundantEvictAge, abundantEvictAge)
	}

	cfg := DefaultConfig()
	cfg.AbundantEvictAge = 5 * time.Minute
	customCtrl := NewController(Capacity{MaxActors: 100, MaxOpenDBs: 100, DiskHighBytes: 1 << 30, DiskLowBytes: 512 << 20}, cfg)
	customPlan := customCtrl.Evaluate(snap, sample, 15*time.Second, 30*time.Second)
	if customPlan.AbundantEvictAge != 5*time.Minute {
		t.Fatalf("custom AbundantEvictAge = %v, want 5m", customPlan.AbundantEvictAge)
	}
}
