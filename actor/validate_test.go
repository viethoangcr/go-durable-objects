package actor

import (
	"strings"
	"testing"
	"time"
)

func TestValidateNamesTheField(t *testing.T) {
	for want, set := range map[string]func(*Options){
		"GroupWindow is 21ms; must be at most 20ms":                                                                   func(o *Options) { o.GroupWindow = 21 * time.Millisecond },
		"Cache.MaxActors is -1; must be at least 1":                                                                   func(o *Options) { o.Cache.MaxActors = -1 },
		"Cache.MaxOpenDBs is -1; must be at least 1":                                                                  func(o *Options) { o.Cache.MaxOpenDBs = -1 },
		"Cache.IdleDBClose is -1s; must be positive":                                                                  func(o *Options) { o.Cache.IdleDBClose = -time.Second },
		"Cache.IdleEvict (1s) must be greater than Cache.IdleDBClose (2s)":                                            func(o *Options) { o.Cache.IdleDBClose, o.Cache.IdleEvict = 2*time.Second, time.Second },
		"Cache.DiskHigh is 1; must be at least ":                                                                      func(o *Options) { o.Cache.DiskHigh = 1 },
		"Cache.DiskLow is -1; must be at least 1":                                                                     func(o *Options) { o.Cache.DiskLow = -1 },
		"Cache.DiskLow (4294967296) must be less than Cache.DiskHigh (4294967296)":                                    func(o *Options) { o.Cache.DiskLow, o.Cache.DiskHigh = 4<<30, 4<<30 },
		"Admission.MaxRequests is -1; must be at least 1":                                                             func(o *Options) { o.Admission.MaxRequests = -1 },
		"Admission.MaxStreams is -1; must be at least 1":                                                              func(o *Options) { o.Admission.MaxStreams = -1 },
		"Admission.MaxBytes is -1; must be at least 1":                                                                func(o *Options) { o.Admission.MaxBytes = -1 },
		"Admission.MaxTotalBytes is -1; must be at least 1":                                                           func(o *Options) { o.Admission.MaxTotalBytes = -1 },
		"Admission.MaxWait is -1s; must be positive":                                                                  func(o *Options) { o.Admission.MaxWait = -time.Second },
		"Admission.MaxPendingAge (5ms) must be greater than GroupWindow (5ms)":                                        func(o *Options) { o.Admission.MaxPendingAge, o.GroupWindow = 5*time.Millisecond, 5*time.Millisecond },
		"Admission.ActivationTimeout is -1s; must be positive":                                                        func(o *Options) { o.Admission.ActivationTimeout = -time.Second },
		`Eviction.Policy is "lru"; must be one of static, adaptive`:                                                   func(o *Options) { o.Eviction.Policy = "lru" },
		"Eviction.MaxConcurrentRestores is -1; must be at least 0":                                                    func(o *Options) { o.Eviction.MaxConcurrentRestores = -1 },
		"Eviction.SampleK is -1; must be at least 1":                                                                  func(o *Options) { o.Eviction.SampleK = -1 },
		"Eviction.MemLowPct (90) and Eviction.MemHighPct (0) must satisfy 1 <= low < high <= 99; set both or neither": func(o *Options) { o.Eviction.MemLowPct = 90 },
		"Eviction.FDLowPct (0) and Eviction.FDHighPct (100) must":                                                     func(o *Options) { o.Eviction.FDHighPct = 100 },
		"Eviction.DiskLowPct (90) and Eviction.DiskHighPct (80) must":                                                 func(o *Options) { o.Eviction.DiskLowPct, o.Eviction.DiskHighPct = 90, 80 },
	} {
		var opts Options
		set(&opts)
		// Exactly one problem, so that no rule reports another field.
		if err := opts.Validate(); err == nil || !strings.HasPrefix(err.Error(), "actor: "+want) || strings.Contains(err.Error(), "\n") {
			t.Errorf("got %v, want %s", err, want)
		}
	}
	both := Options{Cache: CacheOptions{MaxOpenDBs: -1}, Admission: AdmissionOptions{MaxWait: -1}}
	if err := both.Validate(); err == nil || strings.Count(err.Error(), "\n") != 1 {
		t.Errorf("want both problems, got %v", err)
	}
	if err := (Options{}).Validate(); err != nil {
		t.Errorf("zero options: %v", err)
	}
}
