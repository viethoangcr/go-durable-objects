package config

import (
	"strconv"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
)

func TestLoadStoreAllProviders(t *testing.T) {
	r2Raw := loadStore(Bucket{Scheme: "r2", Name: "b", Prefix: "v1/"}, func(k string) string {
		return map[string]string{
			"R2_ENDPOINT":          "https://r2.example",
			"R2_ACCESS_KEY_ID":     "ak",
			"R2_SECRET_ACCESS_KEY": "sk",
		}[k]
	})
	r2, ok := r2Raw.(durable.R2Config)
	if !ok || r2.Endpoint != "https://r2.example" || r2.Bucket != "b" || r2.Prefix != "v1/" ||
		r2.AccessKeyID != "ak" || r2.SecretAccessKey != "sk" {
		t.Fatalf("r2 store cfg: %#v", r2Raw)
	}

	s3Raw := loadStore(Bucket{Scheme: "s3", Name: "b", Prefix: "v1/"}, func(k string) string {
		return map[string]string{
			"AWS_ENDPOINT_URL":                 "https://s3.example",
			"AWS_REGION":                       "us-east-1",
			"AWS_ACCESS_KEY_ID":                "ak",
			"AWS_SECRET_ACCESS_KEY":            "sk",
			"AWS_SESSION_TOKEN":                "st",
			"AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "true",
		}[k]
	})
	s3, ok := s3Raw.(durable.S3Config)
	if !ok || s3.Endpoint != "https://s3.example" || s3.Region != "us-east-1" || s3.Bucket != "b" ||
		s3.Prefix != "v1/" || s3.AccessKeyID != "ak" || s3.SecretAccessKey != "sk" ||
		s3.SessionToken != "st" || !s3.VirtualHostedStyle {
		t.Fatalf("s3 store cfg: %#v", s3Raw)
	}

	azRaw := loadStore(Bucket{Scheme: "az", Name: "c", Prefix: "v1/"}, func(k string) string {
		return map[string]string{
			"AZURE_STORAGE_SERVICE_ENDPOINT": "https://acct.blob.core.windows.net",
			"AZURE_STORAGE_ACCOUNT":          "acct",
			"AZURE_STORAGE_KEY":              "key",
			"AZURE_STORAGE_TOKEN":            "tok",
		}[k]
	})
	az, ok := azRaw.(durable.AzureBlobConfig)
	if !ok || az.Endpoint != "https://acct.blob.core.windows.net" || az.Account != "acct" ||
		az.Container != "c" || az.Prefix != "v1/" || az.AccountKey != "key" || az.BearerToken != "tok" {
		t.Fatalf("az store cfg: %#v", azRaw)
	}
}

func TestLoadRuntimeDefaultsAndValidation(t *testing.T) {
	rt, err := loadRuntime(func(string) string { return "" })
	if err != nil {
		t.Fatalf("defaults: %v", err)
	}
	if rt.Alarms.Shards != 16 || rt.Alarms.RepairInterval != time.Hour ||
		!rt.Storage.JournalInline || rt.Storage.JournalIdleConfirm != 0 ||
		rt.Storage.CompactionMinBytes != 0 || rt.Storage.CompactionMinObjects != 0 ||
		rt.Storage.MaxConcurrentUploads != 64 ||
		!rt.Actor.OpenFresh || !rt.Actor.LeaseBoundedReads ||
		rt.Actor.MaxActorsPerPod != 4096 || rt.Actor.MaxRequestsPerActor != 512 ||
		rt.Actor.MaxStreamsPerPod != 1024 ||
		rt.Actor.DiskHighBytes != 0 || rt.Actor.DiskLowBytes != 0 || rt.Actor.IdleEvictDelay != 0 ||
		rt.Actor.MaxTotalPendingBytes != 128<<20 || rt.Actor.MaxWait != 5*time.Second ||
		rt.Actor.MaxPendingAge != 30*time.Second || rt.Actor.ActivationTimeout != 6*time.Hour ||
		rt.Actor.GrowthReserveBytes != 32<<20 || rt.Actor.RestoreReserveBytes != 0 ||
		rt.Actor.WriteBehindWindows != "" ||
		rt.Eviction.Policy != "adaptive" || rt.Eviction.Mem != (PctBand{Low: 55, High: 85}) ||
		rt.Eviction.FD != (PctBand{Low: 50, High: 85}) || rt.Eviction.Disk != (PctBand{Low: 60, High: 85}) ||
		rt.Eviction.SampleK != 8 || rt.Eviction.MaxConcurrentRestores != 0 || rt.Eviction.AbundantEvictAge != 0 ||
		rt.Cluster.StickyLocalPlacement {
		t.Fatalf("unexpected defaults: %+v", rt)
	}

	legacy := map[string]string{
		"JOURNAL_INLINE":           "0",
		"OPEN_FRESH":               "0",
		"LEASE_BOUNDED_READS":      "0",
		"EVICTION_POLICY":          "static",
		"ALARM_SHARDS":             "16",
		"ALARM_REPAIR_INTERVAL_S":  "60",
		"MAX_ACTORS_PER_POD":       "256",
		"MAX_REQUESTS_PER_ACTOR":   "128",
		"ACTOR_GROWTH_RESERVE_MIB": "32",
	}
	rt, err = loadRuntime(func(k string) string { return legacy[k] })
	if err != nil {
		t.Fatalf("legacy overrides: %v", err)
	}
	if rt.Storage.JournalInline ||
		rt.Actor.OpenFresh || rt.Actor.LeaseBoundedReads ||
		rt.Eviction.Policy != "static" ||
		rt.Alarms.Shards != 16 || rt.Alarms.RepairInterval != time.Minute ||
		rt.Actor.MaxActorsPerPod != 256 || rt.Actor.MaxRequestsPerActor != 128 ||
		rt.Actor.GrowthReserveBytes != 32<<20 {
		t.Fatalf("unexpected legacy overrides: %+v", rt)
	}

	env := map[string]string{
		"JOURNAL_INLINE":                   "1",
		"JOURNAL_IDLE_CONFIRM_MS":          "1500",
		"COMPACTION_MIN_KIB":               "2048",
		"COMPACTION_MIN_OBJECTS":           "64",
		"OPEN_FRESH":                       "1",
		"LEASE_BOUNDED_READS":              "1",
		"ALARM_SHARDS":                     "4",
		"ALARM_REPAIR_INTERVAL_S":          "120",
		"MAX_DIRTY_ACTORS_PER_POD":         "128",
		"MAX_ACTORS_PER_POD":               "8192",
		"MAX_REQUESTS_PER_ACTOR":           "256",
		"MAX_STREAMS_PER_POD":              "16384",
		"DISK_HIGH_MIB":                    "32768",
		"DISK_LOW_MIB":                     "24576",
		"IDLE_EVICT_DELAY_S":               "60",
		"MAX_TOTAL_PENDING_MIB":            "256",
		"MAX_WAIT_MS":                      "2000",
		"MAX_PENDING_AGE_S":                "20",
		"ACTIVATION_TIMEOUT_S":             "3600",
		"MAX_CONCURRENT_UPLOADS":           "48",
		"ACTOR_GROWTH_RESERVE_MIB":         "4",
		"ACTOR_RESTORE_RESERVE_MIB":        "16",
		"EVICTION_POLICY":                  "cost_s3fifo",
		"EVICTION_MEM_LOW_PCT":             "50",
		"EVICTION_MEM_HIGH_PCT":            "80",
		"EVICTION_FD_LOW_PCT":              "45",
		"EVICTION_FD_HIGH_PCT":             "75",
		"EVICTION_DISK_LOW_PCT":            "55",
		"EVICTION_DISK_HIGH_PCT":           "82",
		"EVICTION_SAMPLE_K":                "12",
		"EVICTION_MAX_CONCURRENT_RESTORES": "24",
		"EVICTION_ABUNDANT_EVICT_AGE_S":    "300",
		"STICKY_LOCAL_PLACEMENT":           "1",
	}
	rt, err = loadRuntime(func(k string) string { return env[k] })
	if err != nil {
		t.Fatalf("overrides: %v", err)
	}
	if !rt.Storage.JournalInline || rt.Storage.JournalIdleConfirm != 1500*time.Millisecond ||
		rt.Storage.CompactionMinBytes != 2048<<10 || rt.Storage.CompactionMinObjects != 64 ||
		rt.Storage.MaxConcurrentUploads != 48 ||
		rt.Alarms.Shards != 4 || rt.Alarms.RepairInterval != 2*time.Minute ||
		rt.Actor.MaxDirtyActorsPerPod != 128 || rt.Actor.MaxActorsPerPod != 8192 ||
		rt.Actor.MaxRequestsPerActor != 256 || rt.Actor.MaxStreamsPerPod != 16384 ||
		rt.Actor.DiskHighBytes != 32768<<20 || rt.Actor.DiskLowBytes != 24576<<20 ||
		rt.Actor.IdleEvictDelay != 60*time.Second || rt.Actor.MaxTotalPendingBytes != 256<<20 ||
		rt.Actor.MaxWait != 2*time.Second || rt.Actor.MaxPendingAge != 20*time.Second ||
		rt.Actor.ActivationTimeout != time.Hour ||
		rt.Actor.GrowthReserveBytes != 4<<20 || rt.Actor.RestoreReserveBytes != 16<<20 ||
		rt.Eviction.Policy != "cost_s3fifo" || rt.Eviction.Mem != (PctBand{Low: 50, High: 80}) ||
		rt.Eviction.FD != (PctBand{Low: 45, High: 75}) || rt.Eviction.Disk != (PctBand{Low: 55, High: 82}) ||
		rt.Eviction.SampleK != 12 || rt.Eviction.MaxConcurrentRestores != 24 ||
		rt.Eviction.AbundantEvictAge != 5*time.Minute || !rt.Cluster.StickyLocalPlacement {
		t.Fatalf("unexpected overrides: %+v", rt)
	}

	for _, pol := range []string{"static", "adaptive", "sieve", "s3fifo", "wtinylfu", "hyperbolic", "gdsf", "cost_s3fifo", "cost_wtinylfu"} {
		got, err := loadRuntime(func(k string) string {
			if k == "EVICTION_POLICY" {
				return pol
			}
			return ""
		})
		if err != nil || got.Eviction.Policy != pol {
			t.Errorf("policy %q failed: got=%q err=%v", pol, got.Eviction.Policy, err)
		}
	}

	for _, tc := range []struct{ k, v string }{
		{"OPEN_FRESH", "true"},
		{"LEASE_BOUNDED_READS", "yes"},
		{"JOURNAL_INLINE", "2"},
		{"JOURNAL_INLINE", "false"},
		{"ALARMS_ENABLED", "true"},
		{"PPROF_ENABLED", "true"},
		{"ALARM_SHARDS", "0"},
		{"ALARM_SHARDS", "17"},
		{"ALARM_REPAIR_INTERVAL_S", "0"},
		{"MAX_DIRTY_ACTORS_PER_POD", "0"},
		{"MAX_ACTORS_PER_POD", "100"},
		{"MAX_REQUESTS_PER_ACTOR", "8"},
		{"MAX_REQUESTS_PER_ACTOR", "5000"},
		{"MAX_STREAMS_PER_POD", "8"},
		{"MAX_STREAMS_PER_POD", "200000"},
		{"DISK_HIGH_MIB", "2079"},
		{"DISK_HIGH_MIB", "2000000"},
		{"IDLE_EVICT_DELAY_S", "5"},
		{"IDLE_EVICT_DELAY_S", "100000"},
		{"MAX_TOTAL_PENDING_MIB", "4"},
		{"MAX_TOTAL_PENDING_MIB", "8192"},
		{"MAX_WAIT_MS", "50"},
		{"MAX_WAIT_MS", "70000"},
		{"MAX_PENDING_AGE_S", "0"},
		{"MAX_PENDING_AGE_S", "301"},
		{"ACTIVATION_TIMEOUT_S", "4"},
		{"ACTIVATION_TIMEOUT_S", "21601"},
		{"JOURNAL_IDLE_CONFIRM_MS", "50"},
		{"JOURNAL_IDLE_CONFIRM_MS", "70000"},
		{"COMPACTION_MIN_KIB", "8"},
		{"COMPACTION_MIN_KIB", "2000000"},
		{"COMPACTION_MIN_OBJECTS", "0"},
		{"COMPACTION_MIN_OBJECTS", "20000"},
		{"MAX_CONCURRENT_UPLOADS", "0"},
		{"MAX_CONCURRENT_UPLOADS", "1000"},
		{"ACTOR_GROWTH_RESERVE_MIB", "1"},
		{"ACTOR_RESTORE_RESERVE_MIB", "2"},
		{"EVICTION_POLICY", "lru"},
		{"EVICTION_MEM_LOW_PCT", "90"},
		{"EVICTION_MEM_HIGH_PCT", "50"},
		{"EVICTION_FD_LOW_PCT", "0"},
		{"EVICTION_DISK_HIGH_PCT", "100"},
		{"EVICTION_SAMPLE_K", "0"},
		{"EVICTION_SAMPLE_K", "200"},
		{"EVICTION_MAX_CONCURRENT_RESTORES", "0"},
		{"EVICTION_MAX_CONCURRENT_RESTORES", "2000"},
		{"EVICTION_ABUNDANT_EVICT_AGE_S", "10"},
		{"EVICTION_ABUNDANT_EVICT_AGE_S", "100000"},
		{"STICKY_LOCAL_PLACEMENT", "true"},
	} {
		if _, err := loadRuntime(func(k string) string {
			if k == tc.k {
				return tc.v
			}
			return ""
		}); err == nil {
			t.Errorf("expected error for %s=%q", tc.k, tc.v)
		}
	}

	// With DISK_HIGH_MIB unset, DISK_LOW_MIB is bounded by the actor default.
	for low, ok := range map[int]bool{actor.DefaultDiskHigh>>20 - 1: true, actor.DefaultDiskHigh >> 20: false} {
		_, err := loadRuntime(func(k string) string {
			return map[string]string{"DISK_LOW_MIB": strconv.Itoa(low)}[k]
		})
		if (err == nil) != ok {
			t.Errorf("DISK_LOW_MIB=%d: err = %v", low, err)
		}
	}

	if _, err := loadRuntime(func(k string) string {
		return map[string]string{"DISK_HIGH_MIB": "4096", "DISK_LOW_MIB": "4096"}[k]
	}); err == nil {
		t.Error("expected error when DISK_LOW_MIB == DISK_HIGH_MIB")
	}

	baseCfg := Config{IdleDBCloseDelay: 15 * time.Second, GroupCommitWindow: 10 * time.Millisecond}
	badIdle := rt
	badIdle.Actor.IdleEvictDelay = 15 * time.Second
	if err := badIdle.ValidateWith(baseCfg); err == nil {
		t.Error("expected ValidateWith error when IDLE_EVICT_DELAY_S <= IDLE_DB_CLOSE_DELAY_S")
	}
	badAge := rt
	badAge.Actor.MaxPendingAge = 10 * time.Millisecond
	if err := badAge.ValidateWith(baseCfg); err == nil {
		t.Error("expected ValidateWith error when MAX_PENDING_AGE_S <= GROUP_COMMIT_WINDOW_MS")
	}
	if err := rt.ValidateWith(baseCfg); err != nil {
		t.Errorf("expected valid runtime to pass ValidateWith: %v", err)
	}
}

func TestRejectDurableEnv(t *testing.T) {
	if err := rejectDurableEnv(func(string) string { return "" }); err != nil {
		t.Fatalf("empty env should pass: %v", err)
	}
	for _, k := range DurableOnlyEnvVars {
		if err := rejectDurableEnv(func(name string) string {
			if name == k {
				return "1"
			}
			return ""
		}); err == nil {
			t.Errorf("expected %s to be rejected in -local", k)
		}
	}
	for _, k := range []string{"LEASE_TTL_S", "COMPACTION_RATIO"} {
		if err := rejectDurableEnv(func(name string) string {
			if name == k {
				return "2"
			}
			return ""
		}); err == nil {
			t.Errorf("expected durable core setting %s to be rejected in -local", k)
		}
	}
}
