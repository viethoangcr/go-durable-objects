package config

import (
	"testing"
	"time"
)

func TestLoadStoreAllProviders(t *testing.T) {
	r2 := loadStore(Bucket{Scheme: "r2", Name: "b", Prefix: "v1/"}, func(k string) string {
		return map[string]string{
			"R2_ENDPOINT":          "https://r2.example",
			"R2_ACCESS_KEY_ID":     "ak",
			"R2_SECRET_ACCESS_KEY": "sk",
		}[k]
	})
	if r2.Endpoint != "https://r2.example" || r2.AccessKeyID != "ak" || r2.SecretAccessKey != "sk" {
		t.Fatalf("r2 store opts: %+v", r2)
	}

	s3 := loadStore(Bucket{Scheme: "s3", Name: "b", Prefix: "v1/"}, func(k string) string {
		return map[string]string{
			"AWS_ENDPOINT_URL":                 "https://s3.example",
			"AWS_REGION":                       "us-east-1",
			"AWS_ACCESS_KEY_ID":                "ak",
			"AWS_SECRET_ACCESS_KEY":            "sk",
			"AWS_SESSION_TOKEN":                "st",
			"AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "true",
		}[k]
	})
	if s3.Endpoint != "https://s3.example" || s3.Region != "us-east-1" || s3.SessionToken != "st" || !s3.VirtualHostedStyle {
		t.Fatalf("s3 store opts: %+v", s3)
	}

	az := loadStore(Bucket{Scheme: "az", Name: "c", Prefix: "v1/"}, func(k string) string {
		return map[string]string{
			"AZURE_STORAGE_SERVICE_ENDPOINT": "https://acct.blob.core.windows.net",
			"AZURE_STORAGE_ACCOUNT":          "acct",
			"AZURE_STORAGE_KEY":              "key",
			"AZURE_STORAGE_TOKEN":            "tok",
		}[k]
	})
	if az.Account != "acct" || az.SecretAccessKey != "key" || az.BearerToken != "tok" {
		t.Fatalf("az store opts: %+v", az)
	}
}

func TestLoadRuntimeDefaultsAndValidation(t *testing.T) {
	rt, err := loadRuntime(func(string) string { return "" })
	if err != nil {
		t.Fatalf("defaults: %v", err)
	}
	if rt.Alarms.Shards != 16 || rt.Alarms.RepairInterval != time.Hour ||
		!rt.Storage.JournalEnabled || !rt.Storage.JournalInline || rt.Storage.MaxConcurrentUploads != 64 ||
		!rt.Actor.OpenFresh || !rt.Actor.LeaseBoundedReads ||
		rt.Actor.MaxActorsPerPod != 4096 || rt.Actor.MaxRequestsPerActor != 512 ||
		rt.Actor.GrowthReserveBytes != 32<<20 || rt.Actor.RestoreReserveBytes != 0 ||
		rt.Actor.WriteBehindWindows != "" ||
		rt.Eviction.Policy != "adaptive" || rt.Eviction.Mem != (PctBand{Low: 55, High: 85}) ||
		rt.Eviction.FD != (PctBand{Low: 50, High: 85}) || rt.Eviction.Disk != (PctBand{Low: 60, High: 85}) ||
		rt.Eviction.SampleK != 8 || rt.Eviction.MaxConcurrentRestores != 0 {
		t.Fatalf("unexpected defaults: %+v", rt)
	}

	legacy := map[string]string{
		"JOURNAL_ENABLED":          "0",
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
	if rt.Storage.JournalEnabled || rt.Storage.JournalInline ||
		rt.Actor.OpenFresh || rt.Actor.LeaseBoundedReads ||
		rt.Eviction.Policy != "static" ||
		rt.Alarms.Shards != 16 || rt.Alarms.RepairInterval != time.Minute ||
		rt.Actor.MaxActorsPerPod != 256 || rt.Actor.MaxRequestsPerActor != 128 ||
		rt.Actor.GrowthReserveBytes != 32<<20 {
		t.Fatalf("unexpected legacy overrides: %+v", rt)
	}

	env := map[string]string{
		"JOURNAL_ENABLED":                  "1",
		"OPEN_FRESH":                       "1",
		"LEASE_BOUNDED_READS":              "1",
		"ALARM_SHARDS":                     "4",
		"ALARM_REPAIR_INTERVAL_S":          "120",
		"MAX_DIRTY_ACTORS_PER_POD":         "128",
		"MAX_ACTORS_PER_POD":               "8192",
		"MAX_REQUESTS_PER_ACTOR":           "256",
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
	}
	rt, err = loadRuntime(func(k string) string { return env[k] })
	if err != nil {
		t.Fatalf("overrides: %v", err)
	}
	if !rt.Storage.JournalInline || rt.Storage.MaxConcurrentUploads != 48 ||
		rt.Alarms.Shards != 4 || rt.Alarms.RepairInterval != 2*time.Minute ||
		rt.Actor.MaxDirtyActorsPerPod != 128 || rt.Actor.MaxActorsPerPod != 8192 ||
		rt.Actor.MaxRequestsPerActor != 256 ||
		rt.Actor.GrowthReserveBytes != 4<<20 || rt.Actor.RestoreReserveBytes != 16<<20 ||
		rt.Eviction.Policy != "cost_s3fifo" || rt.Eviction.Mem != (PctBand{Low: 50, High: 80}) ||
		rt.Eviction.FD != (PctBand{Low: 45, High: 75}) || rt.Eviction.Disk != (PctBand{Low: 55, High: 82}) ||
		rt.Eviction.SampleK != 12 || rt.Eviction.MaxConcurrentRestores != 24 {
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
		{"JOURNAL_ENABLED", "2"},
		{"JOURNAL_INLINE", "false"},
		{"PITR_ENABLED", "true"},
		{"ALARMS_ENABLED", "true"},
		{"PPROF_ENABLED", "true"},
		{"ALARM_SHARDS", "0"},
		{"ALARM_SHARDS", "17"},
		{"ALARM_REPAIR_INTERVAL_S", "0"},
		{"MAX_DIRTY_ACTORS_PER_POD", "0"},
		{"MAX_ACTORS_PER_POD", "100"},
		{"MAX_REQUESTS_PER_ACTOR", "8"},
		{"MAX_REQUESTS_PER_ACTOR", "5000"},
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
}
