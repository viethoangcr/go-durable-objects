package main

import (
	"testing"
)

func TestParseBoolEnvStrict(t *testing.T) {
	t.Setenv("TEST_BOOL_FLAG", "")
	if v, err := parseBoolEnv("TEST_BOOL_FLAG", true); err != nil || !v {
		t.Fatalf("empty default true: v=%v err=%v", v, err)
	}
	t.Setenv("TEST_BOOL_FLAG", "0")
	if v, err := parseBoolEnv("TEST_BOOL_FLAG", true); err != nil || v {
		t.Fatalf("0: v=%v err=%v", v, err)
	}
	t.Setenv("TEST_BOOL_FLAG", "1")
	if v, err := parseBoolEnv("TEST_BOOL_FLAG", false); err != nil || !v {
		t.Fatalf("1: v=%v err=%v", v, err)
	}
	for _, bad := range []string{"true", "false", "yes", "2"} {
		t.Setenv("TEST_BOOL_FLAG", bad)
		if _, err := parseBoolEnv("TEST_BOOL_FLAG", false); err == nil {
			t.Fatalf("expected error for %q", bad)
		}
	}
}

func TestRejectDurableEnvInLocal(t *testing.T) {
	for _, k := range []string{
		"WRITE_BEHIND_WINDOWS", "JOURNAL_ENABLED", "JOURNAL_INLINE",
		"OPEN_FRESH", "LEASE_BOUNDED_READS", "ALARM_SHARDS",
		"ALARM_REPAIR_INTERVAL_S", "MAX_DIRTY_ACTORS_PER_POD",
		"PITR_ENABLED", "ALARMS_ENABLED", "BUCKET_URL",
	} {
		t.Run(k, func(t *testing.T) {
			t.Setenv(k, "1")
			if err := rejectDurableEnvInLocal(); err == nil {
				t.Fatalf("expected -local to reject %s", k)
			}
		})
	}
}
