package main

import (
	"testing"

	"github.com/viethoangcr/go-durable-objects/internal/config"
)

func TestParseBoolEnvStrict(t *testing.T) {
	t.Setenv("TEST_BOOL_FLAG", "")
	if v, err := config.ParseBoolEnv("TEST_BOOL_FLAG", true); err != nil || !v {
		t.Fatalf("empty default true: v=%v err=%v", v, err)
	}
	t.Setenv("TEST_BOOL_FLAG", "0")
	if v, err := config.ParseBoolEnv("TEST_BOOL_FLAG", true); err != nil || v {
		t.Fatalf("0: v=%v err=%v", v, err)
	}
	t.Setenv("TEST_BOOL_FLAG", "1")
	if v, err := config.ParseBoolEnv("TEST_BOOL_FLAG", false); err != nil || !v {
		t.Fatalf("1: v=%v err=%v", v, err)
	}
	for _, bad := range []string{"true", "false", "yes", "2"} {
		t.Setenv("TEST_BOOL_FLAG", bad)
		if _, err := config.ParseBoolEnv("TEST_BOOL_FLAG", false); err == nil {
			t.Fatalf("expected error for %q", bad)
		}
	}
}

func TestRejectDurableEnvInLocal(t *testing.T) {
	for _, k := range config.DurableOnlyEnvVars {
		t.Run(k, func(t *testing.T) {
			t.Setenv(k, "1")
			if err := config.RejectDurableEnvInLocal(); err == nil {
				t.Fatalf("expected -local to reject %s", k)
			}
		})
	}
}
