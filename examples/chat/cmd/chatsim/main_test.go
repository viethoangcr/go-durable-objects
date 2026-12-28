package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestConfigDurationRoundTrip(t *testing.T) {
	dir := t.TempDir()
	in := filepath.Join(dir, "config.json")
	const cfgJSON = `{"name":"custom","users":10,"channels":5,"duration_ns":2500000000,"mega_burst_duration_ns":1500000000}`
	if err := os.WriteFile(in, []byte(cfgJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := loadConfig("", in, 0, 0, 0, 0)
	if err != nil || cfg.Duration != 2500*time.Millisecond || cfg.MegaBurstDuration != 1500*time.Millisecond {
		t.Fatalf("loaded config duration = %v burst = %v: %v", cfg.Duration, cfg.MegaBurstDuration, err)
	}
	out := filepath.Join(dir, "roundtrip.json")
	writeJSON(out, cfg)
	reloaded, err := loadConfig("", out, 0, 0, 0, 0)
	if err != nil || reloaded.Duration != 2500*time.Millisecond || reloaded.MegaBurstDuration != 1500*time.Millisecond {
		t.Fatalf("reloaded config duration = %v burst = %v: %v", reloaded.Duration, reloaded.MegaBurstDuration, err)
	}
}
