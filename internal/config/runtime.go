package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Runtime groups validated durable-server settings by subsystem so each area
// can evolve independently without bloating a single flat struct.
type Runtime struct {
	Actor       ActorRuntime
	Eviction    EvictionRuntime
	Storage     StorageRuntime
	Alarms      AlarmRuntime
	Diagnostics DiagnosticsRuntime
	Cluster     ClusterRuntime
}

// LoadRuntime parses and validates all durable server feature flags and tuning
// environment variables grouped by subsystem.
func LoadRuntime() (Runtime, error) {
	return loadRuntime(os.Getenv)
}

func loadRuntime(getenv func(string) string) (Runtime, error) {
	actorCfg, err := loadActorRuntime(getenv)
	if err != nil {
		return Runtime{}, err
	}
	evictCfg, err := loadEvictionRuntime(getenv)
	if err != nil {
		return Runtime{}, err
	}
	storageCfg, err := loadStorageRuntime(getenv)
	if err != nil {
		return Runtime{}, err
	}
	alarmCfg, err := loadAlarmRuntime(getenv)
	if err != nil {
		return Runtime{}, err
	}
	diagCfg, err := loadDiagnosticsRuntime(getenv)
	if err != nil {
		return Runtime{}, err
	}
	clusterCfg, err := loadClusterRuntime(getenv)
	if err != nil {
		return Runtime{}, err
	}
	return Runtime{
		Actor:       actorCfg,
		Eviction:    evictCfg,
		Storage:     storageCfg,
		Alarms:      alarmCfg,
		Diagnostics: diagCfg,
		Cluster:     clusterCfg,
	}, nil
}

// ValidateWith checks cross-field invariants between Runtime and Config.
func (rt Runtime) ValidateWith(cfg Config) error {
	if rt.Actor.IdleEvictDelay > 0 && rt.Actor.IdleEvictDelay <= cfg.IdleDBCloseDelay {
		return fmt.Errorf("IDLE_EVICT_DELAY_S (%ds) must be greater than IDLE_DB_CLOSE_DELAY_S (%ds)",
			int(rt.Actor.IdleEvictDelay/time.Second), int(cfg.IdleDBCloseDelay/time.Second))
	}
	if rt.Actor.MaxPendingAge <= cfg.GroupCommitWindow {
		return fmt.Errorf("MAX_PENDING_AGE_S (%ds) must be greater than GROUP_COMMIT_WINDOW_MS (%dms)",
			int(rt.Actor.MaxPendingAge/time.Second), int(cfg.GroupCommitWindow/time.Millisecond))
	}
	return nil
}

// ParseBoolEnv parses a strict "0" / "1" boolean environment variable.
func ParseBoolEnv(name string, defaultVal bool) (bool, error) {
	return parseBool(name, os.Getenv(name), defaultVal)
}

func parseBool(name, raw string, defaultVal bool) (bool, error) {
	switch raw {
	case "":
		return defaultVal, nil
	case "0":
		return false, nil
	case "1":
		return true, nil
	default:
		return false, fmt.Errorf("%s must be 0 or 1", name)
	}
}

func parseIntRange(getenv func(string) string, name string, defaultVal, minVal, maxVal int) (int, error) {
	raw := getenv(name)
	if raw == "" {
		return defaultVal, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < minVal || (maxVal > 0 && n > maxVal) {
		if maxVal > 0 {
			return 0, fmt.Errorf("%s must be %d..%d", name, minVal, maxVal)
		}
		return 0, fmt.Errorf("%s must be >= %d", name, minVal)
	}
	return n, nil
}
