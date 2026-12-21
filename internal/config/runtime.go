package config

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/eviction"
)

// StoreOptions holds provider-specific endpoint and credential settings shared
// by both cmd/godo and cmd/doctl.
type StoreOptions struct {
	Scheme             string
	Bucket             string
	Prefix             string
	Endpoint           string
	Region             string
	Account            string
	AccessKeyID        string
	SecretAccessKey    string
	SessionToken       string
	BearerToken        string
	VirtualHostedStyle bool
}

// LoadStore resolves provider-specific endpoint and credential environment
// variables for bucket.
func LoadStore(bucket Bucket) StoreOptions {
	return loadStore(bucket, os.Getenv)
}

func loadStore(bucket Bucket, getenv func(string) string) StoreOptions {
	opts := StoreOptions{
		Scheme: bucket.Scheme,
		Bucket: bucket.Name,
		Prefix: bucket.Prefix,
	}
	switch bucket.Scheme {
	case "s3":
		opts.Endpoint = getenv("AWS_ENDPOINT_URL_S3")
		if opts.Endpoint == "" {
			opts.Endpoint = getenv("AWS_ENDPOINT_URL")
		}
		opts.Region = getenv("AWS_REGION")
		opts.AccessKeyID = getenv("AWS_ACCESS_KEY_ID")
		opts.SecretAccessKey = getenv("AWS_SECRET_ACCESS_KEY")
		opts.SessionToken = getenv("AWS_SESSION_TOKEN")
		vhost := getenv("AWS_VIRTUAL_HOSTED_STYLE_REQUEST")
		opts.VirtualHostedStyle = vhost == "true" || vhost == "1"
	case "az":
		opts.Endpoint = getenv("AZURE_STORAGE_SERVICE_ENDPOINT")
		opts.Account = getenv("AZURE_STORAGE_ACCOUNT")
		opts.SecretAccessKey = getenv("AZURE_STORAGE_KEY")
		opts.BearerToken = getenv("AZURE_STORAGE_TOKEN")
	default:
		opts.Endpoint = getenv("R2_ENDPOINT")
		opts.AccessKeyID = getenv("R2_ACCESS_KEY_ID")
		opts.SecretAccessKey = getenv("R2_SECRET_ACCESS_KEY")
	}
	return opts
}

// Runtime groups validated durable-server settings by subsystem so each area
// can evolve independently without bloating a single flat struct.
type Runtime struct {
	Actor       ActorRuntime
	Eviction    EvictionRuntime
	Storage     StorageRuntime
	Alarms      AlarmRuntime
	Diagnostics DiagnosticsRuntime
}

// ActorRuntime holds per-pod actor admission, read/write behavior, and disk
// reservation tuning.
type ActorRuntime struct {
	OpenFresh            bool
	LeaseBoundedReads    bool
	MaxActorsPerPod      int
	MaxDirtyActorsPerPod int
	MaxRequestsPerActor  int
	MaxStreamsPerPod     int
	DiskHighBytes        int64
	DiskLowBytes         int64
	IdleEvictDelay       time.Duration
	MaxTotalPendingBytes int
	MaxWait              time.Duration
	MaxPendingAge        time.Duration
	ActivationTimeout    time.Duration
	GrowthReserveBytes   int64
	RestoreReserveBytes  int64
	WriteBehindWindows   string
}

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
}

// StorageRuntime holds durable object-storage format, compaction, and
// retention flags.
type StorageRuntime struct {
	PITREnabled          bool
	JournalEnabled       bool
	JournalInline        bool
	JournalIdleConfirm   time.Duration
	CompactionMinBytes   int64
	CompactionMinObjects int
	CompactionShareCAS   bool
	MaxConcurrentUploads int
}

// AlarmRuntime holds alarm execution, sharding, and repair settings.
type AlarmRuntime struct {
	Enabled        bool
	Shards         int
	RepairInterval time.Duration
}

// DiagnosticsRuntime holds runtime profiling and observability toggles.
type DiagnosticsRuntime struct {
	PprofEnabled bool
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

// DurableOnlyEnvVars lists environment variables that must be rejected in
// volatile -local mode.
var DurableOnlyEnvVars = []string{
	"WRITE_BEHIND_WINDOWS",
	"JOURNAL_ENABLED",
	"JOURNAL_INLINE",
	"JOURNAL_IDLE_CONFIRM_MS",
	"COMPACTION_MIN_KIB",
	"COMPACTION_MIN_OBJECTS",
	"COMPACTION_SHARE_CAS",
	"MAX_CONCURRENT_UPLOADS",
	"OPEN_FRESH",
	"LEASE_BOUNDED_READS",
	"ALARM_SHARDS",
	"ALARM_REPAIR_INTERVAL_S",
	"MAX_DIRTY_ACTORS_PER_POD",
	"PITR_ENABLED",
	"ALARMS_ENABLED",
	"BUCKET_URL",
	"EVICTION_POLICY",
	"EVICTION_MEM_LOW_PCT",
	"EVICTION_MEM_HIGH_PCT",
	"EVICTION_FD_LOW_PCT",
	"EVICTION_FD_HIGH_PCT",
	"EVICTION_DISK_LOW_PCT",
	"EVICTION_DISK_HIGH_PCT",
	"EVICTION_SAMPLE_K",
	"EVICTION_MAX_CONCURRENT_RESTORES",
}

// RejectDurableEnvInLocal rejects any durable-only environment variable when
// running in -local volatile mode.
func RejectDurableEnvInLocal() error {
	return rejectDurableEnv(os.Getenv)
}

func rejectDurableEnv(getenv func(string) string) error {
	for _, name := range DurableOnlyEnvVars {
		if getenv(name) != "" {
			return fmt.Errorf("%s cannot be used with -local", name)
		}
	}
	return nil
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
	return Runtime{
		Actor:       actorCfg,
		Eviction:    evictCfg,
		Storage:     storageCfg,
		Alarms:      alarmCfg,
		Diagnostics: diagCfg,
	}, nil
}

func loadActorRuntime(getenv func(string) string) (ActorRuntime, error) {
	var a ActorRuntime
	var err error
	if a.OpenFresh, err = parseBool("OPEN_FRESH", getenv("OPEN_FRESH"), true); err != nil {
		return ActorRuntime{}, err
	}
	if a.LeaseBoundedReads, err = parseBool("LEASE_BOUNDED_READS", getenv("LEASE_BOUNDED_READS"), true); err != nil {
		return ActorRuntime{}, err
	}
	if a.MaxDirtyActorsPerPod, err = parseIntRange(getenv, "MAX_DIRTY_ACTORS_PER_POD", 0, 1, 0); err != nil {
		return ActorRuntime{}, err
	}
	if a.MaxActorsPerPod, err = parseIntRange(getenv, "MAX_ACTORS_PER_POD", 4096, 256, 100000); err != nil {
		return ActorRuntime{}, err
	}
	if a.MaxRequestsPerActor, err = parseIntRange(getenv, "MAX_REQUESTS_PER_ACTOR", 512, 16, 4096); err != nil {
		return ActorRuntime{}, err
	}
	if a.MaxStreamsPerPod, err = parseIntRange(getenv, "MAX_STREAMS_PER_POD", 1024, 16, 100000); err != nil {
		return ActorRuntime{}, err
	}
	diskHighMiB, err := parseIntRange(getenv, "DISK_HIGH_MIB", 0, 2080, 1048576)
	if err != nil {
		return ActorRuntime{}, err
	}
	diskLowMiB, err := parseIntRange(getenv, "DISK_LOW_MIB", 0, 1, 1048575)
	if err != nil {
		return ActorRuntime{}, err
	}
	effectiveHighMiB := diskHighMiB
	if effectiveHighMiB == 0 {
		effectiveHighMiB = 7 << 10 // 7168 MiB (actor.Options default)
	}
	if diskLowMiB > 0 && diskLowMiB >= effectiveHighMiB {
		return ActorRuntime{}, fmt.Errorf("DISK_LOW_MIB (%d) must be less than DISK_HIGH_MIB (%d)", diskLowMiB, effectiveHighMiB)
	}
	a.DiskHighBytes = int64(diskHighMiB) << 20
	a.DiskLowBytes = int64(diskLowMiB) << 20
	idleEvictSec, err := parseIntRange(getenv, "IDLE_EVICT_DELAY_S", 0, 10, 86400)
	if err != nil {
		return ActorRuntime{}, err
	}
	a.IdleEvictDelay = time.Duration(idleEvictSec) * time.Second
	maxTotalPendingMiB, err := parseIntRange(getenv, "MAX_TOTAL_PENDING_MIB", 128, 8, 4096)
	if err != nil {
		return ActorRuntime{}, err
	}
	a.MaxTotalPendingBytes = maxTotalPendingMiB << 20
	maxWaitMS, err := parseIntRange(getenv, "MAX_WAIT_MS", 5000, 100, 60000)
	if err != nil {
		return ActorRuntime{}, err
	}
	a.MaxWait = time.Duration(maxWaitMS) * time.Millisecond
	maxPendingAgeSec, err := parseIntRange(getenv, "MAX_PENDING_AGE_S", 30, 1, 300)
	if err != nil {
		return ActorRuntime{}, err
	}
	a.MaxPendingAge = time.Duration(maxPendingAgeSec) * time.Second
	activationTimeoutSec, err := parseIntRange(getenv, "ACTIVATION_TIMEOUT_S", 21600, 5, 21600)
	if err != nil {
		return ActorRuntime{}, err
	}
	a.ActivationTimeout = time.Duration(activationTimeoutSec) * time.Second
	growthMiB, err := parseIntRange(getenv, "ACTOR_GROWTH_RESERVE_MIB", 32, 2, 32)
	if err != nil {
		return ActorRuntime{}, err
	}
	a.GrowthReserveBytes = int64(growthMiB) << 20
	restoreMiB, err := parseIntRange(getenv, "ACTOR_RESTORE_RESERVE_MIB", 0, 4, 1024)
	if err != nil {
		return ActorRuntime{}, err
	}
	a.RestoreReserveBytes = int64(restoreMiB) << 20
	a.WriteBehindWindows = getenv("WRITE_BEHIND_WINDOWS")
	return a, nil
}

func loadEvictionRuntime(getenv func(string) string) (EvictionRuntime, error) {
	d := eviction.DefaultConfig()
	e := EvictionRuntime{Policy: getenv("EVICTION_POLICY")}
	if e.Policy == "" {
		e.Policy = eviction.PolicyAdaptive
	} else if !eviction.ValidPolicy(e.Policy) {
		return EvictionRuntime{}, fmt.Errorf("EVICTION_POLICY must be one of static|adaptive|sieve|s3fifo|wtinylfu|hyperbolic|gdsf|cost_s3fifo|cost_wtinylfu")
	}
	var err error
	if e.Mem, err = parsePctBand(getenv, "EVICTION_MEM_LOW_PCT", d.MemLowPct, "EVICTION_MEM_HIGH_PCT", d.MemHighPct); err != nil {
		return EvictionRuntime{}, err
	}
	if e.FD, err = parsePctBand(getenv, "EVICTION_FD_LOW_PCT", d.FDLowPct, "EVICTION_FD_HIGH_PCT", d.FDHighPct); err != nil {
		return EvictionRuntime{}, err
	}
	if e.Disk, err = parsePctBand(getenv, "EVICTION_DISK_LOW_PCT", d.DiskLowPct, "EVICTION_DISK_HIGH_PCT", d.DiskHighPct); err != nil {
		return EvictionRuntime{}, err
	}
	if e.SampleK, err = parseIntRange(getenv, "EVICTION_SAMPLE_K", d.SampleK, 1, 128); err != nil {
		return EvictionRuntime{}, err
	}
	if e.MaxConcurrentRestores, err = parseIntRange(getenv, "EVICTION_MAX_CONCURRENT_RESTORES", 0, 1, 1024); err != nil {
		return EvictionRuntime{}, err
	}
	return e, nil
}

func loadStorageRuntime(getenv func(string) string) (StorageRuntime, error) {
	var s StorageRuntime
	var err error
	if s.PITREnabled, err = parseBool("PITR_ENABLED", getenv("PITR_ENABLED"), false); err != nil {
		return StorageRuntime{}, err
	}
	if s.JournalEnabled, err = parseBool("JOURNAL_ENABLED", getenv("JOURNAL_ENABLED"), true); err != nil {
		return StorageRuntime{}, err
	}
	if s.JournalInline, err = parseBool("JOURNAL_INLINE", getenv("JOURNAL_INLINE"), s.JournalEnabled); err != nil {
		return StorageRuntime{}, err
	}
	idleConfirmMS, err := parseIntRange(getenv, "JOURNAL_IDLE_CONFIRM_MS", 0, 100, 60000)
	if err != nil {
		return StorageRuntime{}, err
	}
	s.JournalIdleConfirm = time.Duration(idleConfirmMS) * time.Millisecond
	compactMinKiB, err := parseIntRange(getenv, "COMPACTION_MIN_KIB", 0, 16, 1048576)
	if err != nil {
		return StorageRuntime{}, err
	}
	s.CompactionMinBytes = int64(compactMinKiB) << 10
	if s.CompactionMinObjects, err = parseIntRange(getenv, "COMPACTION_MIN_OBJECTS", 0, 1, 10000); err != nil {
		return StorageRuntime{}, err
	}
	if s.CompactionShareCAS, err = parseBool("COMPACTION_SHARE_CAS", getenv("COMPACTION_SHARE_CAS"), false); err != nil {
		return StorageRuntime{}, err
	}
	if s.MaxConcurrentUploads, err = parseIntRange(getenv, "MAX_CONCURRENT_UPLOADS", 64, 1, 512); err != nil {
		return StorageRuntime{}, err
	}
	return s, nil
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

func loadAlarmRuntime(getenv func(string) string) (AlarmRuntime, error) {
	var a AlarmRuntime
	var err error
	if a.Enabled, err = parseBool("ALARMS_ENABLED", getenv("ALARMS_ENABLED"), false); err != nil {
		return AlarmRuntime{}, err
	}
	if a.Shards, err = parseIntRange(getenv, "ALARM_SHARDS", 16, 1, 16); err != nil {
		return AlarmRuntime{}, err
	}
	repairSec, err := parseIntRange(getenv, "ALARM_REPAIR_INTERVAL_S", 3600, 1, 0)
	if err != nil {
		return AlarmRuntime{}, err
	}
	a.RepairInterval = time.Duration(repairSec) * time.Second
	return a, nil
}

func loadDiagnosticsRuntime(getenv func(string) string) (DiagnosticsRuntime, error) {
	pprofEnabled, err := parseBool("PPROF_ENABLED", getenv("PPROF_ENABLED"), false)
	if err != nil {
		return DiagnosticsRuntime{}, err
	}
	return DiagnosticsRuntime{PprofEnabled: pprofEnabled}, nil
}

func parsePctBand(getenv func(string) string, lowKey string, defaultLow int, highKey string, defaultHigh int) (PctBand, error) {
	low, err := parseIntRange(getenv, lowKey, defaultLow, 1, 98)
	if err != nil {
		return PctBand{}, err
	}
	high, err := parseIntRange(getenv, highKey, defaultHigh, 2, 99)
	if err != nil {
		return PctBand{}, err
	}
	if low >= high {
		return PctBand{}, fmt.Errorf("%s (%d) must be less than %s (%d)", lowKey, low, highKey, high)
	}
	return PctBand{Low: low, High: high}, nil
}
