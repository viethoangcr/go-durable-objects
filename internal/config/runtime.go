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

// Runtime holds validated durable-server feature flags and pod capacity knobs.
type Runtime struct {
	OpenFresh                     bool
	LeaseBoundedReads             bool
	AlarmsEnabled                 bool
	PITREnabled                   bool
	JournalEnabled                bool
	JournalInline                 bool
	PprofEnabled                  bool
	AlarmShards                   int
	AlarmRepairInterval           time.Duration
	MaxDirtyActorsPerPod          int
	MaxActorsPerPod               int
	ActorGrowthReserveBytes       int64
	ActorRestoreReserveBytes      int64
	WriteBehindWindows            string
	EvictionPolicy                string
	EvictionMemLowPct             int
	EvictionMemHighPct            int
	EvictionFDLowPct              int
	EvictionFDHighPct             int
	EvictionDiskLowPct            int
	EvictionDiskHighPct           int
	EvictionSampleK               int
	EvictionMaxConcurrentRestores int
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

// DurableOnlyEnvVars lists environment variables that must be rejected in
// volatile -local mode.
var DurableOnlyEnvVars = []string{
	"WRITE_BEHIND_WINDOWS",
	"JOURNAL_ENABLED",
	"JOURNAL_INLINE",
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
// environment variables.
func LoadRuntime() (Runtime, error) {
	return loadRuntime(os.Getenv)
}

func loadRuntime(getenv func(string) string) (Runtime, error) {
	var r Runtime
	var err error
	if r.OpenFresh, err = parseBool("OPEN_FRESH", getenv("OPEN_FRESH"), false); err != nil {
		return Runtime{}, err
	}
	if r.LeaseBoundedReads, err = parseBool("LEASE_BOUNDED_READS", getenv("LEASE_BOUNDED_READS"), false); err != nil {
		return Runtime{}, err
	}
	if r.AlarmsEnabled, err = parseBool("ALARMS_ENABLED", getenv("ALARMS_ENABLED"), false); err != nil {
		return Runtime{}, err
	}
	if r.PITREnabled, err = parseBool("PITR_ENABLED", getenv("PITR_ENABLED"), false); err != nil {
		return Runtime{}, err
	}
	if r.JournalEnabled, err = parseBool("JOURNAL_ENABLED", getenv("JOURNAL_ENABLED"), false); err != nil {
		return Runtime{}, err
	}
	if r.JournalInline, err = parseBool("JOURNAL_INLINE", getenv("JOURNAL_INLINE"), r.JournalEnabled); err != nil {
		return Runtime{}, err
	}
	if r.PprofEnabled, err = parseBool("PPROF_ENABLED", getenv("PPROF_ENABLED"), false); err != nil {
		return Runtime{}, err
	}
	if raw := getenv("MAX_DIRTY_ACTORS_PER_POD"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			return Runtime{}, fmt.Errorf("MAX_DIRTY_ACTORS_PER_POD must be a positive integer")
		}
		r.MaxDirtyActorsPerPod = n
	}
	if raw := getenv("MAX_ACTORS_PER_POD"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 256 || n > 100000 {
			return Runtime{}, fmt.Errorf("MAX_ACTORS_PER_POD must be 256..100000")
		}
		r.MaxActorsPerPod = n
	}
	if raw := getenv("ACTOR_GROWTH_RESERVE_MIB"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 2 || n > 32 {
			return Runtime{}, fmt.Errorf("ACTOR_GROWTH_RESERVE_MIB must be 2..32")
		}
		r.ActorGrowthReserveBytes = int64(n) << 20
	}
	if raw := getenv("ACTOR_RESTORE_RESERVE_MIB"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 4 || n > 1024 {
			return Runtime{}, fmt.Errorf("ACTOR_RESTORE_RESERVE_MIB must be 4..1024")
		}
		r.ActorRestoreReserveBytes = int64(n) << 20
	}
	r.AlarmShards = 16
	if raw := getenv("ALARM_SHARDS"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 16 {
			return Runtime{}, fmt.Errorf("ALARM_SHARDS must be an integer in [1, 16]")
		}
		r.AlarmShards = n
	}
	r.AlarmRepairInterval = time.Minute
	if raw := getenv("ALARM_REPAIR_INTERVAL_S"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			return Runtime{}, fmt.Errorf("ALARM_REPAIR_INTERVAL_S must be a positive integer")
		}
		r.AlarmRepairInterval = time.Duration(n) * time.Second
	}
	r.WriteBehindWindows = getenv("WRITE_BEHIND_WINDOWS")
	r.EvictionPolicy = getenv("EVICTION_POLICY")
	if r.EvictionPolicy == "" {
		r.EvictionPolicy = eviction.PolicyStatic
	} else if !eviction.ValidPolicy(r.EvictionPolicy) {
		return Runtime{}, fmt.Errorf("EVICTION_POLICY must be one of static|adaptive|sieve|s3fifo|wtinylfu|hyperbolic|gdsf|cost_s3fifo|cost_wtinylfu")
	}
	if r.EvictionMemLowPct, r.EvictionMemHighPct, err = parsePctBand(getenv, "EVICTION_MEM_LOW_PCT", 55, "EVICTION_MEM_HIGH_PCT", 85); err != nil {
		return Runtime{}, err
	}
	if r.EvictionFDLowPct, r.EvictionFDHighPct, err = parsePctBand(getenv, "EVICTION_FD_LOW_PCT", 50, "EVICTION_FD_HIGH_PCT", 85); err != nil {
		return Runtime{}, err
	}
	if r.EvictionDiskLowPct, r.EvictionDiskHighPct, err = parsePctBand(getenv, "EVICTION_DISK_LOW_PCT", 60, "EVICTION_DISK_HIGH_PCT", 85); err != nil {
		return Runtime{}, err
	}
	r.EvictionSampleK = 8
	if raw := getenv("EVICTION_SAMPLE_K"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 128 {
			return Runtime{}, fmt.Errorf("EVICTION_SAMPLE_K must be 1..128")
		}
		r.EvictionSampleK = n
	}
	if raw := getenv("EVICTION_MAX_CONCURRENT_RESTORES"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 1024 {
			return Runtime{}, fmt.Errorf("EVICTION_MAX_CONCURRENT_RESTORES must be 1..1024")
		}
		r.EvictionMaxConcurrentRestores = n
	}
	return r, nil
}

func parsePctBand(getenv func(string) string, lowKey string, defaultLow int, highKey string, defaultHigh int) (int, int, error) {
	low, high := defaultLow, defaultHigh
	if raw := getenv(lowKey); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 98 {
			return 0, 0, fmt.Errorf("%s must be 1..98", lowKey)
		}
		low = n
	}
	if raw := getenv(highKey); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 2 || n > 99 {
			return 0, 0, fmt.Errorf("%s must be 2..99", highKey)
		}
		high = n
	}
	if low >= high {
		return 0, 0, fmt.Errorf("%s (%d) must be less than %s (%d)", lowKey, low, highKey, high)
	}
	return low, high, nil
}
