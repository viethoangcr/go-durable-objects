// Package config validates the operator settings read from the environment.
package config

import (
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

// Config holds the core settings.
type Config struct {
	Bucket            Bucket
	LeaseTTL          time.Duration
	GroupCommitWindow time.Duration
	IdleDBCloseDelay  time.Duration
	MaxOpenDBsPerPod  int
	CompactionRatio   float64
}

// Bucket is a parsed BUCKET_URL.
type Bucket struct {
	Scheme string // r2, s3 or az. Credentials and endpoints are adapter concerns.
	Name   string
	Prefix string // Store root, including the v1/ layout version and trailing slash.
}

// Load reads and validates the core settings from the environment.
func Load() (Config, error) {
	return load(os.LookupEnv)
}

var (
	coreLeaseTTL = intSpec{
		name: "LEASE_TTL_S", def: 20, min: 15, max: 60, durableOnly: true,
		meaning: "Node lease duration in seconds. Must match across every pod in a cluster.",
		tuning:  "Lower (15s) speeds failover; raise (30-60s) if object-store latency spikes cause false fencing.",
	}
	coreGroupCommitWindow = intSpec{
		name: "GROUP_COMMIT_WINDOW_MS", def: 10, min: 0, max: 20,
		meaning: "Coalescing window to batch concurrent writes into one manifest CAS PUT.",
		tuning:  "Use 0 for lowest single-writer latency; 10 for mixed SaaS; 15-20 for write-heavy durable or higher-RTT stores. Must be < MAX_PENDING_AGE_S.",
	}
	coreIdleDBClose = intSpec{
		name: "IDLE_DB_CLOSE_DELAY_S", def: 15, min: 5, max: 300,
		meaning: "Idle delay before closing an open SQLite handle in static eviction mode.",
		tuning:  "Applies only to EVICTION_POLICY=static. Must be < IDLE_EVICT_DELAY_S when set explicitly.",
	}
	coreMaxOpenDBs = intSpec{
		name: "MAX_OPEN_DBS_PER_POD", def: 1000, min: 500, max: 10000,
		meaning: "Maximum simultaneously open SQLite DB handles per pod (~5.4 FDs per writer).",
		tuning:  "Keep comfortably below (ulimit -n) / 6 to preserve sockets for HTTP, gRPC, and object-store traffic.",
	}
	coreCompactionRatio = SettingDoc{
		Name: "COMPACTION_RATIO", Default: "1", Range: "1..4", DurableOnly: true,
		Meaning: "Trigger background snapshot compaction when tail bytes reach ratio x snapshot size.",
		Tuning:  "Keep 1 for shortest cold-restore GET chains; raise to 2-4 to trade slower cold restores for fewer compaction PUTs.",
	}
)

func coreSettingDocs() []SettingDoc {
	return docsFor("Core", coreLeaseTTL, coreGroupCommitWindow, coreIdleDBClose, coreMaxOpenDBs, coreCompactionRatio)
}

func load(lookup func(string) (string, bool)) (Config, error) {
	raw, _ := lookup("BUCKET_URL")
	bucket, err := parseBucket(raw)
	if err != nil {
		return Config{}, err
	}
	c := Config{Bucket: bucket, CompactionRatio: 1}
	var ttl, window, idle int
	for _, setting := range []struct {
		spec   intSpec
		target *int
	}{
		{coreLeaseTTL, &ttl},
		{coreGroupCommitWindow, &window},
		{coreIdleDBClose, &idle},
		{coreMaxOpenDBs, &c.MaxOpenDBsPerPod},
	} {
		v := setting.spec.def
		if raw, ok := lookup(setting.spec.name); ok {
			v, err = strconv.Atoi(raw)
			if err != nil || v < setting.spec.min || v > setting.spec.max {
				return Config{}, fmt.Errorf("%s must be an integer in [%d, %d]", setting.spec.name, setting.spec.min, setting.spec.max)
			}
		}
		*setting.target = v
	}
	c.LeaseTTL = time.Duration(ttl) * time.Second
	c.GroupCommitWindow = time.Duration(window) * time.Millisecond
	c.IdleDBCloseDelay = time.Duration(idle) * time.Second
	if raw, ok := lookup(coreCompactionRatio.Name); ok {
		c.CompactionRatio, err = strconv.ParseFloat(raw, 64)
		if err != nil || !(c.CompactionRatio >= 1 && c.CompactionRatio <= 4) {
			return Config{}, fmt.Errorf("COMPACTION_RATIO must be in [1, 4]")
		}
	}
	return c, nil
}

var bucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)

func parseBucket(raw string) (Bucket, error) {
	invalid := errors.New("BUCKET_URL must be r2://bucket[/prefix], s3://bucket[/prefix] or az://container[/prefix]")
	u, err := url.Parse(raw)
	if err != nil || u.User != nil ||
		!bucketName.MatchString(u.Host) || strings.Contains(u.Host, "..") || strings.ContainsAny(raw, "?#%\\") {
		return Bucket{}, invalid
	}
	switch u.Scheme {
	case "r2", "az":
		if strings.Contains(u.Host, ".") || (u.Scheme == "az" && strings.Contains(u.Host, "--")) {
			return Bucket{}, invalid
		}
	case "s3":
	default:
		return Bucket{}, invalid
	}
	// Reject ambiguous paths rather than normalizing them into another tenant's prefix.
	prefix := strings.TrimPrefix(u.Path, "/")
	if prefix != "" {
		prefix = strings.TrimSuffix(prefix, "/")
		if prefix == "." || !fs.ValidPath(prefix) {
			return Bucket{}, invalid
		}
		prefix += "/"
	}
	prefix += "v1/"
	if _, err := store.NewActorKey(prefix, "x", "x"); err != nil {
		return Bucket{}, errors.New("BUCKET_URL prefix leaves no space for actor keys")
	}
	return Bucket{Scheme: u.Scheme, Name: u.Host, Prefix: prefix}, nil
}
