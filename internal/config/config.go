// Package config validates the operator settings from RFC §10.2.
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

type Config struct {
	Bucket            Bucket
	LeaseTTL          time.Duration
	GroupCommitWindow time.Duration
	IdleDBCloseDelay  time.Duration
	MaxOpenDBsPerPod  int
	CompactionRatio   float64
}

type Bucket struct {
	Scheme string // r2, s3 or az. Credentials and endpoints are adapter concerns.
	Name   string
	Prefix string // Store root, including the v1/ layout version and trailing slash.
}

func Load() (Config, error) {
	return load(os.LookupEnv)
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
		name                   string
		target                 *int
		fallback, lower, upper int
	}{
		{"LEASE_TTL_S", &ttl, 20, 15, 60},
		{"GROUP_COMMIT_WINDOW_MS", &window, 10, 0, 20},
		{"IDLE_DB_CLOSE_DELAY_S", &idle, 15, 5, 300},
		{"MAX_OPEN_DBS_PER_POD", &c.MaxOpenDBsPerPod, 1000, 500, 10000},
	} {
		v := setting.fallback
		if raw, ok := lookup(setting.name); ok {
			v, err = strconv.Atoi(raw)
			if err != nil || v < setting.lower || v > setting.upper {
				return Config{}, fmt.Errorf("%s must be an integer in [%d, %d]", setting.name, setting.lower, setting.upper)
			}
		}
		*setting.target = v
	}
	c.LeaseTTL = time.Duration(ttl) * time.Second
	c.GroupCommitWindow = time.Duration(window) * time.Millisecond
	c.IdleDBCloseDelay = time.Duration(idle) * time.Second
	if raw, ok := lookup("COMPACTION_RATIO"); ok {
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
