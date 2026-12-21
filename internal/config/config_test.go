package config

import (
	"strings"
	"testing"
	"time"
)

func fromEnv(env map[string]string) (Config, error) {
	return load(func(key string) (string, bool) {
		value, ok := env[key]
		return value, ok
	})
}

func TestSettings(t *testing.T) {
	got, err := fromEnv(map[string]string{"BUCKET_URL": "r2://actors-prod/cluster"})
	want := Config{Bucket{"r2", "actors-prod", "cluster/v1/"}, 20 * time.Second, 10 * time.Millisecond, 15 * time.Second, 1000, 1}
	if err != nil || got != want {
		t.Fatalf("defaults: %+v, %v", got, err)
	}
	got, err = fromEnv(map[string]string{"BUCKET_URL": "s3://actors"})
	if err != nil || got.Bucket != (Bucket{"s3", "actors", "v1/"}) {
		t.Fatalf("S3-compatible root: %+v, %v", got.Bucket, err)
	}
	got, err = fromEnv(map[string]string{
		"BUCKET_URL": "az://actors/a/b/", "LEASE_TTL_S": "15", "GROUP_COMMIT_WINDOW_MS": "0",
		"IDLE_DB_CLOSE_DELAY_S": "300", "MAX_OPEN_DBS_PER_POD": "2500", "COMPACTION_RATIO": "2.5",
	})
	want = Config{Bucket{"az", "actors", "a/b/v1/"}, 15 * time.Second, 0, 300 * time.Second, 2500, 2.5}
	if err != nil || got != want {
		t.Fatalf("legacy overrides: %+v, %v", got, err)
	}
	got, err = fromEnv(map[string]string{
		"BUCKET_URL": "az://actors/a/b/", "LEASE_TTL_S": "15", "GROUP_COMMIT_WINDOW_MS": "20",
		"IDLE_DB_CLOSE_DELAY_S": "300", "MAX_OPEN_DBS_PER_POD": "500", "COMPACTION_RATIO": "2.5",
	})
	want = Config{Bucket{"az", "actors", "a/b/v1/"}, 15 * time.Second, 20 * time.Millisecond, 300 * time.Second, 500, 2.5}
	if err != nil || got != want {
		t.Fatalf("overrides: %+v, %v", got, err)
	}
}

func TestRejectInvalidSettings(t *testing.T) {
	for name, values := range map[string][]string{
		"BUCKET_URL": {
			"", "file://bucket", "az:///x", "s3://user:pw@host", "s3://host:80", "s3://..",
			"s3://host/?query", "s3://host#frag", "s3://host/../b", "s3://host//b", "az://host/b%2Fc",
			"az://bad.name", "az://bad--name", "s3://host/.", "s3://host/./data",
			"r2://bad.name", "r2://actors/../../other", "r2://user:pw@actors",
			"r2://actors/" + strings.Repeat("é", 450),
		},
		"LEASE_TTL_S":            {"", "14", "61", "20s"},
		"GROUP_COMMIT_WINDOW_MS": {"-1", "21", "1.5"},
		"IDLE_DB_CLOSE_DELAY_S":  {"4", "301"},
		"MAX_OPEN_DBS_PER_POD":   {"499", "10001"},
		"COMPACTION_RATIO":       {"0.9", "4.01", "NaN", "Inf", "bad"},
	} {
		for _, value := range values {
			env := map[string]string{"BUCKET_URL": "s3://actors"}
			env[name] = value
			if _, err := fromEnv(env); err == nil || !strings.Contains(err.Error(), name) {
				t.Errorf("%s=%q: got %v", name, value, err)
			}
		}
	}
}
