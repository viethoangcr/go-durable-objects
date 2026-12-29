package actor

import (
	"bytes"
	"context"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Operators learn which actor is large from the log, and how many from the
// gauges. Neither repeats for an actor that only reloads.
func TestLargeDatabaseIsReported(t *testing.T) {
	defs := Registry{"test": {
		Migrations: []string{"CREATE TABLE t(x)"},
		Methods: map[string]Method{
			"grow": {Handle: func(ctx context.Context, turn *Turn, _ *Request) (*Response, error) {
				_, err := turn.SQL.ExecContext(ctx, "INSERT INTO t VALUES(zeroblob(3<<20))")
				return nil, err
			}},
			"read": {ReadOnly: true, Handle: func(context.Context, *Turn, *Request) (*Response, error) {
				return nil, nil
			}},
		},
	}}
	var log bytes.Buffer
	metrics := prometheus.NewRegistry()
	m := manager(t, defs, NewVolatile(16<<20), Options{
		Cache: CacheOptions{IdleDBClose: 20 * time.Millisecond, IdleEvict: time.Hour},
		Observability: ObservabilityOptions{
			Logger:            slog.New(slog.NewTextHandler(&log, nil)),
			MetricsRegisterer: metrics,
		},
	})
	// grow writes n more blobs of 3 MiB.
	total := 0
	grow := func(n int) {
		t.Helper()
		for range n {
			total++
			if _, err := m.Invoke(t.Context(), request("grow", strconv.Itoa(total))); err != nil {
				t.Fatal(err)
			}
		}
	}
	gauge := func(name string) float64 {
		t.Helper()
		families, err := metrics.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range families {
			if f.GetName() == name {
				return f.GetMetric()[0].GetGauge().GetValue()
			}
		}
		t.Fatalf("no metric %s", name)
		return 0
	}

	wait := func(what string, done func() bool) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); !done(); time.Sleep(5 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("no %s: %v large, largest %v", what, gauge("godo_large_databases"), gauge("godo_largest_database_bytes"))
			}
		}
	}

	grow(5) // 15 MiB
	// Evict refuses while the idle database closes.
	wait("eviction", func() bool { return m.Evict(Key{"test", "one"}) })
	wait("empty gauges", func() bool { return gauge("godo_large_databases") == 0 })
	if _, err := m.Invoke(t.Context(), request("read", "")); err != nil {
		t.Fatal(err)
	}
	wait("restored size", func() bool {
		return gauge("godo_large_databases") == 1 && gauge("godo_largest_database_bytes") >= 15<<20
	})
	grow(3) // 24 MiB
	m.Close()

	lines := strings.Split(strings.TrimSpace(log.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("logged %d times, want at 10 and 20 MiB:\n%s", len(lines), log.String())
	}
	for _, line := range lines {
		if !strings.Contains(line, "namespace=test actor=one bytes=") {
			t.Error(line)
		}
	}
}
