package durable

import (
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/godotest"
)

type tuning struct {
	inline            bool
	confirm           time.Duration
	ratio             float64
	minBytes          int64
	minObjects        int
	shards            int
	repair            time.Duration
	uploads, restores int
	window            time.Duration
}

// openTuning returns what cfg set in a publisher that Open started.
func openTuning(t *testing.T, cfg Config) tuning {
	t.Helper()
	server := httptest.NewServer(godotest.NewBucket())
	defer server.Close()
	cfg.Store = S3Config{
		Endpoint: server.URL, Region: "us-east-1", Bucket: "test", Prefix: "format/v1/",
		AccessKeyID: "test", SecretAccessKey: "test",
	}
	p, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	return tuning{
		p.enableInline, p.idleConfirmDelay, p.ratio, p.minCompactBytes, p.minCompactObjects,
		p.alarmShards, p.alarmRepairInterval, cap(p.uploads), cap(p.restores), p.window,
	}
}

// The zero tuning must write what the godo server writes by default, and every
// field must reach the publisher.
func TestOpenAppliesTuning(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  Config
		want tuning
	}{
		{"zero", Config{}, tuning{true, 2 * time.Second, 1, 1 << 20, 32, 16, 24 * time.Hour, 64, 32, 0}},
		{"every field", Config{
			Format:     FormatConfig{DisableInline: true, IdleConfirmDelay: time.Second},
			Compaction: CompactionConfig{Ratio: 2, MinBytes: 3, MinObjects: 4},
			Alarms:     AlarmConfig{Shards: 7, RepairInterval: 8 * time.Second},
			Limits:     ConcurrencyConfig{MaxUploads: 5, MaxRestores: 6},
			Retention:  RetentionConfig{PITRDays: 7},
		}, tuning{false, time.Second, 2, 3, 4, 7, 8 * time.Second, 5, 6, retention}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := openTuning(t, tc.cfg); got != tc.want {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
	// Set each field alone, so that a new one fails here until it is applied
	// and added to tuning.
	defaults := openTuning(t, Config{})
	for _, group := range reflect.VisibleFields(reflect.TypeFor[Config]()) {
		switch group.Name {
		case "Store", "Peer", "LeaseTTL", "Observability":
			continue // not tuning
		}
		for _, field := range reflect.VisibleFields(group.Type) {
			t.Run(group.Name+"."+field.Name, func(t *testing.T) {
				var cfg Config
				v := reflect.ValueOf(&cfg).Elem().FieldByIndex(group.Index).FieldByIndex(field.Index)
				if v.Kind() == reflect.Bool {
					v.SetBool(true)
				} else {
					v.Set(reflect.ValueOf(3).Convert(v.Type())) // valid, and no default
				}
				if openTuning(t, cfg) == defaults {
					t.Fatal("Open ignores this field")
				}
			})
		}
	}
}
