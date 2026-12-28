package durable

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/godotest"
)

// The zero tuning must write what the godo server writes by default, and every
// field must reach the publisher.
func TestOpenAppliesTuning(t *testing.T) {
	server := httptest.NewServer(godotest.NewBucket())
	defer server.Close()
	type tuning struct {
		inline            bool
		confirm           time.Duration
		ratio             float64
		minBytes          int64
		minObjects        int
		uploads, restores int
	}
	for _, tc := range []struct {
		name string
		cfg  Config
		want tuning
	}{
		{"zero", Config{}, tuning{true, 2 * time.Second, 1, 1 << 20, 32, 16, 4}},
		{"every field", Config{
			Format:     FormatConfig{DisableInline: true, IdleConfirmDelay: time.Second},
			Compaction: CompactionConfig{Ratio: 2, MinBytes: 3, MinObjects: 4},
			Limits:     ConcurrencyConfig{MaxUploads: 5, MaxRestores: 6},
		}, tuning{false, time.Second, 2, 3, 4, 5, 6}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.cfg.Store = S3Config{
				Endpoint: server.URL, Region: "us-east-1", Bucket: "test", Prefix: "format/v1/",
				AccessKeyID: "test", SecretAccessKey: "test",
			}
			p, err := Open(t.Context(), tc.cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			got := tuning{p.enableInline, p.idleConfirmDelay, p.ratio, p.minCompactBytes, p.minCompactObjects, cap(p.uploads), cap(p.restores)}
			if got != tc.want {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}
