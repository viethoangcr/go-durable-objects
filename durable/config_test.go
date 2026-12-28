package durable

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/godotest"
)

// A zero FormatConfig must write what the godo server writes by default.
func TestFormatDefaults(t *testing.T) {
	server := httptest.NewServer(godotest.NewBucket())
	defer server.Close()
	for _, tc := range []struct {
		name                    string
		format                  FormatConfig
		legacy, journal, inline bool
		confirm                 time.Duration
	}{
		{"zero", FormatConfig{}, false, true, true, 2 * time.Second},
		{"PITR", FormatConfig{EnablePITR: true}, false, true, true, 2 * time.Second},
		{"no inline", FormatConfig{DisableInline: true}, false, true, false, 2 * time.Second},
		{"legacy", FormatConfig{DisableJournal: true}, true, false, false, 0},
		{"legacy PITR", FormatConfig{EnablePITR: true, DisableJournal: true}, false, false, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := Open(t.Context(), Config{
				Store: S3Config{
					Endpoint: server.URL, Region: "us-east-1", Bucket: "test", Prefix: "format/v1/",
					AccessKeyID: "test", SecretAccessKey: "test",
				},
				Format: tc.format,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			if p.legacyWrites != tc.legacy || p.enableJournal != tc.journal || p.enableInline != tc.inline || p.idleConfirmDelay != tc.confirm {
				t.Fatalf("legacy=%v journal=%v inline=%v confirm=%v", p.legacyWrites, p.enableJournal, p.enableInline, p.idleConfirmDelay)
			}
		})
	}
}
