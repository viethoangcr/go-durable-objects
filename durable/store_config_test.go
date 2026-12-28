package durable

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
)

func TestTypedNilStoreIsRejected(t *testing.T) {
	for name, st := range map[string]StoreConfig{
		"r2":    (*R2Config)(nil),
		"s3":    (*S3Config)(nil),
		"azure": (*AzureBlobConfig)(nil),
	} {
		t.Run(name, func(t *testing.T) {
			cfg := Config{Store: st}
			if err := cfg.Validate(); !errors.Is(err, errStoreRequired) {
				t.Errorf("Validate = %v", err)
			}
			if _, err := Open(t.Context(), cfg); !errors.Is(err, errStoreRequired) {
				t.Errorf("Open = %v", err)
			}
			if _, err := Export(t.Context(), cfg, actor.Key{}, Point{}, ""); !errors.Is(err, errStoreRequired) {
				t.Errorf("Export = %v", err)
			}
		})
	}
}

func TestConfigIsZero(t *testing.T) {
	if !(Config{}).IsZero() {
		t.Error("empty config is not zero")
	}
	for _, cfg := range []Config{
		{Store: R2Config{}},
		{Store: (*R2Config)(nil)},
		{LeaseTTL: time.Second},
		{Limits: ConcurrencyConfig{MaxUploads: 1}},
	} {
		if cfg.IsZero() {
			t.Errorf("%#v is zero", cfg)
		}
	}
}

// Both clients of a publisher use one cache, which never calls the hook concurrently.
func TestAzureClientsShareToken(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer t" {
			t.Errorf("Authorization = %q", r.Header.Get("Authorization"))
		}
		w.Header().Set("ETag", "0x1")
	}))
	defer srv.Close()
	calls := 0
	cfg := AzureBlobConfig{Endpoint: srv.URL, Container: "c", Token: func(context.Context) (string, time.Time, error) {
		calls++
		return "t", time.Now().Add(time.Hour), nil
	}}
	data, control, err := cfg.openStores()
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []store.Store{data, control} {
		if _, _, err := s.Get(t.Context(), "k"); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 1 {
		t.Fatalf("%d hook calls, want 1", calls)
	}

	// Never guess which of two credentials to send.
	for _, set := range []func(*AzureBlobConfig){
		func(c *AzureBlobConfig) { c.BearerToken = "t" },
		func(c *AzureBlobConfig) { c.Account, c.AccountKey = "a", "a2V5" },
	} {
		both := cfg
		set(&both)
		if _, _, err := both.openStores(); err == nil {
			t.Errorf("accepted %v", both)
		}
	}
}
