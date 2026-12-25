package durable

import (
	"errors"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
)

func TestTypedNilStoreIsRejected(t *testing.T) {
	for name, store := range map[string]StoreConfig{
		"r2":    (*R2Config)(nil),
		"s3":    (*S3Config)(nil),
		"azure": (*AzureBlobConfig)(nil),
	} {
		t.Run(name, func(t *testing.T) {
			cfg := Config{Store: store}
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
