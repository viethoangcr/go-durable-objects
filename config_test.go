package godo

import (
	"bytes"
	"context"
	jsonv1 "encoding/json"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/config"
)

func TestNewRejectsInvalidLimits(t *testing.T) {
	base := Config{Storage: durable.Config{Store: durable.R2Config{Bucket: "b"}}}
	if _, err := New(base); err != nil {
		t.Fatalf("defaults rejected: %v", err)
	}
	for name, store := range map[string]durable.StoreConfig{
		"s3":    durable.S3Config{Bucket: "b"},
		"azure": durable.AzureBlobConfig{Container: "c"},
	} {
		t.Run("valid_"+name, func(t *testing.T) {
			if _, err := New(Config{Storage: durable.Config{Store: store}}); err != nil {
				t.Fatalf("%s config rejected: %v", name, err)
			}
		})
	}
	for name, set := range map[string]func(*Config){
		"nil store":            func(c *Config) { c.Storage.Store = nil },
		"typed nil r2":         func(c *Config) { c.Storage.Store = (*durable.R2Config)(nil) },
		"empty r2 bucket":      func(c *Config) { c.Storage.Store = durable.R2Config{} },
		"empty s3 bucket":      func(c *Config) { c.Storage.Store = durable.S3Config{} },
		"empty az container":   func(c *Config) { c.Storage.Store = durable.AzureBlobConfig{} },
		"lease TTL":            func(c *Config) { c.Storage.LeaseTTL = time.Hour },
		"alarm shards":         func(c *Config) { c.Alarms.Shards = -1 },
		"storage alarm shards": func(c *Config) { c.Storage.Alarms.Shards = 17 },
		"max actors":           func(c *Config) { c.Actor.Cache.MaxActors = -1 },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := base
			set(&cfg)
			if _, err := New(cfg); err == nil {
				t.Fatal("invalid limit accepted")
			}
		})
	}
}

func TestConfigFormattingRedactsCredentials(t *testing.T) {
	token := func(context.Context) (string, time.Time, error) { return "LEAK5", time.Now().Add(time.Hour), nil }
	for name, store := range map[string]durable.StoreConfig{
		"r2":    durable.R2Config{AccessKeyID: "LEAK1", SecretAccessKey: "LEAK2"},
		"s3":    durable.S3Config{AccessKeyID: "LEAK1", SecretAccessKey: "LEAK2", SessionToken: "LEAK3"},
		"azure": durable.AzureBlobConfig{AccountKey: "LEAK2", BearerToken: "LEAK4", Token: token},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := Config{Storage: durable.Config{Store: store}}
			for _, value := range []any{cfg, &cfg, cfg.Storage, cfg.Storage.Store} {
				for _, verb := range []string{"%v", "%+v", "%#v"} {
					if out := fmt.Sprintf(verb, value); strings.Contains(out, "LEAK") {
						t.Errorf("%s of %T leaked credentials: %s", verb, value, out)
					}
				}
				var logs bytes.Buffer
				slog.New(slog.NewJSONHandler(&logs, nil)).Info("config", "value", value)
				slog.New(slog.NewTextHandler(&logs, nil)).Info("config", "value", value)
				if strings.Contains(logs.String(), "LEAK") {
					t.Errorf("slog of %T leaked credentials: %s", value, logs.String())
				}
			}
			for _, value := range []any{cfg.Storage, &cfg.Storage, store} {
				out, err := json.Marshal(value, jsonv1.FormatDurationAsNano(true))
				if err != nil {
					t.Fatal(err)
				}
				if strings.Contains(string(out), "LEAK") || !strings.Contains(string(out), "[REDACTED]") {
					t.Errorf("JSON of %T is not redacted: %s", value, out)
				}
			}
		})
	}
}

func TestParseWriteBehindJSON(t *testing.T) {
	for _, bad := range []string{`not-json`, `{"counter":"-5ms"}`, `{"counter":"bad"}`, `{"counter":"1ms","counter":"2ms"}`} {
		if _, err := parseWriteBehindJSON(bad); err == nil {
			t.Errorf("expected error for %q", bad)
		}
	}
}

func TestStartRejectsUnknownWriteBehindNamespace(t *testing.T) {
	app, err := New(Config{
		Storage:            durable.Config{Store: durable.R2Config{Bucket: "b"}},
		WriteBehindWindows: map[string]time.Duration{"missing": time.Second},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Start(t.Context()); err == nil || !strings.Contains(err.Error(), `unknown namespace "missing"`) {
		t.Fatalf("Start = %v, want an unknown namespace error", err)
	}
}

func TestEnvHelpListsOnlyLibraryVariables(t *testing.T) {
	help := EnvHelp()
	if !strings.Contains(help, "BUCKET_URL") {
		t.Error("missing BUCKET_URL")
	}
	for _, name := range []string{"POD_IP", "COUNTER_SCHEMA", "OTEL_"} {
		if strings.Contains(help, name) {
			t.Errorf("lists %s, which only the example server reads", name)
		}
	}
}

func TestServerStorageConcurrency(t *testing.T) {
	rt := config.Runtime{Storage: config.StorageRuntime{MaxConcurrentUploads: 64}}
	for limit, want := range map[int]int{0: 32, 8: 8, 512: 256} {
		rt.Eviction.MaxConcurrentRestores = limit
		loaded, err := fromRuntime(config.Config{}, rt)
		if err != nil {
			t.Fatal(err)
		}
		cfg := loaded.Storage
		if cfg.Limits.MaxUploads != 64 || cfg.Limits.MaxRestores != want {
			t.Fatalf("restore limit %d: got %d uploads, %d restores", limit, cfg.Limits.MaxUploads, cfg.Limits.MaxRestores)
		}
	}
}

// The library's zero values must not drift from the server's defaults again.
func TestServerFormatMatchesLibraryDefault(t *testing.T) {
	t.Setenv("BUCKET_URL", "s3://bucket/app")
	for _, name := range []string{"JOURNAL_INLINE", "JOURNAL_IDLE_CONFIRM_MS"} {
		t.Setenv(name, "")
	}
	cfg, err := ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Storage.Format != (durable.FormatConfig{}) {
		t.Fatalf("server default %+v is not the zero FormatConfig", cfg.Storage.Format)
	}
	t.Setenv("JOURNAL_INLINE", "0")
	if cfg, err = ConfigFromEnv(); err != nil {
		t.Fatal(err)
	}
	if want := (durable.FormatConfig{DisableInline: true}); cfg.Storage.Format != want {
		t.Fatalf("JOURNAL_INLINE=0: got %+v", cfg.Storage.Format)
	}
}

func TestConfigWiring(t *testing.T) {
	cfg := config.Config{
		Bucket:            config.Bucket{Scheme: "s3", Name: "b", Prefix: "v1/"},
		LeaseTTL:          20 * time.Second,
		GroupCommitWindow: 10 * time.Millisecond,
		IdleDBCloseDelay:  15 * time.Second,
		MaxOpenDBsPerPod:  1500,
		CompactionRatio:   2,
	}
	rt := config.Runtime{
		Actor: config.ActorRuntime{
			MaxActorsPerPod:      8192,
			MaxRequestsPerActor:  256,
			MaxStreamsPerPod:     16384,
			DiskHighBytes:        32768 << 20,
			DiskLowBytes:         24576 << 20,
			IdleEvictDelay:       60 * time.Second,
			MaxTotalPendingBytes: 256 << 20,
			MaxWait:              2 * time.Second,
			MaxPendingAge:        20 * time.Second,
			ActivationTimeout:    time.Hour,
			GrowthReserveBytes:   4 << 20,
			RestoreReserveBytes:  16 << 20,
		},
		Storage: config.StorageRuntime{
			JournalInline:        true,
			JournalIdleConfirm:   1500 * time.Millisecond,
			CompactionMinBytes:   2048 << 10,
			CompactionMinObjects: 64,
			MaxConcurrentUploads: 48,
		},
		Alarms:   config.AlarmRuntime{Shards: 4, RepairInterval: 2 * time.Minute},
		Eviction: config.EvictionRuntime{Policy: "adaptive", AbundantEvictAge: 5 * time.Minute, Mem: config.PctBand{Low: 55, High: 85}, FD: config.PctBand{Low: 50, High: 85}, Disk: config.PctBand{Low: 60, High: 85}, SampleK: 8},
	}

	loaded, err := fromRuntime(cfg, rt)
	if err != nil {
		t.Fatal(err)
	}
	opts := loaded.Actor
	if opts.Eviction.AbundantEvictAge != 5*time.Minute {
		t.Fatalf("unexpected AbundantEvictAge: %v", opts.Eviction.AbundantEvictAge)
	}
	if opts.Cache.MaxActors != 8192 || opts.Cache.MaxOpenDBs != 1500 ||
		opts.Cache.IdleDBClose != 15*time.Second || opts.Cache.IdleEvict != 60*time.Second ||
		opts.Cache.DiskHigh != 32768<<20 || opts.Cache.DiskLow != 24576<<20 ||
		opts.Cache.GrowthReserveBytes != 4<<20 || opts.Cache.RestoreReserveBytes != 16<<20 {
		t.Fatalf("unexpected cache opts: %+v", opts.Cache)
	}
	if opts.Admission.MaxRequests != 256 || opts.Admission.MaxStreams != 16384 ||
		opts.Admission.MaxTotalBytes != 256<<20 || opts.Admission.MaxWait != 2*time.Second ||
		opts.Admission.MaxPendingAge != 20*time.Second || opts.Admission.ActivationTimeout != time.Hour {
		t.Fatalf("unexpected admission opts: %+v", opts.Admission)
	}

	sc := loaded.Storage
	if sc.Compaction.Ratio != 2 || sc.Compaction.MinBytes != 2048<<10 ||
		sc.Compaction.MinObjects != 64 ||
		sc.Format.IdleConfirmDelay != 1500*time.Millisecond {
		t.Fatalf("unexpected store config: compaction=%+v format=%+v", sc.Compaction, sc.Format)
	}
}
