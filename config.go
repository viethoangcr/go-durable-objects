package godo

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/config"
)

const (
	defaultVolatileBudget    = 128 << 20
	defaultReadTimeout       = 10 * time.Second
	defaultWriteTimeout      = 35 * time.Second
	defaultShutdownTimeout   = 35 * time.Second
	defaultStreamDrainWindow = 5 * time.Second
	defaultStartupTimeout    = 45 * time.Second
)

// AlarmOptions configures distributed alarm workers for durable applications.
type AlarmOptions struct {
	// Enabled starts background alarm shard scanners for registered namespaces
	// that define an Alarm handler.
	Enabled bool
	// Shards selects the number of active alarm shards (1..16; 0 uses default 16).
	Shards int
	// RepairInterval controls how often shard 0 scans for missing alarm hints.
	RepairInterval time.Duration
}

// ServerOptions configures managed or caller-supplied network listeners and
// shutdown behavior.
type ServerOptions struct {
	// HTTPAddr binds a managed HTTP/WebSocket server when HTTPListener is nil.
	// Leave empty to disable the managed HTTP listener.
	HTTPAddr string
	// GRPCAddr binds a managed gRPC server when GRPCListener is nil.
	// Leave empty to disable the managed gRPC listener.
	GRPCAddr string
	// HealthAddr binds a managed /ready and /metrics server when HealthListener
	// is nil. Leave empty to disable the managed health listener.
	HealthAddr string

	// HTTPListener, GRPCListener, and HealthListener allow callers to supply
	// pre-bound listeners. When non-nil, each takes precedence over its *Addr.
	HTTPListener   net.Listener
	GRPCListener   net.Listener
	HealthListener net.Listener

	// HTTPWrap optionally wraps the actor HTTP handler (for custom routes or
	// middleware) before serving.
	HTTPWrap func(http.Handler) http.Handler

	// ReadTimeout bounds HTTP request header/body reads (default 10s).
	ReadTimeout time.Duration
	// WriteTimeout bounds HTTP response writes (default 35s).
	WriteTimeout time.Duration
	// ShutdownTimeout bounds graceful listener and actor drain in Run (default 35s).
	ShutdownTimeout time.Duration
	// StreamDrainWindow staggers active stream disconnects during shutdown (default 5s).
	StreamDrainWindow time.Duration
	// StartupTimeout bounds the durable object-storage probe and boot (default 45s).
	StartupTimeout time.Duration
	// CleanOwnedCacheDir removes Actor.Dir before starting when true. It defaults
	// to false so caller-owned directories are never cleared implicitly.
	CleanOwnedCacheDir bool
}

// DiagnosticsOptions toggles runtime profiling and OpenTelemetry trace export.
type DiagnosticsOptions struct {
	// PprofEnabled exposes /debug/pprof/ handlers on the health listener.
	PprofEnabled bool
	// Telemetry configures OpenTelemetry OTLP/HTTP export from standard OTEL_*
	// environment variables on Start and flushes on Shutdown.
	Telemetry bool
}

// Config configures a single-node godo [App]. Fields are grouped by subsystem
// and explicit values always override defaults.
type Config struct {
	// Volatile runs strictly in memory (all state is lost on exit) and rejects
	// durable-only configuration.
	Volatile bool
	// VolatileBudget bounds in-memory storage bytes in Volatile mode
	// (default 128 MiB).
	VolatileBudget int
	// Storage configures the object-storage backend, lease TTL, format flags,
	// compaction thresholds, and concurrency limits for durable mode.
	Storage durable.Config
	// Actor configures admission, caching, durability, and eviction options.
	Actor actor.Options
	// Alarms configures alarm scanning for durable mode.
	Alarms AlarmOptions
	// Server configures HTTP, gRPC, health listeners, and drain timeouts.
	Server ServerOptions
	// Diagnostics configures profiling and tracing.
	Diagnostics DiagnosticsOptions
	// WriteBehindWindows enables opt-in provisional write-behind replies per
	// namespace. Leave empty for strictly synchronous durable commits.
	WriteBehindWindows map[string]time.Duration
}

// LocalConfig returns an explicit volatile development configuration bound to
// loopback interfaces. Stopping the process loses all state.
func LocalConfig() Config {
	return Config{
		Volatile:       true,
		VolatileBudget: defaultVolatileBudget,
		Actor: actor.Options{
			GroupWindow: 2 * time.Millisecond,
		},
		Server: ServerOptions{
			HTTPAddr: "127.0.0.1:8080",
			GRPCAddr: "127.0.0.1:9090",
		},
	}
}

// LocalConfigFromEnv rejects durable-only environment variables and returns
// [LocalConfig].
func LocalConfigFromEnv() (Config, error) {
	if err := config.RejectDurableEnvInLocal(); err != nil {
		return Config{}, err
	}
	return LocalConfig(), nil
}

// ConfigFromEnv loads and validates durable server configuration from the
// environment via internal/config, defaulting listeners to loopback.
func ConfigFromEnv() (Config, error) {
	cfg, err := config.Load()
	if err != nil {
		return Config{}, err
	}
	rt, err := config.LoadRuntime()
	if err != nil {
		return Config{}, err
	}
	if err := rt.ValidateWith(cfg); err != nil {
		return Config{}, err
	}
	windows, err := parseWriteBehindJSON(rt.Actor.WriteBehindWindows)
	if err != nil {
		return Config{}, err
	}
	sc := config.LoadStore(cfg.Bucket)
	maxRestores := 32
	if rt.Eviction.MaxConcurrentRestores > 0 {
		maxRestores = min(rt.Eviction.MaxConcurrentRestores, 256)
	}
	return Config{
		Storage: durable.Config{
			Store: durable.StoreConfig{
				Scheme:             sc.Scheme,
				Endpoint:           sc.Endpoint,
				Region:             sc.Region,
				Bucket:             sc.Bucket,
				Prefix:             sc.Prefix,
				Account:            sc.Account,
				AccessKeyID:        sc.AccessKeyID,
				SecretAccessKey:    sc.SecretAccessKey,
				SessionToken:       sc.SessionToken,
				BearerToken:        sc.BearerToken,
				VirtualHostedStyle: sc.VirtualHostedStyle,
			},
			LeaseTTL: cfg.LeaseTTL,
			Compaction: durable.CompactionConfig{
				Ratio:      cfg.CompactionRatio,
				MinBytes:   rt.Storage.CompactionMinBytes,
				MinObjects: rt.Storage.CompactionMinObjects,
				ShareCAS:   rt.Storage.CompactionShareCAS,
			},
			Format: durable.FormatConfig{
				EnablePITR:       rt.Storage.PITREnabled,
				EnableJournal:    rt.Storage.JournalEnabled,
				EnableInline:     rt.Storage.JournalInline,
				IdleConfirmDelay: rt.Storage.JournalIdleConfirm,
			},
			Alarms: durable.AlarmConfig{
				Shards:         rt.Alarms.Shards,
				RepairInterval: rt.Alarms.RepairInterval,
			},
			Limits: durable.ConcurrencyConfig{
				MaxUploads:  rt.Storage.MaxConcurrentUploads,
				MaxRestores: maxRestores,
			},
		},
		Actor: actor.Options{
			BucketPrefix: cfg.Bucket.Prefix,
			GroupWindow:  cfg.GroupCommitWindow,
			Cache: actor.CacheOptions{
				MaxActors:           rt.Actor.MaxActorsPerPod,
				MaxOpenDBs:          cfg.MaxOpenDBsPerPod,
				IdleDBClose:         cfg.IdleDBCloseDelay,
				IdleEvict:           rt.Actor.IdleEvictDelay,
				DiskHigh:            rt.Actor.DiskHighBytes,
				DiskLow:             rt.Actor.DiskLowBytes,
				GrowthReserveBytes:  rt.Actor.GrowthReserveBytes,
				RestoreReserveBytes: rt.Actor.RestoreReserveBytes,
			},
			Admission: actor.AdmissionOptions{
				MaxRequests:       rt.Actor.MaxRequestsPerActor,
				MaxStreams:        rt.Actor.MaxStreamsPerPod,
				MaxTotalBytes:     rt.Actor.MaxTotalPendingBytes,
				MaxWait:           rt.Actor.MaxWait,
				MaxPendingAge:     rt.Actor.MaxPendingAge,
				ActivationTimeout: rt.Actor.ActivationTimeout,
			},
			Durability: actor.DurabilityOptions{
				OpenFresh:         rt.Actor.OpenFresh,
				LeaseBoundedReads: rt.Actor.LeaseBoundedReads,
				MaxDirtyActors:    rt.Actor.MaxDirtyActorsPerPod,
			},
			Eviction: actor.EvictionConfig{
				Policy:                rt.Eviction.Policy,
				MaxConcurrentRestores: rt.Eviction.MaxConcurrentRestores,
				MemLowPct:             rt.Eviction.Mem.Low,
				MemHighPct:            rt.Eviction.Mem.High,
				FDLowPct:              rt.Eviction.FD.Low,
				FDHighPct:             rt.Eviction.FD.High,
				DiskLowPct:            rt.Eviction.Disk.Low,
				DiskHighPct:           rt.Eviction.Disk.High,
				SampleK:               rt.Eviction.SampleK,
			},
		},
		Alarms: AlarmOptions{
			Enabled:        rt.Alarms.Enabled,
			Shards:         rt.Alarms.Shards,
			RepairInterval: rt.Alarms.RepairInterval,
		},
		Server: ServerOptions{
			HTTPAddr: "127.0.0.1:8080",
			GRPCAddr: "127.0.0.1:9090",
		},
		Diagnostics: DiagnosticsOptions{
			PprofEnabled: rt.Diagnostics.PprofEnabled,
		},
		WriteBehindWindows: windows,
	}, nil
}

func parseWriteBehindJSON(raw string) (map[string]time.Duration, error) {
	if raw == "" {
		return nil, nil
	}
	var policy map[string]string
	if err := json.Unmarshal([]byte(raw), &policy); err != nil {
		return nil, fmt.Errorf("invalid WRITE_BEHIND_WINDOWS JSON: %w", err)
	}
	out := make(map[string]time.Duration, len(policy))
	for ns, val := range policy {
		d, err := time.ParseDuration(val)
		if err != nil || d < 0 {
			return nil, fmt.Errorf("invalid write-behind duration %q for %q", val, ns)
		}
		out[ns] = d
	}
	return out, nil
}

// Validate checks mode-specific invariants and rejects negative durations.
func (c Config) Validate() error {
	if c.Volatile {
		switch {
		case c.Storage.Store.Bucket != "", c.Storage.Store.Scheme != "", c.Storage.Store.Endpoint != "":
			return errors.New("volatile mode cannot configure object storage")
		case c.Storage.Format.EnablePITR, c.Storage.Format.EnableJournal, c.Storage.Format.EnableInline:
			return errors.New("volatile mode cannot enable durable storage format flags")
		case c.Alarms.Enabled:
			return errors.New("volatile mode cannot enable durable alarms")
		case len(c.WriteBehindWindows) > 0:
			return errors.New("volatile mode cannot enable write-behind windows")
		case c.Actor.Durability.OpenFresh, c.Actor.Durability.LeaseBoundedReads, c.Actor.Durability.MaxDirtyActors > 0:
			return errors.New("volatile mode cannot enable durable actor options")
		}
		if c.VolatileBudget < 0 {
			return errors.New("volatile budget cannot be negative")
		}
	} else if c.Storage.Store.Bucket == "" {
		return errors.New("durable mode requires Storage.Store.Bucket")
	}
	if c.Server.ReadTimeout < 0 || c.Server.WriteTimeout < 0 || c.Server.ShutdownTimeout < 0 ||
		c.Server.StreamDrainWindow < 0 || c.Server.StartupTimeout < 0 {
		return errors.New("server timeouts cannot be negative")
	}
	if c.Alarms.RepairInterval < 0 {
		return errors.New("alarm repair interval cannot be negative")
	}
	for ns, d := range c.WriteBehindWindows {
		if ns == "" {
			return errors.New("write-behind namespace cannot be empty")
		}
		if d < 0 {
			return fmt.Errorf("write-behind window for %q cannot be negative", ns)
		}
	}
	return nil
}

func (c *Config) applyDefaults() {
	if c.Volatile && c.VolatileBudget == 0 {
		c.VolatileBudget = defaultVolatileBudget
	}
	if c.Server.ReadTimeout == 0 {
		c.Server.ReadTimeout = defaultReadTimeout
	}
	if c.Server.WriteTimeout == 0 {
		c.Server.WriteTimeout = defaultWriteTimeout
	}
	if c.Server.ShutdownTimeout == 0 {
		c.Server.ShutdownTimeout = defaultShutdownTimeout
	}
	if c.Server.StreamDrainWindow == 0 {
		c.Server.StreamDrainWindow = defaultStreamDrainWindow
	}
	if c.Server.StartupTimeout == 0 {
		c.Server.StartupTimeout = defaultStartupTimeout
	}
	if c.Alarms.Shards > 0 {
		c.Storage.Alarms.Shards = c.Alarms.Shards
	}
	if c.Alarms.RepairInterval > 0 {
		c.Storage.Alarms.RepairInterval = c.Alarms.RepairInterval
	}
}

// String returns a human-readable summary of c with all storage credentials
// redacted.
func (c Config) String() string {
	redact := func(s string) string {
		if s == "" {
			return ""
		}
		return "[REDACTED]"
	}
	mode := "durable"
	if c.Volatile {
		mode = "volatile"
	}
	return fmt.Sprintf(
		"godo.Config{mode=%s scheme=%q bucket=%q prefix=%q http=%q grpc=%q health=%q dir=%q alarms=%t pprof=%t accessKey=%q secretKey=%q sessionToken=%q bearerToken=%q}",
		mode, c.Storage.Store.Scheme, c.Storage.Store.Bucket, c.Storage.Store.Prefix,
		c.Server.HTTPAddr, c.Server.GRPCAddr, c.Server.HealthAddr, c.Actor.Dir,
		c.Alarms.Enabled, c.Diagnostics.PprofEnabled,
		redact(c.Storage.Store.AccessKeyID), redact(c.Storage.Store.SecretAccessKey),
		redact(c.Storage.Store.SessionToken), redact(c.Storage.Store.BearerToken),
	)
}
