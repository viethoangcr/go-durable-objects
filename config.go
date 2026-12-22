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
	// Ownership transfers to the App only after successful startup.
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
	// ShutdownTimeout bounds how long Run waits for Shutdown (default 35s).
	ShutdownTimeout time.Duration
	// StreamDrainWindow staggers active stream disconnects during shutdown (default 5s).
	StreamDrainWindow time.Duration
	// StartupTimeout bounds the durable object-storage probe and boot (default 45s).
	StartupTimeout time.Duration
	// CleanOwnedCacheDir removes Actor.Dir before starting when true. It defaults
	// to false so caller-owned directories are never cleared implicitly.
	CleanOwnedCacheDir bool
}

// DiagnosticsOptions toggles runtime profiling. Traces use the process-wide
// OpenTelemetry provider and propagator, which the host configures.
type DiagnosticsOptions struct {
	// PprofEnabled exposes /debug/pprof/ handlers on the health listener.
	PprofEnabled bool
}

// Config configures a single-node godo [App]. Fields are grouped by subsystem
// and explicit values always override defaults.
type Config struct {
	// Volatile loses all state on exit and rejects durable-only configuration.
	// SQLite working files still use disk under Actor.Dir.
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
	// Diagnostics configures profiling.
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
	return fromRuntime(cfg, rt)
}

func fromRuntime(cfg config.Config, rt config.Runtime) (Config, error) {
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
				AbundantEvictAge:      rt.Eviction.AbundantEvictAge,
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

// Validate checks mode-specific invariants, storage and actor limits, and
// rejects negative durations.
func (c Config) Validate() error {
	if c.Volatile {
		switch {
		case c.Storage != (durable.Config{}):
			return errors.New("volatile mode cannot configure durable storage")
		case c.Alarms != (AlarmOptions{}):
			return errors.New("volatile mode cannot configure durable alarms")
		case len(c.WriteBehindWindows) > 0:
			return errors.New("volatile mode cannot enable write-behind windows")
		case c.Actor.Durability != (actor.DurabilityOptions{}), c.Actor.BucketPrefix != "":
			return errors.New("volatile mode cannot enable durable actor options")
		}
		if c.VolatileBudget < 0 {
			return errors.New("volatile budget cannot be negative")
		}
	} else if c.Storage.Store.Bucket == "" {
		return errors.New("durable mode requires Storage.Store.Bucket")
	} else if err := c.Storage.Validate(); err != nil {
		return err
	}
	if err := c.Actor.Validate(); err != nil {
		return err
	}
	if c.Alarms.Shards < 0 || c.Alarms.Shards > 16 {
		return errors.New("alarm shards must be in [1, 16]")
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
	mode := "durable"
	if c.Volatile {
		mode = "volatile"
	}
	return fmt.Sprintf("godo.Config{mode=%s store=%v http=%q grpc=%q health=%q dir=%q alarms=%t pprof=%t}",
		mode, c.Storage.Store, c.Server.HTTPAddr, c.Server.GRPCAddr, c.Server.HealthAddr, c.Actor.Dir,
		c.Alarms.Enabled, c.Diagnostics.PprofEnabled)
}

// GoString implements [fmt.GoStringer] with the same redaction as String.
func (c Config) GoString() string { return c.String() }
