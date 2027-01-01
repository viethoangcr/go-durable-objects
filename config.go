package godo

import (
	"crypto/tls"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/config"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
)

const (
	defaultVolatileBudget    = 128 << 20
	defaultReadTimeout       = 10 * time.Second
	defaultWriteTimeout      = 35 * time.Second
	defaultShutdownTimeout   = 35 * time.Second
	defaultStreamDrainWindow = 5 * time.Second
	defaultStartupTimeout    = 45 * time.Second
	defaultPeerAddr          = ":7000"
	defaultHandoffTimeout    = 30 * time.Second
	defaultDiscoveryTimeout  = 15 * time.Second
)

// ClusterOptions configures multi-replica peer discovery, mTLS peer transport,
// request/stream forwarding, distributed alarm/GC ownership, and graceful
// ownership handoff. Leave Enabled false for single-node mode.
type ClusterOptions struct {
	// Enabled turns on multi-replica cluster routing and peer mTLS gRPC.
	Enabled bool
	// AdvertiseAddr is the host:port advertised in heartbeats (e.g. "<POD_IP>:7000").
	AdvertiseAddr string
	// PeerAddr is the local bind address for peer mTLS gRPC (default ":7000").
	PeerAddr string
	// PeerListener supplies a pre-bound peer listener, taking precedence over PeerAddr.
	PeerListener net.Listener
	// PeerTLSDir is the directory containing ca.crt, tls.crt, and tls.key for peer mTLS.
	PeerTLSDir string
	// BinaryVersion is an optional release label advertised to peers. A draining
	// replica hands actors to the highest one: semantic versions compare by
	// precedence ("v0.10.0" is above "v0.9.0", and plain numbers work too) and
	// rank above other labels, which compare as text. Use one scheme throughout.
	BinaryVersion string
	// StickyLocalPlacement enables opt-in local-first cold placement behind an
	// actor-consistent L7 proxy.
	StickyLocalPlacement bool
	// DrainCordonDelay waits after cordoning during shutdown so load-balancer
	// endpoint removal can propagate before stream and ownership drain.
	DrainCordonDelay time.Duration
	// HandoffTimeout bounds graceful ownership handoff and drain notice (default 30s).
	HandoffTimeout time.Duration
	// DiscoveryTimeout bounds initial peer discovery during Start (default 15s).
	DiscoveryTimeout time.Duration
}

func (c ClusterOptions) isZero() bool {
	return !c.Enabled && c.AdvertiseAddr == "" && c.PeerAddr == "" && c.PeerListener == nil &&
		c.PeerTLSDir == "" && c.BinaryVersion == "" && !c.StickyLocalPlacement &&
		c.DrainCordonDelay == 0 && c.HandoffTimeout == 0 && c.DiscoveryTimeout == 0
}

// AlarmOptions configures distributed alarm workers for durable applications.
type AlarmOptions struct {
	// Enabled starts background alarm shard scanners for registered namespaces
	// that define an Alarm handler.
	Enabled bool
	// Shards selects the number of active alarm shards (1..16; 0 uses default 16).
	Shards int
	// RepairInterval controls how often shard 0 scans for missing alarm hints.
	// Zero uses the storage setting, which defaults to 24 hours.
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
	// GRPCOptions adds interceptors and other options to the managed gRPC
	// server. The actor size limits and ClientTLS take precedence.
	GRPCOptions []grpc.ServerOption
	// ClientTLS serves the managed HTTP and gRPC listeners over TLS. It must
	// provide a certificate; set ClientAuth and ClientCAs to require client
	// certificates. The health and peer listeners do not use it.
	ClientTLS *tls.Config

	// RequestTimeout caps unary client calls over HTTP and gRPC, including the
	// Auth hooks, on managed and caller-owned servers. Zero adds no cap to the client's own deadline.
	RequestTimeout time.Duration
	// ReadTimeout bounds HTTP request header/body reads (default 10s).
	ReadTimeout time.Duration
	// WriteTimeout bounds HTTP response writes (default 35s).
	WriteTimeout time.Duration
	// ShutdownTimeout bounds how long Run waits for Shutdown (default 35s).
	ShutdownTimeout time.Duration
	// StreamDrainWindow staggers active stream disconnects during shutdown (default 5s).
	StreamDrainWindow time.Duration
	// StartupTimeout bounds the migration dry run, and then the durable
	// object-storage probe and boot (default 45s each).
	StartupTimeout time.Duration
	// CleanOwnedCacheDir removes Actor.Dir before starting when true. It defaults
	// to false so caller-owned directories are never cleared implicitly. It has
	// no effect when Actor.Dir is empty.
	CleanOwnedCacheDir bool
	// OnLeaseLoss is an optional non-blocking callback invoked when a durable
	// lease expires or a process pause exceeds the safe watchdog bound.
	// Embedded libraries should leave this nil and observe Wait/Done instead;
	// standalone executables may terminate immediately (e.g. os.Exit(1)).
	OnLeaseLoss func()
}

// DiagnosticsOptions configures profiling, logging, metrics and tracing. Nil
// fields use the process-wide defaults, which the App never replaces.
type DiagnosticsOptions struct {
	// PprofEnabled exposes /debug/pprof/ handlers on the health listener.
	PprofEnabled bool
	// Logger receives background failures. It defaults to slog.Default.
	Logger *slog.Logger
	// MetricsRegisterer defaults to prometheus.DefaultRegisterer. Give each App
	// in a process its own registry or a wrapper with a distinct runtime label;
	// Apps sharing one add up counters and overwrite each other's gauges.
	MetricsRegisterer prometheus.Registerer
	// MetricsGatherer backs /metrics on the health listener. It defaults to
	// MetricsRegisterer when that is also a Gatherer, such as a
	// *prometheus.Registry, and to prometheus.DefaultGatherer when both are nil.
	MetricsGatherer prometheus.Gatherer
	// TracerProvider defaults to the global OpenTelemetry provider.
	TracerProvider trace.TracerProvider
	// Propagator defaults to the global OpenTelemetry propagator.
	Propagator propagation.TextMapPropagator
}

func (d DiagnosticsOptions) observability() actor.ObservabilityOptions {
	return actor.ObservabilityOptions{
		Logger: d.Logger, MetricsRegisterer: d.MetricsRegisterer,
		TracerProvider: d.TracerProvider, Propagator: d.Propagator,
	}
}

// Config configures a godo [App]. Fields are grouped by subsystem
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
	// Cluster configures optional multi-replica clustering for durable mode.
	Cluster ClusterOptions
	// Server configures HTTP, gRPC, health listeners, and drain timeouts.
	Server ServerOptions
	// Auth authenticates and authorizes HTTP, WebSocket and gRPC clients on
	// managed listeners, HTTPHandler and RegisterGRPC. The zero value accepts
	// every caller. App.Invoke, peer mTLS and alarm delivery do not use it.
	Auth actor.AuthOptions
	// Diagnostics configures profiling, logging, metrics and tracing. Set these
	// here rather than on Actor.Observability or Storage.Observability.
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

// EnvHelp describes the environment variables that [ConfigFromEnv] reads, with
// their defaults, ranges and tuning advice, as plain text for a -help flag.
func EnvHelp() string { return config.FormatCatalog() }

func fromRuntime(cfg config.Config, rt config.Runtime) (Config, error) {
	windows, err := parseWriteBehindJSON(rt.Actor.WriteBehindWindows)
	if err != nil {
		return Config{}, err
	}
	maxRestores := 32
	if rt.Eviction.MaxConcurrentRestores > 0 {
		maxRestores = min(rt.Eviction.MaxConcurrentRestores, 256)
	}
	groupWindow := cfg.GroupCommitWindow
	if groupWindow == 0 {
		groupWindow = -1 // 0 disables it here, but selects the default in actor.Options
	}
	return Config{
		Storage: durable.Config{
			Store:    config.LoadStore(cfg.Bucket),
			LeaseTTL: cfg.LeaseTTL,
			Compaction: durable.CompactionConfig{
				Ratio:      cfg.CompactionRatio,
				MinBytes:   rt.Storage.CompactionMinBytes,
				MinObjects: rt.Storage.CompactionMinObjects,
			},
			Format: durable.FormatConfig{
				DisableInline:    !rt.Storage.JournalInline,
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
			Retention: durable.RetentionConfig{PITRDays: rt.Storage.PITRWindowDays},
		},
		Actor: actor.Options{
			BucketPrefix: cfg.Bucket.Prefix,
			GroupWindow:  groupWindow,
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
				DisableLeaseBoundedReads: !rt.Actor.LeaseBoundedReads,
				MaxDirtyActors:           rt.Actor.MaxDirtyActorsPerPod,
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
		Cluster: ClusterOptions{
			StickyLocalPlacement: rt.Cluster.StickyLocalPlacement,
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
		case !c.Storage.IsZero():
			return errors.New("volatile mode cannot configure durable storage")
		case c.Alarms != (AlarmOptions{}):
			return errors.New("volatile mode cannot configure durable alarms")
		case !c.Cluster.isZero():
			return errors.New("volatile mode cannot configure clustering")
		case len(c.WriteBehindWindows) > 0:
			return errors.New("volatile mode cannot enable write-behind windows")
		case c.Actor.Durability != (actor.DurabilityOptions{}), c.Actor.BucketPrefix != "":
			return errors.New("volatile mode cannot enable durable actor options")
		}
		if c.VolatileBudget < 0 {
			return errors.New("volatile budget cannot be negative")
		}
	} else if c.Storage.Store == nil {
		return errors.New("durable mode requires Storage.Store")
	} else if err := c.Storage.Validate(); err != nil {
		return err
	}
	if err := c.Actor.Validate(); err != nil {
		return err
	}
	if none := (actor.ObservabilityOptions{}); c.Actor.Observability != none || c.Storage.Observability != none {
		return errors.New("configure observability through Config.Diagnostics")
	}
	if c.Server.HealthAddr != "" || c.Server.HealthListener != nil {
		_, gathers := c.Diagnostics.MetricsRegisterer.(prometheus.Gatherer)
		if c.Diagnostics.MetricsRegisterer != nil && c.Diagnostics.MetricsGatherer == nil && !gathers {
			return errors.New("health listener requires Diagnostics.MetricsGatherer for this MetricsRegisterer")
		}
	}
	if t := c.Server.ClientTLS; t != nil && len(t.Certificates) == 0 && t.GetCertificate == nil && t.GetConfigForClient == nil {
		return errors.New("Server.ClientTLS requires a certificate")
	}
	if c.Alarms.Shards < 0 || c.Alarms.Shards > store.MaxAlarmShards {
		return errors.New("alarm shards must be in [1, 16]")
	}
	if c.Server.ReadTimeout < 0 || c.Server.WriteTimeout < 0 || c.Server.ShutdownTimeout < 0 ||
		c.Server.StreamDrainWindow < 0 || c.Server.RequestTimeout < 0 || c.Server.StartupTimeout < 0 {
		return errors.New("server timeouts cannot be negative")
	}
	if c.Cluster.DrainCordonDelay < 0 || c.Cluster.HandoffTimeout < 0 || c.Cluster.DiscoveryTimeout < 0 {
		return errors.New("cluster timeouts cannot be negative")
	}
	if c.Cluster.Enabled {
		host, port, err := net.SplitHostPort(c.Cluster.AdvertiseAddr)
		if err != nil || host == "" || port == "" {
			return errors.New("cluster mode requires valid Cluster.AdvertiseAddr (host:port)")
		}
		if c.Cluster.PeerTLSDir == "" {
			return errors.New("cluster mode requires Cluster.PeerTLSDir")
		}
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
	c.Server.ClientTLS = c.Server.ClientTLS.Clone()
	c.Actor.Observability = c.Diagnostics.observability()
	c.Storage.Observability = c.Diagnostics.observability()
	if c.Alarms.Shards > 0 {
		c.Storage.Alarms.Shards = c.Alarms.Shards
	}
	if c.Alarms.RepairInterval > 0 {
		c.Storage.Alarms.RepairInterval = c.Alarms.RepairInterval
	}
	if c.Cluster.Enabled {
		if c.Cluster.PeerListener == nil && c.Cluster.PeerAddr == "" {
			c.Cluster.PeerAddr = defaultPeerAddr
		}
		if c.Cluster.HandoffTimeout == 0 {
			c.Cluster.HandoffTimeout = defaultHandoffTimeout
		}
		if c.Cluster.DiscoveryTimeout == 0 {
			c.Cluster.DiscoveryTimeout = defaultDiscoveryTimeout
		}
	}
}

// String returns a human-readable summary of c with all storage credentials
// redacted.
func (c Config) String() string {
	mode := "durable"
	if c.Volatile {
		mode = "volatile"
	}
	return fmt.Sprintf("godo.Config{mode=%s store=%v http=%q grpc=%q health=%q dir=%q alarms=%t cluster=%t pprof=%t}",
		mode, c.Storage.Store, c.Server.HTTPAddr, c.Server.GRPCAddr, c.Server.HealthAddr, c.Actor.Dir,
		c.Alarms.Enabled, c.Cluster.Enabled, c.Diagnostics.PprofEnabled)
}

// GoString implements [fmt.GoStringer] with the same redaction as String.
func (c Config) GoString() string { return c.String() }
