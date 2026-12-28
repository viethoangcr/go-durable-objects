// Package actor runs registered Go handlers as serialized, transactional
// SQLite turns. Handlers must not perform external I/O inside the turn.
package actor

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/superfly/ltx"
	"github.com/viethoangcr/go-durable-objects/internal/eviction"
	"github.com/viethoangcr/go-durable-objects/internal/sqlite"
	actorv1 "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

var (
	// ErrInvalid reports malformed input or a missing idempotency key.
	ErrInvalid = errors.New("invalid request or missing idempotency key")
	// ErrNotFound reports an unknown namespace, actor or method.
	ErrNotFound = errors.New("unknown namespace or method")
	// ErrConflict reports an idempotency key reused for another request.
	ErrConflict = errors.New("idempotency key used for another request")
	// ErrOverloaded reports admission or storage pressure; retry with backoff.
	ErrOverloaded = errors.New("actor overloaded")
	// ErrUnavailable reports a failed or ambiguous operation.
	ErrUnavailable = errors.New("actor unavailable; outcome may be unknown")
	// ErrUnauthenticated reports a missing, invalid or expired caller identity.
	// It is for AuthOptions hooks. Method handlers must not return it: the turn
	// rolls back and the caller sees a handler failure.
	ErrUnauthenticated = errors.New("unauthenticated")
	// ErrForbidden reports an operation the caller may not perform. Like
	// ErrUnauthenticated, it is for AuthOptions hooks, not method handlers.
	ErrForbidden = errors.New("operation not permitted")
	// ErrMoved reports a route or owner change before admission.
	ErrMoved = errors.New("actor moved before admission")
)

// Request is one invocation of an actor method.
type Request = actorv1.InvokeRequest

// Response is the serialized result of an actor method.
type Response = actorv1.InvokeResponse

// SQL is the transaction available to a handler turn.
type SQL = sqlite.Tx

// DefaultMaxBytes counts the complete serialized message, not just payload.
const DefaultMaxBytes = 8 << 20

// Key identifies one actor within its namespace.
type Key struct{ Namespace, ID string }

// Registry maps namespaces to immutable definitions. Each migration is an
// append-only SQL script, versioned starting at 1. Names starting _do_ are
// reserved. Do not mutate the registry or methods once the manager starts.
type Registry map[string]Definition

// Definition describes a namespace's durability mode, migrations, methods,
// streams, lifecycle hooks, and alarm.
type Definition struct {
	Migrations []string
	Methods    map[string]Method
	Streams    *StreamConfig
	Alarm      AlarmHandler
	// WriteBehindWindow enables opt-in provisional replies for mutations in this
	// namespace. Zero (default) keeps every reply behind the durable CAS gate.
	WriteBehindWindow time.Duration
	// IdempotencyWindow optionally prunes _do_requests entries older than this
	// duration using a monotonic cutoff watermark. Expired keys are no longer
	// retained for replay; zero retains keys for the entire generation.
	IdempotencyWindow time.Duration

	// Ephemeral opts this namespace out of object-storage turn streaming and
	// LTX capture. If Migrations is non-empty, each actor uses a local SQLite
	// file under Options.Dir (supporting Tier-1 IdleDBClose); if Migrations is
	// empty, it runs purely in RAM with zero SQLite/disk I/O. By default
	// (RendezvousRouting == false), clustered mode still uses lazy leader.json
	// lease claims on activation/release for hard CAS fencing, L7 sticky
	// routing, and zero HPA/rolling-restart rebalance windows, with zero
	// per-turn object-storage calls. State disappears after IdleTTL (or
	// Options.Cache.IdleEvict) and is lost on unplanned crashes.
	Ephemeral bool
	// RendezvousRouting opts an Ephemeral namespace out of leader.json lease
	// claims in favor of pure Rendezvous hashing (0 object-storage calls on
	// activation, turns, and failover). Intended for high-churn, short-lived
	// actors (< ~50 requests/actor) where activation latency and zero store
	// metadata matter more than L7 stickiness or hard split-brain fencing.
	// Rejected by NewManager when Ephemeral is false.
	RendezvousRouting bool
	// IdleTTL optionally overrides Options.Cache.IdleEvict for this namespace.
	// On ephemeral namespaces, the actor disappears after IdleTTL of inactivity
	// and starts fresh on the next invocation.
	IdleTTL time.Duration
	// NewState initializes optional incarnation-scoped in-memory state.
	NewState func(Key) any
	// Snapshot and Restore optionally serialize/restore NewState across
	// graceful rolling-restart handoffs on pure-RAM ephemeral namespaces.
	// Leave nil for secret-bearing or purely transient state that must never
	// be written to handoff storage.
	Snapshot func(state any) ([]byte, error)
	Restore  func(key Key, data []byte) (any, error)
	// OnActivate and OnDeactivate run outside SQLite transactions on
	// incarnation startup and teardown (eviction, drain, or abort).
	OnActivate   func(context.Context, LifecycleContext) error
	OnDeactivate func(context.Context, LifecycleContext)
}

func (d Definition) usesSQLite() bool {
	return !d.Ephemeral || len(d.Migrations) > 0
}

// LifecycleContext carries incarnation metadata and owner-local stream helpers
// passed to Definition.OnActivate and Definition.OnDeactivate.
type LifecycleContext struct {
	Key     Key
	State   any
	manager *Manager
}

// BroadcastEphemeral dispatches a zero-sequence frame to currently connected
// subscribers of this actor without touching SQLite or object storage.
func (c LifecycleContext) BroadcastEphemeral(tag, kind string, payload []byte) error {
	if c.manager == nil {
		return ErrUnavailable
	}
	return c.manager.BroadcastEphemeral(c.Key, tag, kind, payload)
}

// Streams snapshots currently connected local stream tags and attachments for
// this actor. An empty tag returns all connected streams.
func (c LifecycleContext) Streams(tag string) []StreamInfo {
	if c.manager == nil {
		return nil
	}
	return c.manager.GetStreams(c.Key, tag)
}

// Method routes one method name to its handler and retry semantics.
type Method struct {
	ReadOnly         bool
	Retryable        bool
	LeaseBoundedRead bool // allow serving clean reads under local lease without Validate GET
	RequireDurable   bool // force durable CAS gate even in write-behind namespaces
	Handle           func(context.Context, *Turn, *Request) (*Response, error)
	alarmHint        string // internal only; never selected by an InvokeRequest
	syncOnly         bool   // internal only; flushes buffered write-behind commits
}

// Turn is the transaction context passed to one method handler. It must be
// used only for the lifetime of the handler.
type Turn struct {
	SQL             SQL
	key             Key
	state           any
	ephemeral       bool
	manager         *Manager
	effects         []func(context.Context) error
	events          []*Frame
	ephemeralEvents []*Frame
	reserveEvent    func(int) bool
	emitEphemeral   func(int) bool
	aborted         bool
	requireDurable  bool
	alarm           *alarmState
}

// Key returns the identity of the actor executing this turn.
func (t *Turn) Key() Key { return t.key }

// State returns the incarnation-scoped in-memory state initialized by
// Definition.NewState (or restored via Definition.Restore), or nil if unset.
func (t *Turn) State() any { return t.state }

// StateAs returns the typed incarnation-scoped state from t when present and
// assignable to T.
func StateAs[T any](t *Turn) (T, bool) {
	if t == nil || t.state == nil {
		var zero T
		return zero, false
	}
	v, ok := t.state.(T)
	return v, ok
}

// Streams snapshots currently connected local stream tags and attachments for
// this actor. An empty tag returns all connected streams.
func (t *Turn) Streams(tag string) []StreamInfo {
	if t.manager == nil {
		return nil
	}
	return t.manager.GetStreams(t.key, tag)
}

// RequireDurable forces the current turn and any preceding buffered
// write-behind mutations to flush through the durable CAS output gate before
// replying. It returns ErrInvalid on ephemeral namespaces.
func (t *Turn) RequireDurable() error {
	if t.ephemeral {
		return ErrInvalid
	}
	t.requireDurable = true
	return nil
}

type requireDurableKey struct{}

// WithRequireDurable marks ctx so the invoked durable turn flushes through the
// durable CAS gate even in a write-behind namespace, without mutating request
// metadata or idempotency fingerprints.
func WithRequireDurable(ctx context.Context) context.Context {
	return context.WithValue(ctx, requireDurableKey{}, true)
}

// RequireDurableFromContext reports whether ctx requests a durable CAS flush.
func RequireDurableFromContext(ctx context.Context) bool {
	v, _ := ctx.Value(requireDurableKey{}).(bool)
	return v
}

// Abort rolls back the current turn and evicts this incarnation.
func (t *Turn) Abort() {
	t.aborted = true
	panic(ErrUnavailable)
}

// AfterCommit schedules best-effort I/O on the caller goroutine after the
// output gate. An effect cannot change the committed response. A replay does
// not re-run effects. For guaranteed delivery, persist an outbox entry instead.
func (t *Turn) AfterCommit(effect func(context.Context) error) {
	t.effects = append(t.effects, effect)
}

// Head is the committed database position, schema version and alarm hint.
type Head struct {
	Pos    ltx.Pos
	Schema uint32
	Alarm  string `json:"alarm,omitempty"` // repair projection of _do_meta
}

// Publisher acquires exclusive ownership and restores the committed database
// to a fresh path. The session binds all operations to that owner/generation.
type Publisher interface {
	Acquire(ctx context.Context, key Key, path string, maxSchema uint32) (Session, Head, error)
}

// Session is one acquired ownership epoch. Publish must atomically advance
// the expected head after staging an immutable LTX. Validate fences strong
// reads. Errors, including ambiguous results, invalidate the session. Return
// ErrOverloaded only for a definite rejection before commit. Methods must
// honor cancellation.
type Session interface {
	Publish(ctx context.Context, base, next Head, data []byte) error
	Validate(ctx context.Context, expected Head) error
	Close(ctx context.Context) error
}

// CacheOptions configures actor residency, idle DB closing, and disk budgets.
type CacheOptions struct {
	MaxActors  int
	MaxOpenDBs int
	// IdleDBClose (default 15s) and IdleEvict (default twice IdleDBClose) are
	// the idle timers of the static eviction policy. Other policies use them
	// only to raise their own idle floors when not under pressure; see
	// EvictionConfig.AbundantEvictAge.
	IdleDBClose time.Duration
	IdleEvict   time.Duration
	// DiskHigh and DiskLow bound reserved working-copy bytes, including restores.
	DiskHigh, DiskLow int64
	// GrowthReserveBytes sets per-actor SQLite growth reservation step ([2 MiB, 32 MiB]).
	GrowthReserveBytes int64
	// RestoreReserveBytes overrides the initial disk reservation per cold restore
	// (0 reserves 16 MiB at Stage 1, or the conservative ltxlog.MaxPages *
	// ltxlog.PageSize with the static eviction policy).
	RestoreReserveBytes int64
}

// AdmissionOptions bounds per-actor and per-pod mailboxes, streams, payload
// bytes, and queueing timeouts.
type AdmissionOptions struct {
	MaxRequests   int
	MaxStreams    int
	MaxBytes      int
	MaxTotalBytes int
	MaxWait       time.Duration
	MaxPendingAge time.Duration
	// ActivationTimeout bounds cold restore independently of mailbox wait.
	ActivationTimeout time.Duration
}

// DurabilityOptions configures read/write durability shortcuts and write-behind
// concurrency bounds.
type DurabilityOptions struct {
	// OpenFresh skips eager _do_requests baseline upload on empty actors.
	OpenFresh bool
	// LeaseBoundedReads permits clean read-only groups to skip Validate GETs while the lease holds.
	LeaseBoundedReads bool
	// MaxDirtyActors bounds simultaneously dirty write-behind actors per pod.
	MaxDirtyActors int
}

// ObservabilityOptions selects one runtime's logging, metrics and tracing. Nil
// fields use the process-wide defaults, which the runtime never replaces.
//
// Runtimes sharing a Registerer share collectors, so their counters add up and
// their gauges overwrite each other. Give each runtime its own registry, or
// wrap a shared one with prometheus.WrapRegistererWith and a runtime label.
type ObservabilityOptions struct {
	// Logger receives background failures. It defaults to slog.Default.
	Logger *slog.Logger
	// MetricsRegisterer defaults to prometheus.DefaultRegisterer.
	MetricsRegisterer prometheus.Registerer
	// TracerProvider defaults to the global OpenTelemetry provider.
	TracerProvider trace.TracerProvider
	// Propagator defaults to the global OpenTelemetry propagator.
	Propagator propagation.TextMapPropagator
}

// Options configures actor admission, caching, durability, and eviction.
type Options struct {
	Dir          string
	BucketPrefix string
	GroupWindow  time.Duration
	Cache        CacheOptions
	Admission    AdmissionOptions
	Durability   DurabilityOptions
	Eviction     EvictionConfig
	// Observability selects the logger, metrics registerer and tracing.
	Observability ObservabilityOptions
	// OnEffectError observes failed best-effort callbacks, not admission failures.
	OnEffectError func(Key, error)
}

func (o *Options) defaults() {
	if o.BucketPrefix == "" {
		o.BucketPrefix = "v1/"
	}
	if o.Cache.MaxActors == 0 {
		o.Cache.MaxActors = 256
	}
	if o.Cache.MaxOpenDBs == 0 {
		o.Cache.MaxOpenDBs = o.Cache.MaxActors
	}
	if o.Cache.IdleDBClose == 0 {
		o.Cache.IdleDBClose = 15 * time.Second
	}
	if o.Cache.IdleEvict == 0 {
		o.Cache.IdleEvict = 2 * o.Cache.IdleDBClose
	}
	if o.Cache.DiskHigh == 0 {
		o.Cache.DiskHigh = 7 << 30
	}
	if o.Cache.DiskLow == 0 {
		o.Cache.DiskLow = o.Cache.DiskHigh / 7 * 5
	}
	if o.Cache.GrowthReserveBytes == 0 {
		o.Cache.GrowthReserveBytes = 32 << 20
	} else if o.Cache.GrowthReserveBytes < 2<<20 {
		o.Cache.GrowthReserveBytes = 2 << 20
	} else if o.Cache.GrowthReserveBytes > 32<<20 {
		o.Cache.GrowthReserveBytes = 32 << 20
	}
	if o.Admission.MaxRequests == 0 {
		o.Admission.MaxRequests = 128
	}
	if o.Admission.MaxStreams == 0 {
		o.Admission.MaxStreams = 256
	}
	if o.Admission.MaxBytes == 0 {
		o.Admission.MaxBytes = DefaultMaxBytes
	}
	if o.Admission.MaxTotalBytes == 0 {
		o.Admission.MaxTotalBytes = 128 << 20
	}
	if o.Admission.MaxWait == 0 {
		o.Admission.MaxWait = 5 * time.Second
	}
	if o.Admission.MaxPendingAge == 0 {
		o.Admission.MaxPendingAge = 30 * time.Second
	}
	if o.Admission.ActivationTimeout == 0 {
		o.Admission.ActivationTimeout = 15 * time.Minute
	}
	if o.Eviction.Policy == "" {
		o.Eviction.Policy = eviction.PolicyAdaptive
	}
	d := eviction.DefaultConfig()
	if o.Eviction.MemLowPct == 0 && o.Eviction.MemHighPct == 0 {
		o.Eviction.MemLowPct, o.Eviction.MemHighPct = d.MemLowPct, d.MemHighPct
	}
	if o.Eviction.FDLowPct == 0 && o.Eviction.FDHighPct == 0 {
		o.Eviction.FDLowPct, o.Eviction.FDHighPct = d.FDLowPct, d.FDHighPct
	}
	if o.Eviction.DiskLowPct == 0 && o.Eviction.DiskHighPct == 0 {
		o.Eviction.DiskLowPct, o.Eviction.DiskHighPct = d.DiskLowPct, d.DiskHighPct
	}
	if o.Eviction.SampleK == 0 {
		o.Eviction.SampleK = d.SampleK
	}
}

var errInvalidOptions = errors.New("invalid actor configuration")

// Validate checks option limits after applying defaults.
func (o Options) Validate() error {
	o.defaults()
	if o.GroupWindow < 0 || o.GroupWindow > 20*time.Millisecond ||
		o.Cache.MaxActors < 1 || o.Admission.MaxRequests < 1 || o.Admission.MaxStreams < 1 ||
		o.Admission.MaxBytes < 1 || o.Admission.MaxTotalBytes < 1 ||
		o.Cache.MaxOpenDBs < 1 || o.Cache.IdleDBClose <= 0 || o.Cache.IdleEvict <= o.Cache.IdleDBClose ||
		o.Cache.DiskHigh < maxWorkingSet || o.Cache.DiskLow < 1 || o.Cache.DiskLow >= o.Cache.DiskHigh ||
		o.Admission.MaxWait <= 0 || o.Admission.MaxPendingAge <= o.GroupWindow || o.Admission.ActivationTimeout <= 0 ||
		o.Eviction.MaxConcurrentRestores < 0 ||
		!eviction.ValidPolicy(o.Eviction.Policy) || !o.Eviction.toInternal().Valid() {
		return errInvalidOptions
	}
	return nil
}
