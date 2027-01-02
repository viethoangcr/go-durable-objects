// Package actor runs registered Go handlers as serialized, transactional
// SQLite turns. Handlers must not perform external I/O inside the turn.
package actor

import (
	"context"
	"database/sql"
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
	ErrInvalid = errors.New("actor: invalid request or missing idempotency key")
	// ErrNotFound reports an unknown namespace, actor or method.
	ErrNotFound = errors.New("actor: unknown namespace or method")
	// ErrConflict reports an idempotency key reused for another request.
	ErrConflict = errors.New("actor: idempotency key used for another request")
	// ErrOverloaded reports admission or storage pressure; retry with backoff.
	ErrOverloaded = errors.New("actor: overloaded")
	// ErrMigration reports that the actor's pending migrations failed. The turn
	// was rolled back and the key was not recorded.
	ErrMigration = errors.New("actor: schema migration failed")
	// ErrStorageFull reports that the actor needs more space than it may use:
	// 1 GiB in total, its growth step in one turn, or the pod's whole disk
	// budget. The turn was rolled back and the key was not recorded. Do not
	// retry until the actor's data shrinks or the turn writes less.
	ErrStorageFull = errors.New("actor: storage is full")
	// ErrUnavailable reports a failed or ambiguous operation.
	ErrUnavailable = errors.New("actor: unavailable; outcome may be unknown")
	// ErrUnauthenticated reports a missing, invalid or expired caller identity.
	// It is for AuthOptions hooks. Method handlers must not return it: the turn
	// rolls back and the caller sees a handler failure.
	ErrUnauthenticated = errors.New("actor: unauthenticated")
	// ErrForbidden reports an operation the caller may not perform. Like
	// ErrUnauthenticated, it is for AuthOptions hooks, not method handlers.
	ErrForbidden = errors.New("actor: operation not permitted")
	// ErrMoved reports a route or owner change before admission.
	ErrMoved = errors.New("actor: moved before admission")
)

// Request is one invocation of an actor method.
type Request = actorv1.InvokeRequest

// Response is the serialized result of an actor method.
type Response = actorv1.InvokeResponse

// SQL is the transaction of one handler turn. It has no commit, rollback or
// connection access: the runtime commits when the handler succeeds.
type SQL struct{ tx sqlite.Tx }

// ExecContext runs a statement that returns no rows.
func (s SQL) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return s.tx.ExecContext(ctx, query, args...)
}

// QueryContext runs a query. Close the rows before the handler returns.
func (s SQL) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return s.tx.QueryContext(ctx, query, args...)
}

// QueryRowContext runs a query expected to return at most one row.
func (s SQL) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return s.tx.QueryRowContext(ctx, query, args...)
}

// DefaultMaxBytes counts the complete serialized message, not just payload.
const DefaultMaxBytes = 8 << 20

// DefaultIdempotencyWindow is the default Definition.IdempotencyWindow.
const DefaultIdempotencyWindow = 24 * time.Hour

// DefaultDiskHigh is the default CacheOptions.DiskHigh.
const DefaultDiskHigh = 7 << 30

// Key identifies one actor within its namespace.
type Key struct{ Namespace, ID string }

// Registry maps namespaces to immutable definitions. Each migration is an
// append-only SQL script, versioned starting at 1. Names starting _do_ are
// reserved. Do not mutate the registry or methods once the manager starts.
type Registry map[string]Definition

// Definition describes a namespace's migrations, methods, streams and alarm.
type Definition struct {
	Migrations []string
	Methods    map[string]Method
	// Streams enables streams for the namespace. Nil refuses them.
	Streams *StreamConfig
	// Alarm handles due alarms. Without it, Turn.SetAlarm fails.
	Alarm AlarmHandler
	// WriteBehindWindow enables opt-in provisional replies for mutations in this
	// namespace. Zero (default) keeps every reply behind the durable CAS gate.
	WriteBehindWindow time.Duration
	// IdempotencyWindow is how long a write's idempotency key is kept at least.
	// Later keyed writes prune older keys, and a retry with a pruned key runs the
	// write again. Zero means DefaultIdempotencyWindow (24 hours); a negative
	// value keeps keys for the entire generation. Set it above the longest retry
	// of your callers, including queued ones.
	IdempotencyWindow time.Duration
}

// Method routes one method name to its handler and retry semantics.
type Method struct {
	// ReadOnly methods cannot write and need no idempotency key.
	ReadOnly bool
	// Retryable lets the cluster router repeat a call whose outcome is unknown.
	Retryable bool
	// RequireDurable forces the durable CAS gate even in write-behind namespaces.
	RequireDurable bool
	// Handle runs inside the turn. An error rolls the turn back, and a panic also
	// evicts the actor. Both are logged, except errors with a response of their
	// own, such as ErrInvalid.
	Handle       func(context.Context, *Turn, *Request) (*Response, error)
	alarmHint    string // internal only; never selected by an InvokeRequest
	storedSchema bool   // internal reads of _do_ tables: skip pending migrations
}

// Turn is the transaction context passed to one method handler. It must be
// used only for the lifetime of the handler.
type Turn struct {
	SQL          SQL
	effects      []func(context.Context) error
	events       []*Frame
	reserveEvent func(int) bool
	ephemeral    []*Frame
	// hub and reserveEphemeral are nil unless the namespace has streams.
	hub              *streamHub
	reserveEphemeral func(int) bool
	aborted          bool
	alarm            *alarmState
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
	Alarm  string `json:"alarm,omitempty"` // projection of _do_meta
}

// CacheOptions configures actor residency, idle DB closing, and disk budgets.
type CacheOptions struct {
	// MaxActors is how many actors can be resident at once (default 4096, at least 1).
	MaxActors int
	// MaxOpenDBs is how many of them can have an open database (default the lower of
	// 1000 and MaxActors, at least 1). Each uses up to 6 file descriptors.
	MaxOpenDBs int
	// IdleDBClose (default 15s) and IdleEvict (default twice IdleDBClose) are
	// the idle timers of the static eviction policy. Other policies use them
	// only to raise their own idle floors when not under pressure; see
	// EvictionConfig.AbundantEvictAge. IdleEvict must be the greater one.
	IdleDBClose time.Duration
	IdleEvict   time.Duration
	// DiskHigh bounds the bytes reserved for working copies, including restores
	// (default DefaultDiskHigh, at least 2080 MiB). Eviction above it stops at
	// DiskLow (default 5/7 of DiskHigh).
	DiskHigh, DiskLow int64
	// GrowthReserveBytes is the disk reserved at a time for each open database to
	// grow (default 32 MiB; values outside 2 to 32 MiB are clamped).
	GrowthReserveBytes int64
	// RestoreReserveBytes overrides the initial disk reservation per cold restore
	// (0 reserves 16 MiB at Stage 1, or the conservative ltxlog.MaxPages *
	// ltxlog.PageSize with the static eviction policy).
	RestoreReserveBytes int64
}

// AdmissionOptions bounds per-actor and per-pod mailboxes, streams, payload
// bytes, and queueing timeouts.
type AdmissionOptions struct {
	// MaxRequests is how many requests can wait for or run on one actor (default 512).
	MaxRequests int
	// MaxStreams is how many streams the manager serves at once (default 1024).
	MaxStreams int
	// MaxBytes bounds one message, and the pending bytes of one actor (default
	// DefaultMaxBytes).
	MaxBytes int
	// MaxTotalBytes bounds the pending bytes of all actors (default 128 MiB).
	MaxTotalBytes int
	// MaxWait bounds how long a request waits for its turn (default 5s).
	MaxWait time.Duration
	// MaxPendingAge bounds how long a committed turn can wait to be published
	// (default 30s). It must be greater than GroupWindow.
	MaxPendingAge time.Duration
	// ActivationTimeout bounds a cold restore and the maintenance before a write,
	// independently of MaxWait (default 15m).
	ActivationTimeout time.Duration
}

// DurabilityOptions configures read/write durability shortcuts and write-behind
// concurrency bounds.
type DurabilityOptions struct {
	// DisableLeaseBoundedReads makes every clean read revalidate ownership with the
	// publisher. By default such reads rely on the local lease while it holds, except
	// in sessions that do not implement LocalValidator. To revalidate the reads of one
	// method only, set Method.RequireDurable.
	DisableLeaseBoundedReads bool
	// MaxDirtyActors is how many write-behind actors can have unpublished turns at
	// once (0 means no limit). Above it, turns wait for their publication.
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
	// Dir holds the working copies of the databases. It is created if missing and
	// defaults to the system's temporary directory. Nothing in it is reused after a restart.
	Dir string
	// BucketPrefix must be the prefix of the durable store (default "v1/").
	BucketPrefix string
	// GroupWindow delays a commit so that concurrent requests can share it. It
	// defaults to 10ms and is at most 20ms. A negative value disables the delay.
	GroupWindow time.Duration
	Cache       CacheOptions
	Admission   AdmissionOptions
	Durability  DurabilityOptions
	Eviction    EvictionConfig
	// Observability selects the logger, metrics registerer and tracing.
	Observability ObservabilityOptions
	// OnEffectError observes failed AfterCommit callbacks, not admission failures.
	// Without it, their errors are logged. Panics are always logged.
	OnEffectError func(Key, error)
}

func (o *Options) defaults() {
	if o.BucketPrefix == "" {
		o.BucketPrefix = "v1/"
	}
	if o.GroupWindow == 0 {
		o.GroupWindow = 10 * time.Millisecond
	} else if o.GroupWindow < 0 {
		o.GroupWindow = -1
	}
	if o.Cache.MaxActors == 0 {
		o.Cache.MaxActors = 4096
	}
	if o.Cache.MaxOpenDBs == 0 {
		o.Cache.MaxOpenDBs = min(1000, o.Cache.MaxActors)
	}
	if o.Cache.IdleDBClose == 0 {
		o.Cache.IdleDBClose = 15 * time.Second
	}
	if o.Cache.IdleEvict == 0 {
		o.Cache.IdleEvict = 2 * o.Cache.IdleDBClose
	}
	if o.Cache.DiskHigh == 0 {
		o.Cache.DiskHigh = DefaultDiskHigh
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
		o.Admission.MaxRequests = 512
	}
	if o.Admission.MaxStreams == 0 {
		o.Admission.MaxStreams = 1024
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
	e := o.Eviction.toInternal()
	e.Defaults()
	o.Eviction.MemLowPct, o.Eviction.MemHighPct = e.MemLowPct, e.MemHighPct
	o.Eviction.FDLowPct, o.Eviction.FDHighPct = e.FDLowPct, e.FDHighPct
	o.Eviction.DiskLowPct, o.Eviction.DiskHighPct = e.DiskLowPct, e.DiskHighPct
	o.Eviction.SampleK = e.SampleK
}
