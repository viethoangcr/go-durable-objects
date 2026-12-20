// Package actor runs registered Go handlers as serialized, transactional
// SQLite turns. Handlers must not perform external I/O inside the turn.
package actor

import (
	"context"
	"errors"
	"time"

	"github.com/superfly/ltx"
	"github.com/viethoangcr/go-durable-objects/internal/eviction"
	"github.com/viethoangcr/go-durable-objects/internal/sqlite"
	actorv1 "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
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

// Definition describes a namespace's migrations, methods, streams and alarm.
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
}

// Method routes one method name to its handler and retry semantics.
type Method struct {
	ReadOnly         bool
	Retryable        bool
	LeaseBoundedRead bool // allow serving clean reads under local lease without Validate GET
	RequireDurable   bool // force durable CAS gate even in write-behind namespaces
	Handle           func(context.Context, *Turn, *Request) (*Response, error)
	alarmHint        string // internal only; never selected by an InvokeRequest
}

// Turn is the transaction context passed to one method handler. It must be
// used only for the lifetime of the handler.
type Turn struct {
	SQL          SQL
	effects      []func(context.Context) error
	events       []*Frame
	reserveEvent func(int) bool
	aborted      bool
	alarm        *alarmState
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

// Options configures actor admission, caching and disk budgets.
type Options struct {
	Dir          string
	BucketPrefix string
	GroupWindow  time.Duration
	MaxActors    int
	MaxOpenDBs   int
	IdleDBClose  time.Duration
	IdleEvict    time.Duration
	// DiskHigh and DiskLow bound reserved working-copy bytes, including restores.
	DiskHigh, DiskLow int64
	MaxRequests       int
	MaxStreams        int
	MaxBytes          int
	MaxTotalBytes     int
	MaxWait           time.Duration
	MaxPendingAge     time.Duration
	// ActivationTimeout bounds cold restore independently of mailbox wait.
	ActivationTimeout time.Duration
	// OpenFresh skips eager _do_requests baseline upload on empty actors.
	OpenFresh bool
	// LeaseBoundedReads permits clean read-only groups to skip Validate GETs while the lease holds.
	LeaseBoundedReads bool
	// MaxDirtyActors bounds simultaneously dirty write-behind actors per pod.
	MaxDirtyActors int
	// GrowthReserveBytes sets per-actor SQLite growth reservation step ([2 MiB, 32 MiB]).
	GrowthReserveBytes int64
	// RestoreReserveBytes overrides the initial disk reservation per cold restore
	// (0 keeps the conservative ltxlog.MaxPages * ltxlog.PageSize default in
	// static mode, or 16 MiB Stage-1 default in non-static eviction modes).
	RestoreReserveBytes int64
	// MaxConcurrentRestores bounds simultaneous Stage-1 cold activations in
	// non-static eviction modes (0 defaults to max(16, MaxOpenDBs/4) for
	// non-static policies and unlimited in static mode).
	MaxConcurrentRestores int
	// EvictionPolicy selects the idle-actor eviction algorithm: "static" (default),
	// "adaptive" (alias for "cost_wtinylfu"), "sieve", "s3fifo", "wtinylfu",
	// "hyperbolic", "gdsf", "cost_s3fifo", or "cost_wtinylfu".
	EvictionPolicy string
	// Eviction tunes pressure watermarks and sampling for non-static eviction policies.
	Eviction EvictionConfig
	// OnEffectError observes failed best-effort callbacks, not admission failures.
	OnEffectError func(Key, error)
}

func (o *Options) defaults() {
	if o.BucketPrefix == "" {
		o.BucketPrefix = "v1/"
	}
	if o.MaxActors == 0 {
		o.MaxActors = 256
	}
	if o.MaxOpenDBs == 0 {
		o.MaxOpenDBs = o.MaxActors
	}
	if o.IdleDBClose == 0 {
		o.IdleDBClose = 15 * time.Second
	}
	if o.IdleEvict == 0 {
		o.IdleEvict = 2 * o.IdleDBClose
	}
	if o.DiskHigh == 0 {
		o.DiskHigh = 7 << 30
	}
	if o.DiskLow == 0 {
		o.DiskLow = o.DiskHigh / 7 * 5
	}
	if o.GrowthReserveBytes == 0 {
		o.GrowthReserveBytes = 32 << 20
	} else if o.GrowthReserveBytes < 2<<20 {
		o.GrowthReserveBytes = 2 << 20
	} else if o.GrowthReserveBytes > 32<<20 {
		o.GrowthReserveBytes = 32 << 20
	}
	if o.MaxRequests == 0 {
		o.MaxRequests = 128
	}
	if o.MaxStreams == 0 {
		o.MaxStreams = 256
	}
	if o.MaxBytes == 0 {
		o.MaxBytes = DefaultMaxBytes
	}
	if o.MaxTotalBytes == 0 {
		o.MaxTotalBytes = 128 << 20
	}
	if o.MaxWait == 0 {
		o.MaxWait = 5 * time.Second
	}
	if o.MaxPendingAge == 0 {
		o.MaxPendingAge = 30 * time.Second
	}
	if o.ActivationTimeout == 0 {
		o.ActivationTimeout = 15 * time.Minute
	}
	if o.EvictionPolicy == "" {
		o.EvictionPolicy = eviction.PolicyStatic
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
