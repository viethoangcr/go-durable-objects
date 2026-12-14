// Package actor runs registered Go handlers as serialized, transactional
// SQLite turns. Handlers must not perform external I/O inside the turn.
package actor

import (
	"context"
	"errors"
	"time"

	"github.com/superfly/ltx"
	"github.com/viethoangcr/go-durable-objects/internal/sqlite"
	actorv1 "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
)

var (
	ErrInvalid     = errors.New("invalid request or missing idempotency key")
	ErrNotFound    = errors.New("unknown namespace or method")
	ErrConflict    = errors.New("idempotency key used for another request")
	ErrOverloaded  = errors.New("actor overloaded")
	ErrUnavailable = errors.New("actor unavailable; outcome may be unknown")
	ErrMoved       = errors.New("actor moved before admission")
)

type Request = actorv1.InvokeRequest
type Response = actorv1.InvokeResponse
type SQL = sqlite.Tx

// DefaultMaxBytes counts the complete serialized message, not just payload.
const DefaultMaxBytes = 8 << 20

type Key struct{ Namespace, ID string }

// Registry maps namespaces to immutable definitions. Each migration is an
// append-only SQL script, versioned starting at 1. Names starting _do_ are
// reserved. Do not mutate the registry or methods once the manager starts.
type Registry map[string]Definition

type Definition struct {
	Migrations []string
	Methods    map[string]Method
	Streams    *StreamConfig
	Alarm      AlarmHandler
}

type Method struct {
	ReadOnly  bool
	Retryable bool
	Handle    func(context.Context, *Turn, *Request) (*Response, error)
	alarmHint string // internal only; never selected by an InvokeRequest
}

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

// Session.Publish must atomically advance the expected head after staging an
// immutable LTX. Validate fences strong reads. Errors, including ambiguous
// results, invalidate the session. Return ErrOverloaded only for a definite
// rejection before commit. Methods must honor cancellation.
type Session interface {
	Publish(ctx context.Context, base, next Head, data []byte) error
	Validate(ctx context.Context, expected Head) error
	Close(ctx context.Context) error
}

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
}
