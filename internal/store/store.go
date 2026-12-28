// Package store defines the conditional object storage protocol. Keys are
// relative to the configured, versioned bucket prefix.
package store

import (
	"context"
	"errors"
	"io"
	"strings"
	"time"
)

var (
	ErrNotFound       = errors.New("object not found")
	ErrOutcomeUnknown = errors.New("write may have been applied")
	ErrGuardLost      = errors.New("conditional write guard no longer holds")
	// ErrThrottled alone means a write was not applied. Joined with
	// ErrOutcomeUnknown, the write may have been.
	ErrThrottled = errors.New("object store throttled")
	ErrStopWalk  = errors.New("stop walk")
)

// ContentionPauser optionally provides a provider-specific retry pause when a
// conditional write's guard still matches after an ambiguous failure.
type ContentionPauser interface {
	ContentionPause() time.Duration
}

// ClockSkewSource optionally reports passively observed local-minus-store
// clock skew from HTTP Date response headers.
type ClockSkewSource interface {
	ClockSkew() (time.Duration, bool)
}

// Compacted snapshots allow the entire 1 GiB DB plus LTX framing and index.
const MaxBatchBytes = 16 << 20
const MaxSnapshotBytes = 1152 << 20

type ObjectMeta struct {
	Key          string
	Size         int64
	LastModified time.Time
}

// Store provides strongly consistent reads and conditional mutations. Get
// returns ErrNotFound for an absent key. Versions are opaque content tokens:
// mutable bodies must contain a fresh transition ID even when returning to a
// previous logical state. Only retries of one transition may reuse its bytes.
// A rejected precondition returns false, nil; a lost write response must
// preserve ErrOutcomeUnknown. List and Walk include all pages; List may return
// them in any order.
type Store interface {
	Get(ctx context.Context, key string) (body []byte, version string, err error)
	PutIfAbsent(ctx context.Context, key string, body []byte) (version string, applied bool, err error)
	PutIfMatch(ctx context.Context, key string, body []byte, version string) (newVersion string, applied bool, err error)
	List(ctx context.Context, prefix string) ([]ObjectMeta, error)
	// Walk visits each object. ErrStopWalk from visit ends the walk without an
	// error.
	Walk(ctx context.Context, prefix string, visit func(ObjectMeta) error) error
	// DeleteImmutable deletes one immutable object: a data/do/ key, an alarm
	// hint or a drain notice. Provider adapters refuse every other key. A
	// missing key is not an error.
	DeleteImmutable(ctx context.Context, key string) error
	// PutSnapshot creates key from body. It returns false if the key exists.
	PutSnapshot(ctx context.Context, key string, body io.ReadSeeker, size int64) (applied bool, err error)
}

// Opener is optional: streaming reads. Without it, callers use Get.
type Opener interface {
	Open(ctx context.Context, key string) (io.ReadCloser, string, error)
}

func validVersion(v string) bool {
	return v != "" && v != "*" && strings.TrimSpace(v) == v
}
