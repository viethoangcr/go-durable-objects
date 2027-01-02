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
	// ErrNotFound means the key has no object.
	ErrNotFound = errors.New("object not found")
	// ErrOutcomeUnknown means a write may or may not have been applied.
	ErrOutcomeUnknown = errors.New("write may have been applied")
	// ErrGuardLost means the object changed, perhaps by our own unconfirmed write.
	ErrGuardLost = errors.New("conditional write guard no longer holds")
	// ErrThrottled alone means a write was not applied. Joined with
	// ErrOutcomeUnknown, the write may have been.
	ErrThrottled = errors.New("object store throttled")
	// ErrStopWalk ends a Walk early without an error.
	ErrStopWalk = errors.New("stop walk")
	// ErrRangeUnsupported indicates a store backend does not support byte-range reads.
	ErrRangeUnsupported = errors.New("range reads not supported")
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

// MaxBatchBytes bounds one published batch.
const MaxBatchBytes = 16 << 20

// MaxSnapshotBytes allows the entire 1 GiB database plus LTX framing and index.
const MaxSnapshotBytes = 1152 << 20

// ObjectMeta describes one listed object.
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
	// DeleteImmutable deletes one immutable object, whose key is Deletable.
	// Provider adapters refuse every other key. A missing key is not an error.
	DeleteImmutable(ctx context.Context, key string) error
	// PutSnapshot creates key from body. It returns false if the key exists.
	PutSnapshot(ctx context.Context, key string, body io.ReadSeeker, size int64) (applied bool, err error)
}

// Opener is optional: streaming reads. Without it, callers use Get.
type Opener interface {
	Open(ctx context.Context, key string) (io.ReadCloser, string, error)
}

// RangeOpener is optional: bounded byte-range reads for parallel snapshot restore.
type RangeOpener interface {
	OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error)
}

// VerifiedSnapshotPutter is optional: uploads a snapshot with a server-verified
// SHA-256 checksum (avoiding a full read-back download when verified is true).
type VerifiedSnapshotPutter interface {
	PutSnapshotVerified(ctx context.Context, key string, body io.ReadSeeker, size int64, sha256Hex string) (applied, verified bool, err error)
}

func validVersion(v string) bool {
	return v != "" && v != "*" && strings.TrimSpace(v) == v
}
