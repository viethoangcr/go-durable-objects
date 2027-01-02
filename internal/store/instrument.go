package store

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"io"
	"sync/atomic"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

// Counts snapshots logical object-store operations and bytes transferred.
type Counts struct {
	Gets, Puts, Lists, Deletes uint64
	BytesRead, BytesWritten    uint64
}

var (
	_ Store                  = (*InstrumentedStore)(nil)
	_ Opener                 = (*InstrumentedStore)(nil)
	_ RangeOpener            = (*InstrumentedStore)(nil)
	_ VerifiedSnapshotPutter = (*InstrumentedStore)(nil)
)

// InstrumentedStore wraps a Store with Prometheus metrics and atomic counters.
type InstrumentedStore struct {
	provider string
	inner    Store
	tel      *telemetry.Telemetry

	gets, puts, lists, deletes atomic.Uint64
	bytesRead, bytesWritten    atomic.Uint64
}

// Instrumented wraps s with bounded-label telemetry and in-process counters.
func Instrumented(provider string, s Store) *InstrumentedStore {
	if s == nil {
		return nil
	}
	if inst, ok := s.(*InstrumentedStore); ok {
		return inst
	}
	if provider == "" {
		provider = "unknown"
	}
	return &InstrumentedStore{provider: provider, inner: s, tel: telemetry.Detached()}
}

// SetTelemetry selects the runtime that receives metrics. Call it before the
// store is used.
func (s *InstrumentedStore) SetTelemetry(t *telemetry.Telemetry) {
	s.tel = cmp.Or(t, telemetry.Detached())
}

// Unwrap returns the underlying Store.
func (s *InstrumentedStore) Unwrap() Store { return s.inner }

// Counts returns a snapshot of the recorded operations and transferred bytes.
func (s *InstrumentedStore) Counts() Counts {
	return Counts{
		Gets:         s.gets.Load(),
		Puts:         s.puts.Load(),
		Lists:        s.lists.Load(),
		Deletes:      s.deletes.Load(),
		BytesRead:    s.bytesRead.Load(),
		BytesWritten: s.bytesWritten.Load(),
	}
}

func (s *InstrumentedStore) record(ctx context.Context, op string, start time.Time, err error, outcome string) {
	if outcome == "" {
		outcome = outcomeOf(err)
	}
	purpose := telemetry.Purpose(ctx)
	s.tel.StoreRequests.WithLabelValues(s.provider, op, purpose, outcome).Inc()
	s.tel.StoreDuration.WithLabelValues(s.provider, op, outcome).Observe(time.Since(start).Seconds())
	if src, ok := s.inner.(ClockSkewSource); ok {
		if skew, ok := src.ClockSkew(); ok {
			s.tel.ClockSkew.Set(skew.Seconds())
		}
	}
}

func outcomeOf(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, ErrNotFound):
		return "not_found"
	case errors.Is(err, ErrThrottled):
		return "throttled"
	case errors.Is(err, ErrOutcomeUnknown):
		return "unknown"
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return "canceled"
	default:
		return "error"
	}
}

// Get records a GET operation and bytes read.
func (s *InstrumentedStore) Get(ctx context.Context, key string) ([]byte, string, error) {
	start := time.Now()
	s.gets.Add(1)
	body, v, err := s.inner.Get(ctx, key)
	if err == nil {
		n := uint64(len(body))
		s.bytesRead.Add(n)
		s.tel.StoreBytes.WithLabelValues(s.provider, "read", telemetry.Purpose(ctx)).Add(float64(n))
	}
	s.record(ctx, "get", start, err, "")
	return body, v, err
}

// Open streams a GET. If the underlying store is not an Opener, it buffers the
// object through Get.
func (s *InstrumentedStore) Open(ctx context.Context, key string) (io.ReadCloser, string, error) {
	st, ok := s.inner.(Opener)
	if !ok {
		body, v, err := s.Get(ctx, key)
		if err != nil {
			return nil, "", err
		}
		return io.NopCloser(bytes.NewReader(body)), v, nil
	}
	start := time.Now()
	s.gets.Add(1)
	r, v, err := st.Open(ctx, key)
	s.record(ctx, "get", start, err, "")
	if err != nil {
		return nil, "", err
	}
	return &countingReader{ReadCloser: r, s: s, purpose: telemetry.Purpose(ctx)}, v, nil
}

// SupportsRange reports whether the wrapped store supports bounded byte-range reads.
func (s *InstrumentedStore) SupportsRange() bool {
	_, ok := s.inner.(RangeOpener)
	return ok
}

// OpenRange streams a bounded byte range when supported by the underlying store.
func (s *InstrumentedStore) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	ro, ok := s.inner.(RangeOpener)
	if !ok {
		return nil, ErrRangeUnsupported
	}
	start := time.Now()
	s.gets.Add(1)
	r, err := ro.OpenRange(ctx, key, offset, length)
	s.record(ctx, "get", start, err, "")
	if err != nil {
		return nil, err
	}
	return &countingReader{ReadCloser: r, s: s, purpose: telemetry.Purpose(ctx)}, nil
}

type countingReader struct {
	io.ReadCloser
	s       *InstrumentedStore
	purpose string
}

func (r *countingReader) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	if n > 0 {
		u := uint64(n)
		r.s.bytesRead.Add(u)
		r.s.tel.StoreBytes.WithLabelValues(r.s.provider, "read", r.purpose).Add(float64(u))
	}
	return n, err
}

// PutIfAbsent records a create-only conditional PUT.
func (s *InstrumentedStore) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	start := time.Now()
	s.puts.Add(1)
	n := uint64(len(body))
	s.bytesWritten.Add(n)
	s.tel.StoreBytes.WithLabelValues(s.provider, "write", telemetry.Purpose(ctx)).Add(float64(n))
	v, ok, err := s.inner.PutIfAbsent(ctx, key, body)
	outcome := ""
	if err == nil && !ok {
		outcome = "conflict"
	}
	s.record(ctx, "put_absent", start, err, outcome)
	return v, ok, err
}

// PutIfMatch records a guarded conditional PUT.
func (s *InstrumentedStore) PutIfMatch(ctx context.Context, key string, body []byte, version string) (string, bool, error) {
	start := time.Now()
	s.puts.Add(1)
	n := uint64(len(body))
	s.bytesWritten.Add(n)
	s.tel.StoreBytes.WithLabelValues(s.provider, "write", telemetry.Purpose(ctx)).Add(float64(n))
	v, ok, err := s.inner.PutIfMatch(ctx, key, body, version)
	outcome := ""
	if err == nil && !ok {
		outcome = "conflict"
	}
	s.record(ctx, "put_match", start, err, outcome)
	return v, ok, err
}

// PutSnapshot records a create-only streaming snapshot upload.
func (s *InstrumentedStore) PutSnapshot(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	start := time.Now()
	s.puts.Add(1)
	if size > 0 {
		s.bytesWritten.Add(uint64(size))
		s.tel.StoreBytes.WithLabelValues(s.provider, "write", telemetry.Purpose(ctx)).Add(float64(size))
	}
	applied, err := s.inner.PutSnapshot(ctx, key, body, size)
	outcome := ""
	if err == nil && !applied {
		outcome = "conflict"
	}
	s.record(ctx, "put_snapshot", start, err, outcome)
	return applied, err
}

// PutSnapshotVerified forwards to VerifiedSnapshotPutter when supported, or
// delegates to PutSnapshot with verified=false so callers read back to verify.
func (s *InstrumentedStore) PutSnapshotVerified(ctx context.Context, key string, body io.ReadSeeker, size int64, sha256Hex string) (bool, bool, error) {
	vp, ok := s.inner.(VerifiedSnapshotPutter)
	if !ok {
		applied, err := s.PutSnapshot(ctx, key, body, size)
		return applied, false, err
	}
	start := time.Now()
	s.puts.Add(1)
	if size > 0 {
		s.bytesWritten.Add(uint64(size))
		s.tel.StoreBytes.WithLabelValues(s.provider, "write", telemetry.Purpose(ctx)).Add(float64(size))
	}
	applied, verified, err := vp.PutSnapshotVerified(ctx, key, body, size, sha256Hex)
	outcome := ""
	if err == nil && !applied {
		outcome = "conflict"
	}
	s.record(ctx, "put_snapshot", start, err, outcome)
	if verified {
		s.gets.Add(1) // HeadObject verification
	}
	return applied, verified, err
}

// List records a LIST operation.
func (s *InstrumentedStore) List(ctx context.Context, prefix string) ([]ObjectMeta, error) {
	start := time.Now()
	s.lists.Add(1)
	items, err := s.inner.List(ctx, prefix)
	s.record(ctx, "list", start, err, "")
	return items, err
}

// Walk records a prefix walk as one LIST operation.
func (s *InstrumentedStore) Walk(ctx context.Context, prefix string, visit func(ObjectMeta) error) error {
	start := time.Now()
	s.lists.Add(1)
	err := s.inner.Walk(ctx, prefix, visit)
	s.record(ctx, "walk", start, err, "")
	return err
}

// DeleteImmutable records an exact-key immutable deletion.
func (s *InstrumentedStore) DeleteImmutable(ctx context.Context, key string) error {
	start := time.Now()
	s.deletes.Add(1)
	err := s.inner.DeleteImmutable(ctx, key)
	s.record(ctx, "delete", start, err, "")
	return err
}

// ContentionPause forwards provider-specific settle backoff when supported.
func (s *InstrumentedStore) ContentionPause() time.Duration {
	if p, ok := s.inner.(ContentionPauser); ok {
		return p.ContentionPause()
	}
	return 0
}

// ClockSkew forwards passive HTTP Date skew observations when supported.
func (s *InstrumentedStore) ClockSkew() (time.Duration, bool) {
	if src, ok := s.inner.(ClockSkewSource); ok {
		return src.ClockSkew()
	}
	return 0, false
}
