package store

import (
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

// InstrumentedStore wraps a Store with Prometheus metrics and atomic counters.
type InstrumentedStore struct {
	provider string
	inner    Store

	gets, puts, lists, deletes uint64
	bytesRead, bytesWritten    uint64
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
	return &InstrumentedStore{provider: provider, inner: s}
}

// Unwrap returns the underlying Store.
func (s *InstrumentedStore) Unwrap() Store { return s.inner }

// Counts returns a snapshot of the recorded operations and transferred bytes.
func (s *InstrumentedStore) Counts() Counts {
	return Counts{
		Gets:         atomic.LoadUint64(&s.gets),
		Puts:         atomic.LoadUint64(&s.puts),
		Lists:        atomic.LoadUint64(&s.lists),
		Deletes:      atomic.LoadUint64(&s.deletes),
		BytesRead:    atomic.LoadUint64(&s.bytesRead),
		BytesWritten: atomic.LoadUint64(&s.bytesWritten),
	}
}

func (s *InstrumentedStore) record(ctx context.Context, op string, start time.Time, err error, outcome string) {
	if outcome == "" {
		outcome = outcomeOf(err)
	}
	purpose := telemetry.Purpose(ctx)
	telemetry.StoreRequests.WithLabelValues(s.provider, op, purpose, outcome).Inc()
	telemetry.StoreDuration.WithLabelValues(s.provider, op, outcome).Observe(time.Since(start).Seconds())
	if src, ok := s.inner.(ClockSkewSource); ok {
		if skew, ok := src.ClockSkew(); ok {
			telemetry.ClockSkew.Set(skew.Seconds())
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
	atomic.AddUint64(&s.gets, 1)
	body, v, err := s.inner.Get(ctx, key)
	if err == nil {
		n := uint64(len(body))
		atomic.AddUint64(&s.bytesRead, n)
		telemetry.StoreBytes.WithLabelValues(s.provider, "read", telemetry.Purpose(ctx)).Add(float64(n))
	}
	s.record(ctx, "get", start, err, "")
	return body, v, err
}

// Open forwards streaming GETs when supported by the underlying store.
func (s *InstrumentedStore) Open(ctx context.Context, key string) (io.ReadCloser, string, error) {
	type opener interface {
		Open(context.Context, string) (io.ReadCloser, string, error)
	}
	st, ok := s.inner.(opener)
	if !ok {
		return nil, "", errors.New("store lacks streaming read support")
	}
	start := time.Now()
	atomic.AddUint64(&s.gets, 1)
	r, v, err := st.Open(ctx, key)
	s.record(ctx, "get", start, err, "")
	if err != nil {
		return nil, "", err
	}
	return &countingReader{ReadCloser: r, s: s, purpose: telemetry.Purpose(ctx)}, v, nil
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
		atomic.AddUint64(&r.s.bytesRead, u)
		telemetry.StoreBytes.WithLabelValues(r.s.provider, "read", r.purpose).Add(float64(u))
	}
	return n, err
}

// PutIfAbsent records a create-only conditional PUT.
func (s *InstrumentedStore) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	start := time.Now()
	atomic.AddUint64(&s.puts, 1)
	n := uint64(len(body))
	atomic.AddUint64(&s.bytesWritten, n)
	telemetry.StoreBytes.WithLabelValues(s.provider, "write", telemetry.Purpose(ctx)).Add(float64(n))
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
	atomic.AddUint64(&s.puts, 1)
	n := uint64(len(body))
	atomic.AddUint64(&s.bytesWritten, n)
	telemetry.StoreBytes.WithLabelValues(s.provider, "write", telemetry.Purpose(ctx)).Add(float64(n))
	v, ok, err := s.inner.PutIfMatch(ctx, key, body, version)
	outcome := ""
	if err == nil && !ok {
		outcome = "conflict"
	}
	s.record(ctx, "put_match", start, err, outcome)
	return v, ok, err
}

// PutSnapshot forwards streaming snapshot uploads when supported.
func (s *InstrumentedStore) PutSnapshot(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	type snapshotter interface {
		PutSnapshot(context.Context, string, io.ReadSeeker, int64) (bool, error)
	}
	st, ok := s.inner.(snapshotter)
	if !ok {
		return false, errors.New("store lacks streaming snapshot support")
	}
	start := time.Now()
	atomic.AddUint64(&s.puts, 1)
	if size > 0 {
		atomic.AddUint64(&s.bytesWritten, uint64(size))
		telemetry.StoreBytes.WithLabelValues(s.provider, "write", telemetry.Purpose(ctx)).Add(float64(size))
	}
	applied, err := st.PutSnapshot(ctx, key, body, size)
	outcome := ""
	if err == nil && !applied {
		outcome = "conflict"
	}
	s.record(ctx, "put_snapshot", start, err, outcome)
	return applied, err
}

// PutBlob forwards streaming sidecar blob uploads when supported.
func (s *InstrumentedStore) PutBlob(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	type blobPutter interface {
		PutBlob(context.Context, string, io.ReadSeeker, int64) (bool, error)
	}
	st, ok := s.inner.(blobPutter)
	if !ok {
		if _, ok := ParseBlobKey(key); !ok || size < 0 || size > MaxBatchBytes {
			return false, errors.New("invalid blob or store lacks streaming blob support")
		}
		if _, err := body.Seek(0, io.SeekStart); err != nil {
			return false, err
		}
		data, err := io.ReadAll(io.LimitReader(body, size+1))
		if err != nil {
			return false, err
		}
		if int64(len(data)) != size {
			return false, errors.New("blob size mismatch")
		}
		_, applied, err := s.PutIfAbsent(ctx, key, data)
		return applied, err
	}
	start := time.Now()
	atomic.AddUint64(&s.puts, 1)
	if size > 0 {
		atomic.AddUint64(&s.bytesWritten, uint64(size))
		telemetry.StoreBytes.WithLabelValues(s.provider, "write", telemetry.Purpose(ctx)).Add(float64(size))
	}
	applied, err := st.PutBlob(ctx, key, body, size)
	outcome := ""
	if err == nil && !applied {
		outcome = "conflict"
	}
	s.record(ctx, "put_blob", start, err, outcome)
	return applied, err
}

// List records a LIST operation.
func (s *InstrumentedStore) List(ctx context.Context, prefix string) ([]ObjectMeta, error) {
	start := time.Now()
	atomic.AddUint64(&s.lists, 1)
	items, err := s.inner.List(ctx, prefix)
	s.record(ctx, "list", start, err, "")
	return items, err
}

// Walk forwards prefix walking when supported by the underlying store.
func (s *InstrumentedStore) Walk(ctx context.Context, prefix string, visit func(ObjectMeta) error) error {
	type walker interface {
		Walk(context.Context, string, func(ObjectMeta) error) error
	}
	st, ok := s.inner.(walker)
	if !ok {
		items, err := s.List(ctx, prefix)
		if err != nil {
			return err
		}
		for _, item := range items {
			if err := visit(item); err != nil {
				if errors.Is(err, ErrStopWalk) {
					return nil
				}
				return err
			}
		}
		return nil
	}
	start := time.Now()
	atomic.AddUint64(&s.lists, 1)
	err := st.Walk(ctx, prefix, visit)
	s.record(ctx, "walk", start, err, "")
	return err
}

// DeleteImmutable forwards exact-key immutable deletion when supported.
func (s *InstrumentedStore) DeleteImmutable(ctx context.Context, key string) error {
	type deleter interface {
		DeleteImmutable(context.Context, string) error
	}
	st, ok := s.inner.(deleter)
	if !ok {
		return errors.New("store lacks immutable delete support")
	}
	start := time.Now()
	atomic.AddUint64(&s.deletes, 1)
	err := st.DeleteImmutable(ctx, key)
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
