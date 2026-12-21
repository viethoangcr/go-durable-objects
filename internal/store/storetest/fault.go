package storetest

import (
	"bytes"
	"context"
	"errors"
	"io"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

// Verdict selects how FaultStore handles an intercepted operation.
type Verdict int

const (
	// Apply forwards the call normally to the inner store.
	Apply Verdict = iota
	// FailBefore rejects the call without mutating the inner store.
	FailBefore
	// FailAfter applies the call to the inner store, then returns an error.
	FailAfter
	// Unknown applies the call and returns store.ErrOutcomeUnknown.
	Unknown
)

// FaultStore wraps Memory with a composable Verdict hook for deterministic
// fault-injection tests.
type FaultStore struct {
	*Memory
	// Decide is invoked before each operation; nil or Apply runs normally.
	Decide func(op, key string) Verdict
	// Err overrides the injected failure error (defaults to errInjected).
	Err error
}

var errInjected = errors.New("storetest: injected failure")

func (f *FaultStore) verdict(op, key string) Verdict {
	if f.Decide == nil {
		return Apply
	}
	return f.Decide(op, key)
}

func (f *FaultStore) faultErr() error {
	if f.Err != nil {
		return f.Err
	}
	return errInjected
}

func (f *FaultStore) Get(ctx context.Context, key string) ([]byte, string, error) {
	switch f.verdict("get", key) {
	case FailBefore:
		return nil, "", f.faultErr()
	case FailAfter:
		_, _, _ = f.Memory.Get(ctx, key)
		return nil, "", f.faultErr()
	case Unknown:
		_, _, _ = f.Memory.Get(ctx, key)
		return nil, "", store.ErrOutcomeUnknown
	default:
		return f.Memory.Get(ctx, key)
	}
}

func (f *FaultStore) Open(ctx context.Context, key string) (io.ReadCloser, string, error) {
	if f.verdict("open", key) == FailBefore {
		return nil, "", f.faultErr()
	}
	body, v, err := f.Memory.Get(ctx, key)
	if err != nil {
		return nil, "", err
	}
	return io.NopCloser(bytes.NewReader(body)), v, nil
}

func (f *FaultStore) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	switch f.verdict("put_absent", key) {
	case FailBefore:
		return "", false, f.faultErr()
	case FailAfter:
		_, _, _ = f.Memory.PutIfAbsent(ctx, key, body)
		return "", false, f.faultErr()
	case Unknown:
		_, _, _ = f.Memory.PutIfAbsent(ctx, key, body)
		return "", false, store.ErrOutcomeUnknown
	default:
		return f.Memory.PutIfAbsent(ctx, key, body)
	}
}

func (f *FaultStore) PutIfMatch(ctx context.Context, key string, body []byte, version string) (string, bool, error) {
	switch f.verdict("put_match", key) {
	case FailBefore:
		return "", false, f.faultErr()
	case FailAfter:
		_, _, _ = f.Memory.PutIfMatch(ctx, key, body, version)
		return "", false, f.faultErr()
	case Unknown:
		_, _, _ = f.Memory.PutIfMatch(ctx, key, body, version)
		return "", false, store.ErrOutcomeUnknown
	default:
		return f.Memory.PutIfMatch(ctx, key, body, version)
	}
}

func (f *FaultStore) PutSnapshot(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	switch f.verdict("put_snapshot", key) {
	case FailBefore:
		return false, f.faultErr()
	case FailAfter:
		_, _ = f.Memory.PutSnapshot(ctx, key, body, size)
		return false, f.faultErr()
	case Unknown:
		_, _ = f.Memory.PutSnapshot(ctx, key, body, size)
		return false, store.ErrOutcomeUnknown
	default:
		return f.Memory.PutSnapshot(ctx, key, body, size)
	}
}

func (f *FaultStore) PutBlob(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	switch f.verdict("put_blob", key) {
	case FailBefore:
		return false, f.faultErr()
	case FailAfter:
		_, _ = f.Memory.PutBlob(ctx, key, body, size)
		return false, f.faultErr()
	case Unknown:
		_, _ = f.Memory.PutBlob(ctx, key, body, size)
		return false, store.ErrOutcomeUnknown
	default:
		return f.Memory.PutBlob(ctx, key, body, size)
	}
}
