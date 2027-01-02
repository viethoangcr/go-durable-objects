// Package storetest provides an in-memory conditional store for tests.
package storetest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

type object struct {
	body     []byte
	version  string
	modified time.Time
}

var _ store.Store = (*Memory)(nil)

// Memory is an in-memory store.Store.
type Memory struct {
	mu      sync.Mutex
	objects map[string]object
	now     func() time.Time
}

// New accepts a simulation clock. Versions repeat for identical bodies to
// expose ETag ABA bugs. Embed *Memory to inject faults around calls.
func New(now func() time.Time) *Memory {
	return &Memory{objects: make(map[string]object), now: now}
}

// Get implements store.Store.
func (m *Memory) Get(ctx context.Context, key string) ([]byte, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	obj, ok := m.objects[key]
	if !ok {
		return nil, "", store.ErrNotFound
	}
	return bytes.Clone(obj.body), obj.version, nil
}

// Streaming wraps *Memory and adds streaming Open() support without promoting
// Open() onto structs that embed *Memory to intercept Get().
type Streaming struct{ *Memory }

// Open streams an object body matching store.Opener.
func (s Streaming) Open(ctx context.Context, key string) (io.ReadCloser, string, error) {
	body, version, err := s.Get(ctx, key)
	if err != nil {
		return nil, "", err
	}
	return io.NopCloser(bytes.NewReader(body)), version, nil
}

// OpenRange streams a byte range [offset, offset+length) matching store.RangeOpener.
func (s Streaming) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if offset < 0 || length <= 0 {
		return nil, errors.New("invalid byte range")
	}
	body, _, err := s.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if offset >= int64(len(body)) {
		return nil, io.ErrUnexpectedEOF
	}
	end := min(int64(len(body)), offset+length)
	return io.NopCloser(bytes.NewReader(body[offset:end])), nil
}

// PutIfAbsent implements store.Store.
func (m *Memory) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	return m.put(ctx, key, body, "", true)
}

// PutSnapshot implements store.Store.
func (m *Memory) PutSnapshot(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	if _, err := body.Seek(0, io.SeekStart); err != nil {
		return false, err
	}
	b, err := io.ReadAll(io.LimitReader(body, size))
	if err != nil {
		return false, err
	}
	_, ok, err := m.PutIfAbsent(ctx, key, b)
	return ok, err
}

// DeleteImmutable implements store.Store. Like the real stores, it refuses a key that
// store.Deletable does not allow.
func (m *Memory) DeleteImmutable(ctx context.Context, key string) error {
	if !store.Deletable(key) {
		return errors.New("not deletable immutable key")
	}
	return m.Delete(ctx, key)
}

// Delete deletes any key, as a bucket does.
func (m *Memory) Delete(ctx context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	delete(m.objects, key)
	return nil
}

// Walk implements store.Store.
func (m *Memory) Walk(ctx context.Context, prefix string, visit func(store.ObjectMeta) error) error {
	items, err := m.List(ctx, prefix)
	if err != nil {
		return err
	}
	for _, item := range items {
		if err := visit(item); err != nil {
			if errors.Is(err, store.ErrStopWalk) {
				return nil
			}
			return err
		}
	}
	return nil
}

// PutIfMatch implements store.Store.
func (m *Memory) PutIfMatch(ctx context.Context, key string, body []byte, version string) (string, bool, error) {
	return m.put(ctx, key, body, version, false)
}

func (m *Memory) put(ctx context.Context, key string, body []byte, version string, create bool) (string, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return "", false, err
	}
	obj, exists := m.objects[key]
	if create == exists || (!create && obj.version != version) {
		return "", false, nil
	}
	sum := sha256.Sum256(body)
	next := hex.EncodeToString(sum[:])
	m.objects[key] = object{bytes.Clone(body), next, m.now()}
	return next, true, nil
}

// List implements store.Store.
func (m *Memory) List(ctx context.Context, prefix string) ([]store.ObjectMeta, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var items []store.ObjectMeta
	for key, obj := range m.objects {
		if strings.HasPrefix(key, prefix) {
			items = append(items, store.ObjectMeta{Key: key, Size: int64(len(obj.body)), LastModified: obj.modified})
		}
	}
	slices.SortFunc(items, func(a, b store.ObjectMeta) int { return strings.Compare(a.Key, b.Key) })
	return items, nil
}
