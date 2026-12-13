// Package storetest provides an in-memory conditional store for tests.
package storetest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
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

func (m *Memory) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	return m.put(ctx, key, body, "", true)
}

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
