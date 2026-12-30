package actor

import (
	"bytes"
	"context"
	"io"
	"sync"

	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
)

// NewVolatile returns a bounded process-local publisher for development and
// tests. All committed state is lost on process exit. It is not a durable store.
func NewVolatile(maxBytes int) Publisher {
	return &volatile{remaining: maxBytes, records: make(map[Key]*history)}
}

type volatile struct {
	mu        sync.Mutex
	remaining int
	records   map[Key]*history
}

type history struct {
	head    Head
	batches [][]byte
	owner   *localSession
}

type localSession struct {
	pub *volatile
	key Key
	h   *history
}

func (v *volatile) Acquire(ctx context.Context, key Key, path string, maxSchema uint32) (Session, Head, error) {
	v.mu.Lock()
	h := v.records[key]
	if h == nil {
		h = &history{}
		v.records[key] = h
	}
	if h.owner != nil || h.head.Schema > maxSchema {
		v.mu.Unlock()
		return nil, Head{}, ErrUnavailable
	}
	s := &localSession{v, key, h}
	h.owner = s
	v.mu.Unlock()
	if !h.head.Pos.IsZero() {
		files := h.batches
		err := ltxlog.Restore(ctx, path, h.head.Pos, func() (io.ReadCloser, error) {
			if len(files) == 0 {
				return nil, io.EOF
			}
			r := bytes.NewReader(files[0])
			files = files[1:]
			return io.NopCloser(r), nil
		})
		if err != nil {
			s.Close(ctx)
			return nil, Head{}, err
		}
	}
	return s, h.head, nil
}

func (s *localSession) Validate(ctx context.Context, expected Head) error {
	s.pub.mu.Lock()
	defer s.pub.mu.Unlock()
	if s.h.owner != s || s.h.head != expected {
		return ErrUnavailable
	}
	return ctx.Err()
}

var _ LocalValidator = (*localSession)(nil)

// ValidateLocal lets clean reads skip the group window.
func (s *localSession) ValidateLocal(expected Head) error {
	return s.Validate(context.Background(), expected)
}

func (s *localSession) Publish(ctx context.Context, base, next Head, data []byte) error {
	s.pub.mu.Lock()
	defer s.pub.mu.Unlock()
	if s.h.owner != s || s.h.head != base || next.Pos.TXID <= base.Pos.TXID || len(data) > s.pub.remaining {
		return ErrUnavailable
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.pub.remaining -= len(data)
	s.h.batches = append(s.h.batches, bytes.Clone(data))
	s.h.head = next
	return nil
}

func (s *localSession) Close(context.Context) error {
	s.pub.mu.Lock()
	defer s.pub.mu.Unlock()
	if s.h.owner == s {
		s.h.owner = nil
		if s.h.head.Pos.IsZero() {
			delete(s.pub.records, s.key)
		}
	}
	return nil
}
