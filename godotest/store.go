package godotest

import (
	"context"
	"sync"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
)

const storeBytes = 64 << 20

// Store is an in-memory publisher for one test process. It adds alarms and
// fault injection to actor.NewVolatile, and holds up to 64 MiB of history. It
// has no leases and does not survive the process, so it cannot test crash
// recovery or fencing. Use a Bucket for those.
type Store struct {
	base       actor.Publisher
	generation store.ID

	mu     sync.Mutex
	actors map[actor.Key]*record
}

type record struct {
	epoch     uint64
	alarm     string
	intercept func(commit func() error) error
}

// NewStore returns an empty store.
func NewStore() *Store {
	return &Store{base: actor.NewVolatile(storeBytes), generation: store.NewID(), actors: make(map[actor.Key]*record)}
}

func (s *Store) record(key actor.Key) *record {
	r := s.actors[key]
	if r == nil {
		r = new(record)
		s.actors[key] = r
	}
	return r
}

func (s *Store) alarm(key actor.Key) (at time.Time, hint string, ok bool) {
	s.mu.Lock()
	hint = s.record(key).alarm
	s.mu.Unlock()
	h, ok := store.ParseHint(hint)
	return time.UnixMilli(int64(h.Millis)), hint, ok
}

func (s *Store) intercept(key actor.Key, fn func(commit func() error) error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.record(key).intercept = fn
}

// Acquire implements actor.Publisher.
func (s *Store) Acquire(ctx context.Context, key actor.Key, path string, maxSchema uint32) (actor.Session, actor.Head, error) {
	base, head, err := s.base.Acquire(ctx, key, path, maxSchema)
	if err != nil {
		return nil, actor.Head{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.record(key)
	r.epoch++
	return &session{Session: base, store: s, record: r, epoch: r.epoch}, head, nil
}

// AlarmShards reports the default alarm shard count.
func (s *Store) AlarmShards() int { return store.MaxAlarmShards }

// AcquireAlarm activates an actor to deliver the alarm identified by hint.
func (s *Store) AcquireAlarm(ctx context.Context, key actor.Key, path string, maxSchema uint32, hint string) (actor.Session, actor.Head, error) {
	if _, current, ok := s.alarm(key); !ok || current != hint {
		return nil, actor.Head{}, actor.ErrMoved
	}
	return s.Acquire(ctx, key, path, maxSchema)
}

var (
	_ actor.AlarmPublisher = (*Store)(nil)
	_ actor.OwnedSession   = (*session)(nil)
)

type session struct {
	actor.Session
	store  *Store
	record *record
	epoch  uint64
}

func (s *session) Epoch() uint64 { return s.epoch }

func (s *session) AlarmGeneration() [16]byte { return s.store.generation }

func (s *session) Publish(ctx context.Context, base, next actor.Head, data []byte) error {
	committed := false
	commit := func() error {
		if err := s.Session.Publish(ctx, base, next, data); err != nil {
			return err
		}
		committed = true
		s.store.mu.Lock()
		defer s.store.mu.Unlock()
		s.record.alarm = next.Alarm
		return nil
	}
	s.store.mu.Lock()
	intercept := s.record.intercept
	s.record.intercept = nil
	s.store.mu.Unlock()
	if intercept == nil {
		return commit()
	}
	if err := intercept(commit); err != nil {
		return err
	}
	if !committed {
		return actor.ErrUnavailable
	}
	return nil
}
