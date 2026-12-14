package durable

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

var (
	ErrOwned  = errors.New("actor has another owner")
	ErrFenced = errors.New("ownership lost")
)

type heartbeat struct {
	Node       store.ID `json:"node"`
	Sequence   uint64   `json:"write_seq"`
	Transition store.ID `json:"transition_id"`
}

type observation struct {
	beat  heartbeat
	since time.Time
}

// Liveness controls admission only. A delayed heartbeat cannot undo a
// takeover: both commits and takeovers CAS the actor manifest itself.
type lease struct {
	store store.Store
	ttl   time.Duration
	node  store.ID

	mu     sync.Mutex
	until  time.Time
	seen   map[store.ID]observation
	cancel context.CancelFunc
	done   chan struct{}
}

func (l *lease) start(ctx context.Context) error {
	l.node = store.NewID()
	l.seen = make(map[store.ID]observation)
	l.done = make(chan struct{})
	if err := store.Probe(ctx, l.store, l.node); err != nil {
		return err
	}
	start := time.Now()
	v, err := l.write(ctx, 1, "")
	if err != nil {
		return err
	}
	l.until = start.Add(l.ttl)
	if !time.Now().Before(l.until) {
		return ErrFenced
	}
	run, cancel := context.WithCancel(context.Background())
	l.cancel = cancel
	go l.keep(run, v)
	return nil
}

func (l *lease) write(ctx context.Context, seq uint64, version string) (string, error) {
	return putJSON(ctx, l.store, store.NodeKey(l.node), heartbeat{l.node, seq, store.NewID()}, version)
}

func (l *lease) keep(ctx context.Context, version string) {
	defer close(l.done)
	ticker := time.NewTicker(l.ttl / 6)
	defer ticker.Stop()
	for seq := uint64(2); ; seq++ {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		start := time.Now()
		if !start.Before(l.until) {
			return
		}
		round, cancel := context.WithTimeout(ctx, min(time.Until(l.until), 4*time.Second, l.ttl/5))
		next, err := l.write(round, seq, version)
		cancel()
		l.mu.Lock()
		if !time.Now().Before(l.until) || errors.Is(err, ErrFenced) || errors.Is(err, store.ErrOutcomeUnknown) {
			l.mu.Unlock()
			return
		}
		if err == nil {
			l.until = start.Add(l.ttl)
			version = next
		}
		l.mu.Unlock()
	}
}

func (l *lease) live() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	select {
	case <-l.done:
		return false
	default:
		return time.Now().Before(l.until)
	}
}

// Observe on demand across retries. The second GET must START after a full
// TTL measured from the completion of the first. Never use object timestamps.
func (l *lease) eligible(ctx context.Context, owner store.ID) error {
	if owner == (store.ID{}) || owner == l.node {
		return nil
	}
	start := time.Now()
	body, _, err := l.store.Get(ctx, store.NodeKey(owner))
	if err != nil {
		return err
	}
	var beat heartbeat
	if json.Unmarshal(body, &beat) != nil || beat.Node != owner || beat.Sequence == 0 || beat.Transition == (store.ID{}) {
		return errors.New("invalid owner heartbeat")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	o := l.seen[owner]
	if o.beat != beat {
		// Eviction can delay a takeover, never accelerate one.
		if len(l.seen) >= 4096 {
			clear(l.seen)
		}
		l.seen[owner] = observation{beat, time.Now()}
		return ErrOwned
	}
	if start.Sub(o.since) < l.ttl {
		return ErrOwned
	}
	return nil
}
