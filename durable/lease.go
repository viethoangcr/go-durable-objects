package durable

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

var (
	ErrOwned  = errors.New("actor has another owner")
	ErrFenced = errors.New("ownership lost")
)

type Peer struct {
	Node      store.ID `json:"node"`
	Address   string   `json:"address"`
	MaxSchema uint32   `json:"max_schema_version"`
	Binary    string   `json:"binary_version"`
	Draining  bool     `json:"draining"`
}

type heartbeat struct {
	Peer
	Stopped    bool     `json:"stopped"`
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
	store  store.Store
	ttl    time.Duration
	node   store.ID
	self   Peer
	update chan leaseUpdate

	mu     sync.Mutex
	until  time.Time
	seen   map[store.ID]observation
	cancel context.CancelFunc
	done   chan struct{}
}

func (l *lease) start(ctx context.Context) error {
	l.node = store.NewID()
	l.self.Node = l.node
	l.update = make(chan leaseUpdate)
	l.seen = make(map[store.ID]observation)
	l.done = make(chan struct{})
	if err := store.Probe(ctx, l.store, l.node); err != nil {
		return err
	}
	start := time.Now()
	v, err := l.write(ctx, 1, "", false, false)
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

func (l *lease) write(ctx context.Context, seq uint64, version string, draining, stopped bool) (string, error) {
	beat := heartbeat{Peer: l.self, Sequence: seq, Transition: store.NewID(), Stopped: stopped}
	beat.Draining = draining
	return putJSON(ctx, l.store, store.NodeKey(l.node), beat, version)
}

type leaseUpdate struct {
	stop   bool
	result chan error
}

// AnnounceDrain serializes advisory membership changes with renewals.
// Only individual actor releases permit immediate takeover.
func (p *Publisher) AnnounceDrain(ctx context.Context, stopped bool) error {
	if stopped && len(p.releases) > 0 {
		return errors.New("unresolved actor releases; leaving heartbeat to expire")
	}
	// Make this monotonic change visible to LIST without an all-to-all
	// heartbeat GET on every renewal. A repeated announcement is harmless.
	key := drainKey(p.lease.node)
	_, _, noticeErr := store.PutIfSettled(ctx, p.data, key, []byte(p.lease.node.String()), "")
	u := leaseUpdate{stopped, make(chan error, 1)}
	select {
	case p.lease.update <- u:
	case <-ctx.Done():
		return ctx.Err()
	case <-p.Done():
		return ErrFenced
	}
	select {
	case err := <-u.result:
		return errors.Join(err, noticeErr)
	case <-ctx.Done():
		return ctx.Err()
	case <-p.Done():
		// The keeper sends the final result before closing Done.
		select {
		case err := <-u.result:
			return errors.Join(err, noticeErr)
		default:
			return ErrFenced
		}
	}
}

func drainKey(id store.ID) string { return "meta/nodes/" + id.String() + ".draining" }

// Reserve the last five seconds for stopping a distributed process. Both
// fences use elapsed time; wall-clock expiry never grants ownership.
func (l *lease) remaining(now time.Time) time.Duration {
	left := l.until.Sub(now)
	if l.self.Address != "" {
		left -= 5 * time.Second
	}
	return left
}

func (l *lease) keep(ctx context.Context, version string) {
	defer close(l.done)
	ticker := time.NewTicker(l.ttl / 6)
	defer ticker.Stop()
	draining := false
	for seq := uint64(2); ; seq++ {
		var u leaseUpdate
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case u = <-l.update:
			draining = true
		case <-time.After(l.remaining(time.Now())):
			return
		}
		start := time.Now()
		if l.remaining(start) <= 0 {
			return
		}
		round, cancel := context.WithTimeout(ctx, min(l.remaining(start), 4*time.Second, l.ttl/5))
		round, done := telemetry.Start(round, "lease.renew")
		next, err := l.write(round, seq, version, draining, u.stop)
		done(err)
		cancel()
		if u.result != nil {
			u.result <- err
		}
		l.mu.Lock()
		// A lost response does not extend local validity. If it actually
		// committed, the next CAS on the old guard will fence this process.
		if u.stop || l.remaining(time.Now()) <= 0 || errors.Is(err, ErrFenced) {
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
		return l.remaining(time.Now()) > 0
	}
}

// Observe on demand across retries. The second GET must START after a full
// TTL measured from the completion of the first. Never use object timestamps.
func (l *lease) eligible(ctx context.Context, owner store.ID) error {
	if owner == (store.ID{}) || owner == l.node {
		return nil
	}
	_, err := l.observe(ctx, owner)
	return err
}

func readBeat(ctx context.Context, st store.Store, owner store.ID) (heartbeat, error) {
	body, _, err := st.Get(ctx, store.NodeKey(owner))
	if err != nil {
		return heartbeat{}, err
	}
	var beat heartbeat
	if json.Unmarshal(body, &beat) != nil || beat.Node != owner || beat.Sequence == 0 || beat.Transition == (store.ID{}) {
		return heartbeat{}, errors.New("invalid owner heartbeat")
	}
	return beat, nil
}

func (l *lease) observe(ctx context.Context, owner store.ID) (Peer, error) {
	start := time.Now()
	beat, err := readBeat(ctx, l.store, owner)
	if err != nil {
		return Peer{}, err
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
		return beat.Peer, ErrOwned
	}
	if start.Sub(o.since) < l.ttl {
		return beat.Peer, ErrOwned
	}
	return beat.Peer, nil
}

func (p *Publisher) Self() Peer { return p.lease.self }

func (p *Publisher) Ready() bool {
	l := &p.lease
	l.mu.Lock()
	defer l.mu.Unlock()
	select {
	case <-l.done:
		return false
	default:
		return l.remaining(time.Now()) > time.Second
	}
}

// Discover uses LIST timestamps only to filter placement hints. Cache only
// immutable boot attributes and monotonic drain notices between scans.
func (p *Publisher) Discover(ctx context.Context, previous map[store.ID]Peer) (map[store.ID]Peer, error) {
	const prefix = "meta/nodes/"
	items, err := p.data.List(ctx, prefix)
	if err != nil {
		return nil, err
	}
	peers := map[store.ID]Peer{p.lease.node: p.Self()}
	draining := make(map[string]bool)
	for _, item := range items {
		if strings.HasSuffix(item.Key, ".draining") {
			draining[item.Key] = true
		}
	}
	for _, item := range items {
		var id store.ID
		s := strings.TrimSuffix(strings.TrimPrefix(item.Key, prefix), ".json")
		if time.Since(item.LastModified).Abs() > p.lease.ttl || id.UnmarshalText([]byte(s)) != nil ||
			item.Key != store.NodeKey(id) || id == p.lease.node {
			continue
		}
		peer, ok := previous[id]
		if !ok {
			beat, err := readBeat(ctx, p.data, id)
			if err != nil {
				return nil, err
			}
			peer = beat.Peer
		}
		if peer.Address != "" {
			peer.Draining = peer.Draining || draining[drainKey(id)]
			peers[id] = peer
		}
	}
	return peers, nil
}
