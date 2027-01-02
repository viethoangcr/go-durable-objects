package durable

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

var (
	// ErrOwned reports that another live boot owns the actor.
	ErrOwned = errors.New("durable: actor has another owner")
	// ErrFenced reports that this boot lost ownership or lease validity.
	ErrFenced = errors.New("durable: ownership lost")
)

const maxHeartbeatBytes = 16 << 10

// NodeID identifies one boot of a node. A restart gets a new one.
type NodeID [16]byte

// String returns the ID as lowercase hex.
func (id NodeID) String() string { return store.ID(id).String() }

// MarshalText encodes the ID as lowercase hex.
func (id NodeID) MarshalText() ([]byte, error) { return store.ID(id).MarshalText() }

// UnmarshalText decodes the form written by MarshalText.
func (id *NodeID) UnmarshalText(text []byte) error { return (*store.ID)(id).UnmarshalText(text) }

// Peer describes one boot's routing, schema compatibility and drain state.
type Peer struct {
	Node      NodeID `json:"node"`
	Address   string `json:"address"`
	MaxSchema uint32 `json:"max_schema_version"`
	Binary    string `json:"binary_version"`
	Draining  bool   `json:"draining"`
	Cordoned  bool   `json:"-"` // Discovery-only cold-placement exclusion.
	// AlarmHorizonSec advertises this boot's local alarm timer caching horizon in
	// seconds. Zero defaults to 3600 (60m); negative values suppress advertising
	// (0 on the wire) so cluster peers clamp scans to 5m (e.g. when Alarms are
	// disabled on this pod or when testing pre-upgrade peers).
	AlarmHorizonSec int                        `json:"alarm_horizon_sec,omitzero"`
	Namespaces      map[string]NamespaceSchema `json:"namespaces,omitempty"`
}

type heartbeat struct {
	Peer
	Stopped    bool     `json:"stopped"`
	Sequence   uint64   `json:"write_seq"`
	Transition store.ID `json:"transition_id"`
}

func (h heartbeat) equal(other heartbeat) bool {
	return h.Peer.Equal(other.Peer) &&
		h.Stopped == other.Stopped &&
		h.Sequence == other.Sequence &&
		h.Transition == other.Transition
}

func (h heartbeat) clone() heartbeat {
	h.Peer = h.Peer.Clone()
	return h
}

type observation struct {
	beat  heartbeat
	since time.Time
}

// Lease timing. Every value follows from the TTL (LEASE_TTL_S). The examples are for a
// cluster with the default of 20 s.
//
//	TTL/6 (3.3 s)          A node renews its heartbeat, and lists the heartbeats of its peers.
//	min(4 s, TTL/5) (4 s)  The time limit of one renewal. Even if renewals hang, a node gets
//	                       at least two tries before it must stop.
//	TTL/4 (5 s)            A heartbeat of this age has missed a renewal, so peers start to
//	                       watch it. TTL/6 would also match healthy nodes after a small
//	                       delay; a larger value would only make a takeover later. A wrong
//	                       guess costs a read: it never makes a takeover earlier.
//	TTL - 5 s (15 s)       A node that could not renew stops, at least 5 s before a peer can
//	                       take over. Without peers it has the full TTL.
//	TTL (20 s)             A peer may take over once it saw the same heartbeat for this long.
//
// So peers that are running when a node dies can take over its actors after at most
// TTL/4 + TTL/6 + TTL (28.3 s), plus the time of the requests.

// Liveness controls admission only. A delayed heartbeat cannot undo a
// takeover: both commits and takeovers CAS the actor manifest itself.
type lease struct {
	store  store.Store
	ttl    time.Duration
	node   store.ID
	self   Peer
	tel    *telemetry.Telemetry
	update chan leaseUpdate

	until  atomic.Pointer[time.Time] // hard deadline; never wait on discovery or renewal I/O
	mu     sync.Mutex
	seen   map[store.ID]observation
	cancel context.CancelFunc
	done   chan struct{}
}

func (l *lease) start(ctx context.Context) error {
	l.self = l.self.Clone()
	if l.self.AlarmHorizonSec == 0 {
		l.self.AlarmHorizonSec = int(alarmMaxHorizon / time.Second)
	} else if l.self.AlarmHorizonSec < 0 {
		// Negative value lets tests emulate a legacy pre-upgrade peer omitting the field.
		l.self.AlarmHorizonSec = 0
	}
	l.node = store.NewID()
	l.self.Node = NodeID(l.node)
	for _, ns := range l.self.Namespaces {
		if !ns.valid() {
			return errors.New("invalid namespace schema history")
		}
	}
	// Reserve room for sequence growth so a later renewal cannot exceed the limit.
	if raw, err := json.Marshal(heartbeat{Peer: l.self, Sequence: math.MaxUint64, Transition: store.NewID()}); err != nil {
		return err
	} else if len(raw) > maxHeartbeatBytes {
		longest := ""
		for name, ns := range l.self.Namespaces {
			if longest == "" || ns.MaxSchema > l.self.Namespaces[longest].MaxSchema {
				longest = name
			}
		}
		return fmt.Errorf("heartbeat metadata is %d bytes, above the 16 KiB limit; of %d namespaces, %q has the most migrations: %d",
			len(raw), len(l.self.Namespaces), longest, l.self.Namespaces[longest].MaxSchema)
	}
	l.update = make(chan leaseUpdate)
	l.seen = make(map[store.ID]observation)
	l.done = make(chan struct{})
	if err := store.Probe(telemetry.WithPurpose(ctx, "probe"), l.store, l.node); err != nil {
		return err
	}
	start := time.Now()
	v, err := l.write(telemetry.WithPurpose(ctx, "lease"), 1, "", false, false)
	if err != nil {
		return err
	}
	l.extend(start)
	if !l.live() {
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

// announceDrain serializes advisory membership changes with renewals.
// Only individual actor releases permit immediate takeover.
func (p *Publisher) announceDrain(ctx context.Context, stopped bool) error {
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

func cordonKey(id store.ID) string { return "meta/nodes/" + id.String() + ".cordoned" }

// announceCordon excludes this boot from cold placements without changing its
// heartbeat or the routability of its existing owners.
func (p *Publisher) announceCordon(ctx context.Context) error {
	_, _, err := store.PutIfSettled(ctx, p.data, cordonKey(p.lease.node), []byte(p.lease.node.String()), "")
	return err
}

// Charge the complete round to the lease, including any scheduler pause.
func (l *lease) extend(start time.Time) {
	until := start.Add(l.ttl)
	if l.self.Address != "" {
		until = until.Add(-5 * time.Second) // stop before a peer can take over
	}
	l.until.Store(&until)
}

// LeaseDeadline returns the current local monotonic hard fence. A process
// watchdog must also watch Done and recheck this value on timer expiry.
func (p *Publisher) LeaseDeadline() time.Time { return *p.lease.until.Load() }

// LeaseTTL returns the configured node lease duration.
func (p *Publisher) LeaseTTL() time.Duration { return p.lease.ttl }

func (l *lease) keep(ctx context.Context, version string) {
	fence := sync.OnceFunc(func() { close(l.done) })
	defer fence()
	ticker := time.NewTicker(l.ttl / 6)
	defer ticker.Stop()
	timeout := min(4*time.Second, l.ttl/5)
	draining := false
	for seq := uint64(2); ; seq++ {
		var u leaseUpdate
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case u = <-l.update:
			draining = true
		case <-time.After(time.Until(*l.until.Load())):
			return
		}
		start := time.Now()
		until := l.until.Load()
		if !start.Before(*until) {
			return
		}
		round, cancel := context.WithDeadline(ctx, start.Add(min(until.Sub(start), timeout)))
		round, done := l.tel.Start(round, "lease.renew")
		round = telemetry.WithPurpose(round, "lease")
		// Longer rounds would leave less time for the next one, see stop below.
		// The ticker already retries.
		round = store.WithoutThrottleWaits(round)
		next, err := l.write(round, seq, version, draining, u.stop)
		left := time.Until(*until)
		// Never revive an expired boot, even on a delayed success. On a
		// failed round a distributed peer needs room for a full next attempt.
		stop := u.stop || left <= 0 || errors.Is(err, ErrFenced) ||
			errors.Is(err, store.ErrNotFound) || errors.Is(err, store.ErrGuardLost) ||
			(err != nil && l.self.Address != "" && left <= timeout)
		if !stop && err == nil {
			l.extend(start)
			version = next
		}
		if u.result != nil {
			u.result <- err
		}
		if stop {
			fence()
		}
		cancel()
		done(err)
		if stop {
			return
		}
	}
}

func (l *lease) live() bool {
	return l.validFor(0)
}

func (l *lease) validFor(reserve time.Duration) bool {
	select {
	case <-l.done:
		return false
	default:
		return time.Until(*l.until.Load()) > reserve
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
	if errors.Is(err, store.ErrNotFound) {
		body, _, err = st.Get(ctx, store.DeadNodeKey(owner))
	}
	if err != nil {
		return heartbeat{}, err
	}
	if len(body) > maxHeartbeatBytes {
		return heartbeat{}, errors.New("owner heartbeat exceeds 16 KiB limit")
	}
	var beat heartbeat
	if json.Unmarshal(body, &beat) != nil || beat.Node != NodeID(owner) || beat.Sequence == 0 || beat.Transition == (store.ID{}) {
		return heartbeat{}, errors.New("invalid owner heartbeat")
	}
	for _, ns := range beat.Namespaces {
		if !ns.valid() {
			return heartbeat{}, errors.New("invalid owner namespace schema")
		}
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
	if !o.beat.equal(beat) {
		// Eviction can delay a takeover, never accelerate one.
		if len(l.seen) >= 4096 {
			clear(l.seen)
		}
		l.seen[owner] = observation{beat.clone(), time.Now()}
		return beat.Peer.Clone(), ErrOwned
	}
	if start.Sub(o.since) < l.ttl {
		return beat.Peer.Clone(), ErrOwned
	}
	return beat.Peer.Clone(), nil
}

// heartbeatArchiveAge is far longer than any lease, so its node is gone.
const heartbeatArchiveAge = 24 * time.Hour

// archiveHeartbeats moves the heartbeats of nodes that are gone out of the prefix that
// every node lists. They are kept, because a takeover still needs them.
func (p *Publisher) archiveHeartbeats(ctx context.Context) error {
	items, err := p.data.List(ctx, "meta/nodes/")
	if err != nil {
		return err
	}
	// Never compare with this node's clock: if it ran fast, every healthy node would
	// lose its heartbeat and stop. The newest object is recent, since this node renews
	// its own heartbeat.
	var now time.Time
	for _, item := range items {
		if item.LastModified.After(now) {
			now = item.LastModified
		}
	}
	var failure error
	failures := 0
	for _, item := range items {
		id, ok := store.ParseNodeKey(item.Key)
		if !ok || id == p.lease.node || now.Sub(item.LastModified) < heartbeatArchiveAge {
			continue
		}
		if err := p.archiveHeartbeat(ctx, id); err != nil {
			failure = fmt.Errorf("%s: %w", item.Key, err)
			if failures++; failures == maxDeleteFailures {
				break
			}
			continue
		}
		failures = 0
	}
	return failure
}

func (p *Publisher) archiveHeartbeat(ctx context.Context, id store.ID) error {
	body, _, err := p.data.Get(ctx, store.NodeKey(id))
	if errors.Is(err, store.ErrNotFound) {
		return nil // archived by another node
	}
	if err != nil {
		return err
	}
	_, created, err := store.PutIfSettled(ctx, p.data, store.DeadNodeKey(id), body, "")
	if err != nil {
		return err
	}
	if !created { // an earlier pass stopped before the delete
		archived, _, err := p.data.Get(ctx, store.DeadNodeKey(id))
		if err != nil {
			return err
		}
		if !bytes.Equal(archived, body) {
			return errors.New("the archived copy differs")
		}
	}
	return p.data.DeleteImmutable(ctx, store.NodeKey(id))
}

// Self returns this boot's published peer record.
func (p *Publisher) Self() Peer { return p.lease.self.Clone() }

// Ready reports whether the lease has enough time left for new work.
func (p *Publisher) Ready() bool {
	return p.lease.validFor(time.Second)
}

// discover uses LIST timestamps only to filter placement hints and to decide when to
// start observing a peer, never to judge that its lease expired. Cache only
// immutable boot attributes and monotonic drain notices between scans.
// Lists meta/nodes/ (renewed every TTL/6) for compatibility with both new and
// legacy pods, and sweeps expired advisory .draining notices.
func (p *Publisher) discover(ctx context.Context, previous map[NodeID]Peer) (map[NodeID]Peer, error) {
	ctx = telemetry.WithPurpose(ctx, "discover")
	const nodePrefix = "meta/nodes/"
	items, err := p.data.List(ctx, nodePrefix)
	if err != nil {
		return nil, err
	}
	peers := map[NodeID]Peer{NodeID(p.lease.node): p.Self()}
	notices := make(map[string]bool)
	for _, item := range items {
		if _, ok := store.ParseDrainNotice(item.Key); ok {
			// Notices only matter while their node is listed, up to one TTL after it stopped.
			// Ten is a wide margin.
			if time.Since(item.LastModified).Abs() > 10*p.lease.ttl {
				_ = p.data.DeleteImmutable(ctx, item.Key)
				continue
			}
			notices[item.Key] = true
		}
	}
	var overdue []store.ID
	for _, item := range items {
		var id store.ID
		s := strings.TrimSuffix(strings.TrimPrefix(item.Key, nodePrefix), ".json")
		age := time.Since(item.LastModified).Abs()
		if age > p.lease.ttl || id.UnmarshalText([]byte(s)) != nil ||
			item.Key != store.NodeKey(id) || id == p.lease.node {
			continue
		}
		if age > p.lease.ttl/4 { // renewed every TTL/6, see "Lease timing"
			overdue = append(overdue, id)
		}
		peer, ok := previous[NodeID(id)]
		if !ok {
			beat, err := readBeat(ctx, p.data, id)
			if err != nil {
				return nil, err
			}
			peer = beat.Peer
		} else {
			peer = peer.Clone()
		}
		if peer.Address != "" {
			peer.Draining = peer.Draining || notices[drainKey(id)]
			peer.Cordoned = peer.Cordoned || notices[cordonKey(id)]
			peers[NodeID(id)] = peer
		}
	}
	// These peers missed a renewal. Start their takeover wait now, not at the first call
	// for one of their actors. A failed read only leaves the wait to that call.
	for _, id := range overdue {
		_, _ = p.lease.observe(ctx, id)
	}
	return peers, nil
}
