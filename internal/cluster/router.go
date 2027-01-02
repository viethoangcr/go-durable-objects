// Package cluster routes calls and streams. Membership is advisory; durable sessions
// are the only authority for admission to an epoch and publication.
package cluster

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/seal"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
	pb "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"golang.org/x/mod/semver"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	routeTTL      = 30 * time.Second
	callTimeout   = 30 * time.Second // covers every attempt of one call
	routeAttempts = 5
)

type route struct {
	peer  durable.Peer
	epoch uint64
	at    time.Time
}

type directory interface {
	Self() durable.Peer
	Ready() bool
	Discover(context.Context, map[durable.NodeID]durable.Peer) (map[durable.NodeID]durable.Peer, error)
	Owner(context.Context, actor.Key) (durable.NodeID, uint64, uint32, error)
	Observe(context.Context, durable.NodeID) (durable.Peer, bool, error)
	AnnounceDrain(context.Context, bool) error
	AnnounceCordon(context.Context) error
}

type ownerFlight struct {
	done   chan struct{}
	id     durable.NodeID
	epoch  uint64
	schema uint32
	err    error
}

// Router sends calls, streams and alarms to the node that owns each actor.
type Router struct {
	pb.UnimplementedInternalActorServiceServer
	// Borrow and Jitter are replaceable before first use for deterministic
	// simulations. Each successful borrow requires one release after the RPC.
	Borrow                 func(durable.Peer) (pb.InternalActorServiceClient, func(), error)
	Jitter                 func(time.Duration) time.Duration
	pub                    directory
	manager                *actor.Manager
	registry               actor.Registry
	tel                    *telemetry.Telemetry
	schemas                map[string]durable.NamespaceSchema
	creds                  credentials.TransportCredentials
	draining               atomic.Bool
	cordoned               atomic.Bool
	localFirst             atomic.Bool
	mu                     sync.Mutex
	peers                  map[durable.NodeID]durable.Peer
	membersChanged         chan struct{} // closed at the next change; nil if nobody waits
	departureSeq           uint64        // incremented whenever a peer drains or vanishes (not on pure join)
	routes                 map[actor.Key]route
	ownerCalls             map[actor.Key]*ownerFlight
	conns                  map[durable.NodeID]*peerConn
	streams                map[durable.NodeID]*streamPool
	streamPeers            int // includes detached pools with active borrowers
	wrong                  map[durable.NodeID]bool
	saturated              map[durable.NodeID]time.Time
	saturatedTTL           time.Duration
	streamHandshakeTimeout time.Duration
	cancel                 context.CancelFunc
	done                   chan struct{}
}

// New reads the peers once and starts a Router that keeps discovering them until
// Close.
func New(ctx context.Context, p directory, m *actor.Manager, registry actor.Registry, creds credentials.TransportCredentials, ttl time.Duration, tel *telemetry.Telemetry) (*Router, error) {
	peers, err := p.Discover(ctx, nil)
	if err != nil {
		return nil, err
	}
	run, cancel := context.WithCancel(context.Background())
	r := &Router{
		pub: p, manager: m, registry: registry, tel: cmp.Or(tel, telemetry.Detached()), schemas: durable.RegistrySchemas(registry), creds: creds, peers: peers,
		routes: make(map[actor.Key]route), ownerCalls: make(map[actor.Key]*ownerFlight),
		conns: make(map[durable.NodeID]*peerConn), streams: make(map[durable.NodeID]*streamPool),
		wrong: make(map[durable.NodeID]bool), saturated: make(map[durable.NodeID]time.Time),
		saturatedTTL: defaultSaturatedTTL, cancel: cancel, done: make(chan struct{}),
	}
	r.Borrow, r.Jitter = r.borrow, rand.N[time.Duration]
	go r.discover(run, ttl/6) // as often as peers renew their heartbeats
	return r, nil
}

// Close stops discovery and closes the idle peer connections.
func (r *Router) Close() {
	r.cancel()
	<-r.done
	r.mu.Lock()
	idle := r.detachMissingLocked(nil)
	r.conns = nil
	r.streams = nil
	r.mu.Unlock()
	closeIdle(idle)
}

// LIST controls placement, not ownership. Detach omitted connections now
// but never interrupt a forward or handoff already using one.
func (r *Router) detachMissingLocked(next map[durable.NodeID]durable.Peer) []*grpc.ClientConn {
	var idle []*grpc.ClientConn
	for id := range r.conns {
		if _, ok := next[id]; !ok {
			idle = append(idle, r.retireLocked(id)...)
		}
	}
	for id := range r.streams {
		if _, ok := next[id]; !ok {
			idle = append(idle, r.retireLocked(id)...)
		}
	}
	self := r.pub.Self().Node
	for key, rt := range r.routes {
		if rt.peer.Node != self {
			if _, ok := next[rt.peer.Node]; !ok {
				delete(r.routes, key)
			}
		}
	}
	return idle
}

func closeIdle(idle []*grpc.ClientConn) {
	for _, c := range idle {
		c.Close()
	}
}

func (r *Router) markDrainingLocked(id durable.NodeID) {
	if peer, ok := r.peers[id]; ok {
		if !peer.Draining {
			r.departureSeq++
			r.announceMembersLocked()
		}
		peer.Draining = true
		r.peers[id] = peer
	}
}

// MembersChanged returns a channel that closes when a node joins, drains or is gone.
func (r *Router) MembersChanged() <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.membersChangedLocked()
}

func (r *Router) membersChangedLocked() <-chan struct{} {
	if r.membersChanged == nil {
		r.membersChanged = make(chan struct{})
	}
	return r.membersChanged
}

func (r *Router) announceMembersLocked() {
	if r.membersChanged != nil {
		close(r.membersChanged)
		r.membersChanged = nil
	}
}

// sameMembers compares what the placement of system work depends on.
func sameMembers(a, b map[durable.NodeID]durable.Peer) bool {
	return maps.EqualFunc(a, b, func(a, b durable.Peer) bool {
		return a.Draining == b.Draining && a.AlarmHorizonSec == b.AlarmHorizonSec
	})
}

// hasDeparture reports whether any previously live non-draining peer vanished or began draining.
func hasDeparture(old, next map[durable.NodeID]durable.Peer) bool {
	for id, p := range old {
		if p.Draining {
			continue
		}
		np, ok := next[id]
		if !ok || np.Draining {
			return true
		}
	}
	return false
}

func (r *Router) discover(ctx context.Context, interval time.Duration) {
	defer close(r.done)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		r.mu.Lock()
		old := maps.Clone(r.peers)
		r.mu.Unlock()
		round, cancel := context.WithTimeout(ctx, interval)
		next, err := r.pub.Discover(round, old)
		cancel()
		if err != nil {
			r.tel.Log().Warn("peer discovery failed", "error", err)
			continue
		}
		r.mu.Lock()
		for id, peer := range next {
			peer.Draining = peer.Draining || r.peers[id].Draining
			peer.Cordoned = peer.Cordoned || r.peers[id].Cordoned
			next[id] = peer
		}
		for id := range r.wrong {
			if _, ok := next[id]; !ok {
				delete(r.wrong, id)
			}
		}
		now := time.Now()
		for id, until := range r.saturated {
			if _, ok := next[id]; !ok || !now.Before(until) {
				delete(r.saturated, id)
			}
		}
		idle := r.detachMissingLocked(next)
		if hasDeparture(r.peers, next) {
			r.departureSeq++
		}
		if !sameMembers(r.peers, next) {
			r.announceMembersLocked()
		}
		r.peers = next
		r.mu.Unlock()
		closeIdle(idle)
	}
}

func (r *Router) hasNamespace(ns string) bool {
	if len(r.schemas) == 0 {
		return true
	}
	_, ok := r.schemas[ns]
	return ok
}

func (r *Router) peerSupports(p durable.Peer, ns string, schema uint32) bool {
	var expected durable.NamespaceSchema
	if len(r.schemas) > 0 {
		var ok bool
		expected, ok = r.schemas[ns]
		if !ok {
			return false
		}
	}
	return p.SupportsNamespace(ns, schema, expected)
}

func (r *Router) supportsLocal(ns string, schema uint32) bool {
	if !r.hasNamespace(ns) {
		return false
	}
	self := r.pub.Self()
	if len(self.Namespaces) > 0 && len(r.schemas) > 0 {
		return r.schemas[ns].MaxSchema >= schema
	}
	return self.SupportsNamespace(ns, schema, r.schemas[ns])
}

func preferredSystem(key actor.Key, peers map[durable.NodeID]durable.Peer) durable.Peer {
	var best durable.Peer
	var score [32]byte
	for id, p := range peers {
		if p.Draining || p.Address == "" {
			continue
		}
		h := sha256.Sum256([]byte(key.Namespace + "\x00" + key.ID + "\x00" + id.String()))
		if best.Address == "" || bytes.Compare(h[:], score[:]) > 0 {
			best, score = p, h
		}
	}
	return best
}

// compareRelease orders release labels. Semantic versions, with or without the
// leading "v", compare by precedence and rank above any other label. The rest
// compare as text. The order is total, so the choice never depends on map
// iteration.
func compareRelease(a, b string) int {
	va, vb := releaseVersion(a), releaseVersion(b)
	if va == "" && vb == "" {
		return strings.Compare(a, b)
	}
	return semver.Compare(va, vb) // an invalid version, here "", is lowest
}

func releaseVersion(label string) string {
	if !strings.HasPrefix(label, "v") {
		label = "v" + label
	}
	if !semver.IsValid(label) {
		return ""
	}
	return label
}

// Prefer a higher release on handoff only. Normal placement spreads load
// across all capable nodes independently of map iteration order.
func preferred(key actor.Key, peers map[durable.NodeID]durable.Peer, schema uint32, exclude durable.NodeID) durable.Peer {
	return preferredForActor(key, peers, schema, durable.NamespaceSchema{}, exclude, nil)
}

func preferredForActor(key actor.Key, peers map[durable.NodeID]durable.Peer, schema uint32, expected durable.NamespaceSchema, exclude durable.NodeID, eligible func(durable.Peer) bool) durable.Peer {
	var best durable.Peer
	var score [32]byte
	for id, p := range peers {
		if p.Draining || p.Address == "" || !p.SupportsNamespace(key.Namespace, schema, expected) || id == exclude || eligible != nil && !eligible(p) {
			continue
		}
		h := sha256.Sum256([]byte(key.Namespace + "\x00" + key.ID + "\x00" + id.String()))
		if best.Address != "" {
			wins := bytes.Compare(h[:], score[:]) > 0
			if exclude != (durable.NodeID{}) {
				pSchema, _ := p.SchemaFor(key.Namespace)
				bestSchema, _ := best.SchemaFor(key.Namespace)
				if c := cmp.Or(compareRelease(p.Binary, best.Binary), cmp.Compare(pSchema, bestSchema)); c != 0 {
					wins = c > 0
				}
			}
			if !wins {
				continue
			}
		}
		best, score = p, h
	}
	return best
}

func (r *Router) resolve(ctx context.Context, key actor.Key, refresh bool, failed map[durable.NodeID]bool) (route, error) {
	r.mu.Lock()
	cached, ok := r.routes[key]
	cachedPeer, present := r.peers[cached.peer.Node]
	wrong := r.wrong[cached.peer.Node]
	r.mu.Unlock()
	isSelf := cached.peer.Node == r.pub.Self().Node
	if ok && !refresh && !wrong && (isSelf || (present && !cachedPeer.Draining)) && time.Since(cached.at) < routeTTL {
		return cached, nil
	}
	id, epoch, schema, err := r.ownerShared(ctx, key)
	if err != nil {
		return route{}, err
	}
	if id != (durable.NodeID{}) {
		r.mu.Lock()
		p, found := r.peers[id]
		wrong := r.wrong[id]
		r.mu.Unlock()
		expired := false
		if id != r.pub.Self().Node && (refresh || !found || wrong || p.Draining) {
			p, expired, err = r.pub.Observe(ctx, id)
			if err != nil {
				return route{}, err
			}
		}
		if !expired {
			if wrong || p.Draining || p.Address == "" || !r.peerSupports(p, key.Namespace, schema) {
				return route{}, actor.ErrMoved
			}
			target := route{p, epoch, time.Now()}
			r.mu.Lock()
			r.cacheRouteLocked(key, target)
			r.mu.Unlock()
			return target, nil
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	peer, err := r.pickColdPeerLocked(key, id, failed, schema, time.Now())
	return route{peer: peer}, err
}

const defaultSaturatedTTL = 10 * time.Second

// SetLocalFirstColdPlacement enables opt-in local-first cold actor placement
// when fronted by an actor-consistent L7 proxy. Warm owners and failover
// forwarding remain authoritative.
func (r *Router) SetLocalFirstColdPlacement(enabled bool) {
	r.localFirst.Store(enabled)
}

func (r *Router) selfSaturated() bool {
	return r.manager != nil && r.manager.Cluster(seal.Token{}).Saturated()
}

func (r *Router) pickColdPeerLocked(key actor.Key, id durable.NodeID, failed map[durable.NodeID]bool, schema uint32, now time.Time) (durable.Peer, error) {
	self := r.pub.Self()
	selfCordoned := r.cordoned.Load() || r.draining.Load()
	selfSaturated := r.selfSaturated()
	saturated := false
	eligible := func(peer durable.Peer) bool {
		if failed[peer.Node] || peer.Cordoned || peer.Node == self.Node && selfCordoned {
			return false
		}
		if now.Before(r.saturated[peer.Node]) || peer.Node == self.Node && selfSaturated {
			saturated = true
			return false
		}
		return true
	}
	if r.localFirst.Load() && self.Node != id {
		if p := r.peers[self.Node]; p.Address != "" && !p.Draining && r.peerSupports(p, key.Namespace, schema) && eligible(p) {
			return p, nil
		}
	}
	// Exclude an expired owner without enabling the release preference used
	// for handoffs.
	var expected durable.NamespaceSchema
	if len(r.schemas) > 0 {
		var ok bool
		expected, ok = r.schemas[key.Namespace]
		if !ok {
			return durable.Peer{}, actor.ErrNotFound
		}
	}
	peer := preferredForActor(key, r.peers, schema, expected, durable.NodeID{}, func(p durable.Peer) bool {
		return p.Node != id && eligible(p)
	})
	if peer.Address != "" {
		return peer, nil
	}
	if saturated {
		return durable.Peer{}, actor.ErrOverloaded
	}
	return durable.Peer{}, actor.ErrUnavailable
}

const maxRouteEntries = 65536

func (r *Router) cacheRouteLocked(key actor.Key, target route) {
	if len(r.routes) >= maxRouteEntries {
		now := time.Now()
		for k, v := range r.routes {
			if now.Sub(v.at) >= routeTTL {
				delete(r.routes, k)
			}
		}
		if len(r.routes) >= maxRouteEntries {
			evict := maxRouteEntries / 4
			for k := range r.routes {
				delete(r.routes, k)
				evict--
				if evict <= 0 {
					break
				}
			}
		}
	}
	r.routes[key] = target
}

func retry(err error, method actor.Method) bool {
	return !errors.Is(err, actor.ErrOverloaded) && (errors.Is(err, actor.ErrMoved) ||
		method.Retryable && errors.Is(err, actor.ErrUnavailable))
}

func (r *Router) spilloverAllowed(ctx context.Context, spillovers int) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return spillovers < len(r.peers) && ctx.Err() == nil
}

func (r *Router) rejectsLocalCold(epoch uint64) bool {
	return epoch == 0 && (r.cordoned.Load() || r.draining.Load() || r.selfSaturated())
}

// Invoke runs a request on the owner of its actor, here or on a peer.
func (r *Router) Invoke(ctx context.Context, req *actor.Request) (*actor.Response, error) {
	key := actor.Key{Namespace: req.GetNamespace(), ID: req.GetActorId()}
	method := r.registry[key.Namespace].Methods[req.GetMethod()]
	if key.Namespace == "" || key.ID == "" || req.GetMethod() == "" {
		return nil, actor.ErrInvalid
	}
	if method.Handle == nil {
		return nil, actor.ErrNotFound
	}
	if !method.ReadOnly && req.IdempotencyKey == "" {
		return nil, actor.ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	var response *actor.Response
	unknown := false // an earlier attempt may have run
	err := r.withOwner(ctx, key, routePolicy{
		retry:       func(err error) bool { return retry(err, method) },
		coldFailure: r.observeFailed,
	}, func(target route) (err error) {
		self := target.peer.Node == r.pub.Self().Node
		if self {
			response, err = r.dispatch(ctx, req, target.epoch, target.epoch == 0)
		} else {
			response, err = r.forward(ctx, req, target)
		}
		if err != nil {
			if errors.Is(err, actor.ErrUnavailable) && !errors.Is(err, actor.ErrMoved) {
				unknown = true
			}
			return err
		}
		if target.epoch == 0 && self {
			if ep, ok := r.manager.Cluster(seal.Token{}).LocalEpoch(key); ok {
				target.epoch = ep
			}
		}
		if target.epoch != 0 {
			r.mu.Lock()
			r.cacheRouteLocked(key, route{peer: target.peer, epoch: target.epoch, at: time.Now()})
			r.mu.Unlock()
		}
		return nil
	})
	switch {
	case err == nil:
		return response, nil
	case unknown, errors.Is(err, actor.ErrMoved), errors.Is(err, actor.ErrUnavailable):
		// Rejection on a later attempt cannot settle a lost response.
		return nil, actor.ErrUnavailable
	case errors.Is(err, store.ErrThrottled):
		return nil, actor.ErrOverloaded
	case errors.Is(err, actor.ErrInvalid), errors.Is(err, actor.ErrConflict), errors.Is(err, actor.ErrNotFound), errors.Is(err, actor.ErrOverloaded), errors.Is(err, actor.ErrMigration), errors.Is(err, actor.ErrStorageFull):
		return nil, err
	default:
		return nil, actor.ErrUnavailable
	}
}

// observeFailed reads the heartbeat of a cold candidate that failed a call. It
// returns an error only if the store is overloaded, which ends the call.
func (r *Router) observeFailed(ctx context.Context, id durable.NodeID) error {
	peer, _, err := r.pub.Observe(ctx, id)
	if errors.Is(err, actor.ErrOverloaded) || errors.Is(err, store.ErrThrottled) {
		return actor.ErrOverloaded
	}
	if err == nil && peer.Draining {
		r.mu.Lock()
		r.markDrainingLocked(id)
		r.mu.Unlock()
	}
	return nil
}

// routePolicy holds what calls and streams do differently after a failed attempt.
type routePolicy struct {
	// retry reports whether an ErrMoved or ErrUnavailable attempt may be sent
	// again. ErrUnavailable may mean that the attempt ran.
	retry func(error) bool
	// skipSelf also excludes this node after it fails a cold placement.
	skipSelf bool
	// coldFailure runs once a node that failed a cold placement is excluded.
	// An error ends the loop. Nil only excludes the node.
	coldFailure func(context.Context, durable.NodeID) error
}

// withOwner resolves key and calls try with the route until try succeeds, fails
// for good or uses every attempt. It returns the last error for the caller to
// map. A cold placement rejected before dispatch does not use an attempt.
func (r *Router) withOwner(ctx context.Context, key actor.Key, p routePolicy, try func(route) error) error {
	failed := make(map[durable.NodeID]bool)
	for attempt, spillovers := 0, 0; ; {
		if !r.pub.Ready() || r.draining.Load() {
			return actor.ErrUnavailable
		}
		target, err := r.resolve(ctx, key, attempt > 0, failed)
		if err == nil {
			if target.peer.Node == r.pub.Self().Node && r.rejectsLocalCold(target.epoch) {
				err = errColdPlacementRejected
			} else {
				err = try(target)
			}
		}
		if err == nil {
			return nil
		}
		if errors.Is(err, errColdPlacementRejected) {
			if !r.spilloverAllowed(ctx, spillovers) {
				return actor.ErrUnavailable
			}
			spillovers++
			continue
		}
		if !errors.Is(err, actor.ErrMoved) && !errors.Is(err, actor.ErrUnavailable) {
			return err
		}
		r.mu.Lock()
		delete(r.routes, key)
		r.mu.Unlock()
		if attempt == routeAttempts-1 || !p.retry(err) {
			return err
		}
		self := target.peer.Node == r.pub.Self().Node
		if target.epoch == 0 && target.peer.Node != (durable.NodeID{}) && (p.skipSelf || !self) {
			// Skip this cold candidate only. A real owner on the next
			// manifest read still wins, even if this attempt timed out.
			failed[target.peer.Node] = true
			if p.coldFailure != nil {
				if err := p.coldFailure(ctx, target.peer.Node); err != nil {
					return err
				}
			}
		}
		delay := 250 * time.Millisecond << attempt
		select {
		case <-ctx.Done():
			return actor.ErrUnavailable
		case <-time.After(delay + r.Jitter(delay)):
		}
		attempt++
	}
}

func (r *Router) ownerShared(ctx context.Context, key actor.Key) (durable.NodeID, uint64, uint32, error) {
	r.mu.Lock()
	if f, ok := r.ownerCalls[key]; ok {
		r.mu.Unlock()
		select {
		case <-f.done:
			return f.id, f.epoch, f.schema, f.err
		case <-ctx.Done():
			return durable.NodeID{}, 0, 0, ctx.Err()
		}
	}
	f := &ownerFlight{done: make(chan struct{})}
	r.ownerCalls[key] = f
	r.mu.Unlock()

	go func() {
		defer func() {
			if rec := recover(); rec != nil {
				f.err = fmt.Errorf("owner lookup panic: %v", rec)
			}
			r.mu.Lock()
			delete(r.ownerCalls, key)
			r.mu.Unlock()
			close(f.done)
		}()
		lookupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		f.id, f.epoch, f.schema, f.err = r.pub.Owner(lookupCtx, key)
	}()

	select {
	case <-f.done:
		return f.id, f.epoch, f.schema, f.err
	case <-ctx.Done():
		return durable.NodeID{}, 0, 0, ctx.Err()
	}
}

func (r *Router) dispatch(ctx context.Context, req *actor.Request, epoch uint64, resolvedCold bool) (*actor.Response, error) {
	key := actor.Key{Namespace: req.GetNamespace(), ID: req.GetActorId()}
	// Warm resident fast path: skip redundant pre-enqueue Owner GET when this
	// pod already owns the incarnation at epoch under a live lease. Mutations
	// are fenced by manifest CAS and strong reads by session.Validate.
	if r.pub.Ready() {
		warmEpoch := epoch
		if warmEpoch == 0 {
			if ep, ok := r.manager.Cluster(seal.Token{}).LocalEpoch(key); ok {
				warmEpoch = ep
			}
		}
		if warmEpoch != 0 && r.manager.Cluster(seal.Token{}).HasEpoch(key, warmEpoch) {
			resp, err := r.manager.Cluster(seal.Token{}).InvokeAt(ctx, req, warmEpoch)
			if !errors.Is(err, actor.ErrMoved) {
				return resp, err
			}
		}
	}
	if epoch == 0 && resolvedCold {
		return r.manager.Cluster(seal.Token{}).InvokeAt(ctx, req, 0)
	}
	epoch, err := r.localEpoch(ctx, key, epoch)
	if err != nil {
		return nil, err
	}
	return r.manager.Cluster(seal.Token{}).InvokeAt(ctx, req, epoch)
}

func (r *Router) localEpoch(ctx context.Context, key actor.Key, epoch uint64) (uint64, error) {
	id, current, schema, err := r.pub.Owner(ctx, key)
	if err != nil {
		return 0, err
	}
	self := r.pub.Self()
	if !r.supportsLocal(key.Namespace, schema) || epoch != 0 && (id != self.Node || current != epoch) {
		return 0, actor.ErrMoved
	}
	// A cold placement may already have raced another claim. Pin a local
	// winner; do not enqueue against a known live remote owner.
	if id == self.Node {
		epoch = current
	} else if id != (durable.NodeID{}) {
		_, expired, err := r.pub.Observe(ctx, id)
		if err != nil {
			return 0, err
		}
		if !expired {
			return 0, actor.ErrMoved
		}
	}
	return epoch, nil
}

// Cordon marks this node as terminating immediately on SIGTERM so peers stop
// assigning new cold placements or handoffs during the endpoint-propagation
// window, while warm owned actors (epoch != 0) and forwarding continue.
func (r *Router) Cordon(ctx context.Context) {
	if r.cordoned.Swap(true) {
		return
	}
	if err := r.pub.AnnounceCordon(ctx); err != nil {
		r.tel.Log().Warn("announce cordon failed", "error", err)
	}
}

// BeginDrain refuses new work on this node and tells peers that it drains.
func (r *Router) BeginDrain(ctx context.Context) {
	if r.draining.Swap(true) {
		return
	}
	r.cordoned.Store(true)
	if err := r.pub.AnnounceDrain(ctx, false); err != nil {
		r.tel.Log().Warn("announce drain failed", "error", err)
	}
}

// Drain begins draining if needed, releases every local actor and offers each to a
// peer.
func (r *Router) Drain(ctx context.Context) error {
	r.BeginDrain(ctx)
	self := r.pub.Self()
	return r.manager.Drain(func(key actor.Key) {
		r.handoff(ctx, self, key)
	})
}

func (r *Router) handoff(ctx context.Context, self durable.Peer, key actor.Key) {
	call, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	reqSchema, _ := self.SchemaFor(key.Namespace)
	if len(r.schemas) > 0 {
		if local, ok := r.schemas[key.Namespace]; ok {
			reqSchema = local.MaxSchema
		}
	}
	expected := r.schemas[key.Namespace]
	checkedCommitted := false
	for call.Err() == nil {
		now := time.Now()
		r.mu.Lock()
		target := preferredForActor(key, r.peers, reqSchema, expected, self.Node, func(p durable.Peer) bool {
			return !p.Cordoned && !now.Before(r.saturated[p.Node])
		})
		r.mu.Unlock()
		if target.Address == "" {
			if !checkedCommitted {
				checkedCommitted = true
				owner, _, committedSchema, err := r.pub.Owner(call, key)
				if err == nil && owner == (durable.NodeID{}) && committedSchema < reqSchema {
					reqSchema = committedSchema
					continue
				}
			}
			return
		}
		client, release, err := r.Borrow(target)
		if err != nil {
			r.tel.Log().Warn("handoff failed", "from", self.Node, "to", target.Node, "error", err)
			return
		}
		var trailers metadata.MD
		_, err = client.Handoff(r.outgoing(call, route{peer: target}), &pb.HandoffRequest{Namespace: key.Namespace, ActorId: key.ID}, grpc.Trailer(&trailers))
		release()
		if err != nil {
			r.tel.Log().Warn("handoff failed", "from", self.Node, "to", target.Node, "error", err)
		} else {
			r.tel.Log().Info("handoff complete", "from", self.Node, "to", target.Node)
		}
		st := status.Convert(err)
		if st.Code() != codes.FailedPrecondition {
			return
		}
		r.rejected(target.Node, st.Message(), trailers)
		if st.Message() != "WrongNode" && !coldPlacementRejected(st.Message(), trailers) {
			return
		}
	}
}
