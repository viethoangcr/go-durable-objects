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

type route struct {
	peer  durable.Peer
	epoch uint64
	at    time.Time
}

type directory interface {
	Self() durable.Peer
	Ready() bool
	Discover(context.Context, map[store.ID]durable.Peer) (map[store.ID]durable.Peer, error)
	Owner(context.Context, actor.Key) (store.ID, uint64, uint32, error)
	Observe(context.Context, store.ID) (durable.Peer, bool, error)
	AnnounceDrain(context.Context, bool) error
}

type ownerFlight struct {
	done   chan struct{}
	id     store.ID
	epoch  uint64
	schema uint32
	err    error
}

type ephemeralHandoffStore interface {
	PutEphemeralHandoff(ctx context.Context, key actor.Key, data []byte) (string, error)
	TakeEphemeralHandoff(ctx context.Context, key actor.Key, handoffKey string) ([]byte, error)
	DeleteEphemeralHandoff(ctx context.Context, handoffKey string)
}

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
	peers                  map[store.ID]durable.Peer
	routes                 map[actor.Key]route
	handedOff              map[actor.Key]durable.Peer
	ownerCalls             map[actor.Key]*ownerFlight
	conns                  map[store.ID]*peerConn
	streams                map[store.ID]*streamPool
	streamPeers            int // includes detached pools with active borrowers
	wrong                  map[store.ID]bool
	saturated              map[store.ID]time.Time
	saturatedTTL           time.Duration
	streamHandshakeTimeout time.Duration
	cancel                 context.CancelFunc
	done                   chan struct{}
}

func New(ctx context.Context, p directory, m *actor.Manager, registry actor.Registry, creds credentials.TransportCredentials, ttl time.Duration, tel *telemetry.Telemetry) (*Router, error) {
	peers, err := p.Discover(ctx, nil)
	if err != nil {
		return nil, err
	}
	run, cancel := context.WithCancel(context.Background())
	r := &Router{
		pub: p, manager: m, registry: registry, tel: cmp.Or(tel, telemetry.Detached()), schemas: durable.RegistrySchemas(registry), creds: creds, peers: peers,
		routes: make(map[actor.Key]route), handedOff: make(map[actor.Key]durable.Peer),
		ownerCalls: make(map[actor.Key]*ownerFlight),
		conns:      make(map[store.ID]*peerConn), streams: make(map[store.ID]*streamPool),
		wrong: make(map[store.ID]bool), saturated: make(map[store.ID]time.Time),
		saturatedTTL: defaultSaturatedTTL, cancel: cancel, done: make(chan struct{}),
	}
	r.Borrow, r.Jitter = r.borrow, rand.N[time.Duration]
	go r.discover(run, ttl/6)
	return r, nil
}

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
func (r *Router) detachMissingLocked(next map[store.ID]durable.Peer) []*grpc.ClientConn {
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
	for key, peer := range r.handedOff {
		if _, ok := next[peer.Node]; !ok {
			delete(r.handedOff, key)
		}
	}
	return idle
}

func closeIdle(idle []*grpc.ClientConn) {
	for _, c := range idle {
		c.Close()
	}
}

func (r *Router) markDrainingLocked(id store.ID) {
	if peer, ok := r.peers[id]; ok {
		peer.Draining = true
		r.peers[id] = peer
	}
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

func (r *Router) isEphemeral(ns string) bool {
	return r.registry[ns].Ephemeral
}

func (r *Router) isRendezvousEphemeral(ns string) bool {
	def := r.registry[ns]
	return def.Ephemeral && def.RendezvousRouting
}

func (r *Router) handedOffPeer(key actor.Key) (durable.Peer, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p, ok := r.handedOff[key]
	return p, ok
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

func preferredSystem(key actor.Key, peers map[store.ID]durable.Peer) durable.Peer {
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
func preferred(key actor.Key, peers map[store.ID]durable.Peer, schema uint32, exclude store.ID) durable.Peer {
	return preferredForActor(key, peers, schema, durable.NamespaceSchema{}, exclude, nil)
}

func preferredForActor(key actor.Key, peers map[store.ID]durable.Peer, schema uint32, expected durable.NamespaceSchema, exclude store.ID, eligible func(durable.Peer) bool) durable.Peer {
	var best durable.Peer
	var score [32]byte
	for id, p := range peers {
		if p.Draining || p.Address == "" || !p.SupportsNamespace(key.Namespace, schema, expected) || id == exclude || eligible != nil && !eligible(p) {
			continue
		}
		h := sha256.Sum256([]byte(key.Namespace + "\x00" + key.ID + "\x00" + id.String()))
		if best.Address != "" {
			wins := bytes.Compare(h[:], score[:]) > 0
			if exclude != (store.ID{}) {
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

func (r *Router) resolve(ctx context.Context, key actor.Key, refresh bool, failed map[store.ID]bool) (route, error) {
	if r.isRendezvousEphemeral(key.Namespace) {
		return r.resolveEphemeral(key, failed)
	}
	r.mu.Lock()
	cached, ok := r.routes[key]
	cachedPeer, present := r.peers[cached.peer.Node]
	wrong := r.wrong[cached.peer.Node]
	r.mu.Unlock()
	isSelf := cached.peer.Node == r.pub.Self().Node
	if ok && !refresh && !wrong && (isSelf || (present && !cachedPeer.Draining)) && time.Since(cached.at) < 30*time.Second {
		return cached, nil
	}
	id, epoch, schema, err := r.ownerShared(ctx, key)
	if err != nil {
		return route{}, err
	}
	if id != (store.ID{}) {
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
	return r.manager != nil && r.manager.Saturated()
}

func (r *Router) resolveEphemeral(key actor.Key, failed map[store.ID]bool) (route, error) {
	self := r.pub.Self()
	r.mu.Lock()
	defer r.mu.Unlock()
	if target, ok := r.handedOff[key]; ok && !failed[target.Node] && !r.wrong[target.Node] {
		return route{peer: target}, nil
	}
	// While cordoned (before AnnounceDrain), keep serving already-resident
	// ephemeral actors locally until Transfer-Before-Drain hands them off.
	if r.cordoned.Load() && !r.draining.Load() && !failed[self.Node] && r.manager != nil && r.manager.HasResident(key) {
		if p := r.peers[self.Node]; p.Address != "" {
			return route{peer: p}, nil
		}
		return route{peer: self}, nil
	}
	peer, err := r.pickEphemeralPeerLocked(key, failed, time.Now())
	return route{peer: peer}, err
}

func (r *Router) pickEphemeralPeerLocked(key actor.Key, failed map[store.ID]bool, now time.Time) (durable.Peer, error) {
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
	var expected durable.NamespaceSchema
	if len(r.schemas) > 0 {
		var ok bool
		expected, ok = r.schemas[key.Namespace]
		if !ok {
			return durable.Peer{}, actor.ErrNotFound
		}
	}
	// Pure deterministic Rendezvous hashing without localFirst so every replica
	// agrees on a single owner for ephemeral keys without storage lookups.
	peer := preferredForActor(key, r.peers, 0, expected, store.ID{}, eligible)
	if peer.Address != "" {
		return peer, nil
	}
	if saturated {
		return durable.Peer{}, actor.ErrOverloaded
	}
	return durable.Peer{}, actor.ErrUnavailable
}

func (r *Router) pickColdPeerLocked(key actor.Key, id store.ID, failed map[store.ID]bool, schema uint32, now time.Time) (durable.Peer, error) {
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
	peer := preferredForActor(key, r.peers, schema, expected, store.ID{}, func(p durable.Peer) bool {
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
			if now.Sub(v.at) >= 30*time.Second {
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

func (r *Router) rejectsLocalCold(key actor.Key, epoch uint64) bool {
	if epoch != 0 {
		return false
	}
	if r.draining.Load() {
		return true
	}
	if r.isRendezvousEphemeral(key.Namespace) && r.manager != nil && r.manager.HasResident(key) {
		return false
	}
	return r.cordoned.Load() || r.selfSaturated()
}

func (r *Router) Invoke(ctx context.Context, req *actor.Request) (*actor.Response, error) {
	key := actor.Key{Namespace: req.GetNamespace(), ID: req.GetActorId()}
	def, ok := r.registry[key.Namespace]
	method := def.Methods[req.GetMethod()]
	if key.Namespace == "" || key.ID == "" || req.GetMethod() == "" {
		return nil, actor.ErrInvalid
	}
	if !ok || method.Handle == nil {
		return nil, actor.ErrNotFound
	}
	if def.Ephemeral && actor.RequireDurableFromContext(ctx) {
		return nil, actor.ErrInvalid
	}
	if !def.Ephemeral && !method.ReadOnly && req.IdempotencyKey == "" {
		return nil, actor.ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	failed := make(map[store.ID]bool)
	unknown := false
	for attempt, spillovers := 0, 0; ; {
		if !r.pub.Ready() || r.draining.Load() {
			return nil, actor.ErrUnavailable
		}
		target, err := r.resolve(ctx, key, attempt > 0, failed)
		var response *actor.Response
		if err == nil {
			switch {
			case target.peer.Node == r.pub.Self().Node && r.rejectsLocalCold(key, target.epoch):
				err = errColdPlacementRejected
			case target.peer.Node == r.pub.Self().Node:
				response, err = r.dispatch(ctx, req, target.epoch, target.epoch == 0)
			default:
				response, err = r.forward(ctx, req, target)
			}
			if errors.Is(err, actor.ErrUnavailable) && !errors.Is(err, actor.ErrMoved) {
				unknown = true
			}
		}
		if err == nil {
			if !r.isRendezvousEphemeral(key.Namespace) {
				if target.epoch == 0 && target.peer.Node == r.pub.Self().Node {
					if ep, ok := r.manager.LocalEpoch(key); ok {
						target.epoch = ep
					}
				}
				if target.epoch != 0 {
					r.mu.Lock()
					r.cacheRouteLocked(key, route{peer: target.peer, epoch: target.epoch, at: time.Now()})
					r.mu.Unlock()
				}
			}
			return response, nil
		}
		if errors.Is(err, errColdPlacementRejected) {
			if !r.spilloverAllowed(ctx, spillovers) {
				return nil, actor.ErrUnavailable
			}
			spillovers++
			continue
		}
		if !errors.Is(err, actor.ErrMoved) && !errors.Is(err, actor.ErrUnavailable) {
			// Rejection on a later attempt cannot settle a lost response.
			if unknown {
				return nil, actor.ErrUnavailable
			}
			if errors.Is(err, store.ErrThrottled) {
				return nil, actor.ErrOverloaded
			}
			if errors.Is(err, actor.ErrInvalid) || errors.Is(err, actor.ErrConflict) || errors.Is(err, actor.ErrNotFound) || errors.Is(err, actor.ErrOverloaded) {
				return nil, err
			}
			return nil, actor.ErrUnavailable
		}
		r.mu.Lock()
		delete(r.routes, key)
		r.mu.Unlock()
		if attempt >= 4 || !retry(err, method) {
			return nil, actor.ErrUnavailable
		}
		if target.epoch == 0 && target.peer.Node != (store.ID{}) && target.peer.Node != r.pub.Self().Node {
			// Skip this cold candidate only. A real owner on the next
			// manifest read still wins, even if this attempt timed out.
			id := target.peer.Node
			failed[id] = true
			if !r.isRendezvousEphemeral(key.Namespace) {
				peer, _, e := r.pub.Observe(ctx, id)
				if errors.Is(e, actor.ErrOverloaded) || errors.Is(e, store.ErrThrottled) {
					if unknown {
						return nil, actor.ErrUnavailable
					}
					return nil, actor.ErrOverloaded
				}
				if e == nil && peer.Draining {
					r.mu.Lock()
					r.markDrainingLocked(id)
					r.mu.Unlock()
				}
			}
		}
		delay := 250 * time.Millisecond << attempt
		select {
		case <-ctx.Done():
			return nil, actor.ErrUnavailable
		case <-time.After(delay + r.Jitter(delay)):
		}
		attempt++
	}
}

func (r *Router) ownerShared(ctx context.Context, key actor.Key) (store.ID, uint64, uint32, error) {
	r.mu.Lock()
	if f, ok := r.ownerCalls[key]; ok {
		r.mu.Unlock()
		select {
		case <-f.done:
			return f.id, f.epoch, f.schema, f.err
		case <-ctx.Done():
			return store.ID{}, 0, 0, ctx.Err()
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
		return store.ID{}, 0, 0, ctx.Err()
	}
}

func (r *Router) dispatch(ctx context.Context, req *actor.Request, epoch uint64, resolvedCold bool) (*actor.Response, error) {
	key := actor.Key{Namespace: req.GetNamespace(), ID: req.GetActorId()}
	if r.isRendezvousEphemeral(key.Namespace) {
		if target, ok := r.handedOffPeer(key); ok && target.Node != r.pub.Self().Node {
			return r.forward(ctx, req, route{peer: target})
		}
		return r.manager.InvokeAt(ctx, req, 0)
	}
	// Warm resident fast path: skip redundant pre-enqueue Owner GET when this
	// pod already owns the incarnation at epoch under a live lease. Mutations
	// are fenced by manifest CAS and strong reads by session.Validate.
	if r.pub.Ready() {
		warmEpoch := epoch
		if warmEpoch == 0 {
			if ep, ok := r.manager.LocalEpoch(key); ok {
				warmEpoch = ep
			}
		}
		if warmEpoch != 0 && r.manager.HasEpoch(key, warmEpoch) {
			resp, err := r.manager.InvokeAt(ctx, req, warmEpoch)
			if !errors.Is(err, actor.ErrMoved) {
				return resp, err
			}
		}
	}
	if epoch == 0 && resolvedCold {
		return r.manager.InvokeAt(ctx, req, 0)
	}
	epoch, err := r.localEpoch(ctx, key, epoch)
	if err != nil {
		return nil, err
	}
	return r.manager.InvokeAt(ctx, req, epoch)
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
	} else if id != (store.ID{}) {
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
	if publisher, ok := r.pub.(interface{ AnnounceCordon(context.Context) error }); ok {
		if err := publisher.AnnounceCordon(ctx); err != nil {
			r.tel.Log().Warn("announce cordon failed", "error", err)
		}
	}
}

func (r *Router) BeginDrain(ctx context.Context) {
	if r.draining.Swap(true) {
		return
	}
	r.cordoned.Store(true)
	if err := r.pub.AnnounceDrain(ctx, false); err != nil {
		r.tel.Log().Warn("announce drain failed", "error", err)
	}
}

func (r *Router) Drain(ctx context.Context) {
	_ = r.DrainErr(ctx)
}

func (r *Router) DrainErr(ctx context.Context) error {
	r.Cordon(ctx)
	self := r.pub.Self()
	// Phase 1 (before AnnounceDrain): Transfer-Before-Drain for opt-in
	// Rendezvous ephemeral actors while this pod is still in the ring, then
	// redirect straggling requests via handedOff until exit.
	r.manager.DrainRendezvousEphemeral(func(key actor.Key, data []byte, schema uint32) {
		r.handoffEphemeral(ctx, self, key, data, schema, true)
	})
	// Phase 2: Announce draining, then drain default lazy-claim ephemeral
	// actors (releasing leader.json owner + transferring stateful snapshots)
	// and durable actors (PublishAndRelease + warm handoff).
	r.BeginDrain(ctx)
	r.manager.DrainEphemeral(func(key actor.Key, data []byte, schema uint32) {
		r.handoffEphemeral(ctx, self, key, data, schema, false)
	})
	return r.manager.DrainErr(func(key actor.Key) {
		r.handoff(ctx, self, key)
	})
}

func (r *Router) handoffEphemeral(ctx context.Context, self durable.Peer, key actor.Key, data []byte, schema uint32, recordRedirect bool) {
	hs, ok := r.pub.(ephemeralHandoffStore)
	if !ok || len(data) == 0 {
		return
	}
	call, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	expected := r.schemas[key.Namespace]
	failed := make(map[store.ID]bool)
	var handoffKey string
	for call.Err() == nil {
		now := time.Now()
		r.mu.Lock()
		target := preferredForActor(key, r.peers, schema, expected, self.Node, func(p durable.Peer) bool {
			return !failed[p.Node] && !p.Cordoned && !now.Before(r.saturated[p.Node])
		})
		r.mu.Unlock()
		if target.Address == "" {
			if handoffKey != "" {
				hs.DeleteEphemeralHandoff(call, handoffKey)
			}
			return
		}
		if handoffKey == "" {
			var err error
			handoffKey, err = hs.PutEphemeralHandoff(call, key, data)
			if err != nil {
				r.tel.Log().Warn("ephemeral handoff upload failed", "from", self.Node, "to", target.Node, "error", err)
				return
			}
		}
		client, release, err := r.Borrow(target)
		if err != nil {
			r.tel.Log().Warn("ephemeral handoff borrow failed", "from", self.Node, "to", target.Node, "error", err)
			failed[target.Node] = true
			continue
		}
		var trailers metadata.MD
		_, err = client.Handoff(r.outgoing(call, route{peer: target}), &pb.HandoffRequest{
			Namespace:  key.Namespace,
			ActorId:    key.ID,
			HandoffKey: handoffKey,
			Schema:     schema,
		}, grpc.Trailer(&trailers))
		release()
		if err == nil {
			if recordRedirect {
				r.mu.Lock()
				r.handedOff[key] = target
				r.mu.Unlock()
			}
			return
		}
		r.tel.Log().Warn("ephemeral handoff failed", "from", self.Node, "to", target.Node, "error", err)
		st := status.Convert(err)
		if st.Code() == codes.FailedPrecondition {
			r.rejected(target.Node, st.Message(), trailers)
			if st.Message() == "WrongNode" || coldPlacementRejected(st.Message(), trailers) {
				failed[target.Node] = true
				continue
			}
		}
		hs.DeleteEphemeralHandoff(call, handoffKey)
		return
	}
	if handoffKey != "" {
		hs.DeleteEphemeralHandoff(context.Background(), handoffKey)
	}
}

// SyncActor flushes any buffered provisional write-behind mutations for key on
// its current warm owner. It returns nil when key is absent, idle, or clean,
// and ErrInvalid on ephemeral namespaces.
func (r *Router) SyncActor(ctx context.Context, key actor.Key) error {
	if key.Namespace == "" || key.ID == "" {
		return actor.ErrInvalid
	}
	def, ok := r.registry[key.Namespace]
	if !ok {
		return actor.ErrNotFound
	}
	if def.Ephemeral {
		return actor.ErrInvalid
	}
	if !r.pub.Ready() || r.draining.Load() {
		return actor.ErrUnavailable
	}
	if r.manager != nil && r.manager.HasResident(key) {
		if _, ok := r.manager.LocalEpoch(key); ok {
			return r.manager.Sync(ctx, key)
		}
	}
	id, epoch, _, err := r.ownerShared(ctx, key)
	if err != nil {
		return err
	}
	if id == (store.ID{}) {
		return nil
	}
	if id == r.pub.Self().Node {
		return r.manager.Sync(ctx, key)
	}
	r.mu.Lock()
	p, found := r.peers[id]
	wrong := r.wrong[id]
	r.mu.Unlock()
	if !found || wrong || p.Draining {
		var expired bool
		p, expired, err = r.pub.Observe(ctx, id)
		if err != nil {
			return err
		}
		if expired {
			return nil
		}
	}
	if p.Address == "" {
		return actor.ErrUnavailable
	}
	client, release, err := r.Borrow(p)
	if err != nil {
		return err
	}
	defer release()
	_, err = client.Sync(r.outgoing(ctx, route{peer: p, epoch: epoch}), &pb.HandoffRequest{
		Namespace: key.Namespace,
		ActorId:   key.ID,
	})
	if err == nil {
		return nil
	}
	st := status.Convert(err)
	switch st.Code() {
	case codes.InvalidArgument:
		return actor.ErrInvalid
	case codes.NotFound:
		return actor.ErrNotFound
	case codes.ResourceExhausted:
		return actor.ErrOverloaded
	default:
		return actor.ErrUnavailable
	}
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
				if err == nil && owner == (store.ID{}) && committedSchema < reqSchema {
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
