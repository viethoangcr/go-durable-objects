package cluster

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
	"strconv"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
	pb "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// The CA is private to this cluster. Boot identity remains a separate
// per-request check even on mutually authenticated, pooled connections.
func Credentials(dir string) (credentials.TransportCredentials, error) {
	cert, err := tls.LoadX509KeyPair(dir+"/tls.crt", dir+"/tls.key")
	if err != nil {
		return nil, err
	}
	pem, err := os.ReadFile(dir + "/ca.crt")
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, errors.New("invalid peer CA")
	}
	return credentials.NewTLS(&tls.Config{
		MinVersion: tls.VersionTLS13, ServerName: "godo-peers",
		ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots, RootCAs: roots,
		Certificates: []tls.Certificate{cert},
	}), nil
}

func (r *Router) Server(opts ...grpc.ServerOption) *grpc.Server {
	s := grpc.NewServer(append(opts, grpc.Creds(r.creds.Clone()), grpc.MaxConcurrentStreams(10000),
		grpc.InitialConnWindowSize(16<<20), grpc.InitialWindowSize(1<<20),
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: 15 * time.Second, Timeout: 5 * time.Second}),
		grpc.MaxRecvMsgSize(actor.DefaultMaxBytes), grpc.MaxSendMsgSize(actor.DefaultMaxBytes),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true}))...)
	pb.RegisterInternalActorServiceServer(s, r)
	return s
}

// Router.mu protects the reference count and the pool. Once detached, the
// last borrower closes this exact connection, even if its ID is pooled again.
type peerConn struct {
	*grpc.ClientConn
	active int
}

const (
	maxStreamPeers = 64
	streamShards   = 4
)

type streamPool struct {
	shards [streamShards]*peerConn
	active int
}

func (r *Router) retireStreamsLocked(id store.ID) (idle []*grpc.ClientConn) {
	pool := r.streams[id]
	if pool == nil {
		return nil
	}
	delete(r.streams, id)
	if pool.active == 0 {
		r.streamPeers--
	}
	for _, c := range pool.shards {
		if c != nil && c.active == 0 {
			idle = append(idle, c.ClientConn)
		}
	}
	return idle
}

func (r *Router) retireLocked(id store.ID) (idle []*grpc.ClientConn) {
	idle = r.retireStreamsLocked(id)
	if c := r.conns[id]; c != nil && c.active == 0 {
		idle = append(idle, c.ClientConn)
	}
	delete(r.conns, id)
	return idle
}

func (r *Router) borrow(p durable.Peer) (pb.InternalActorServiceClient, func(), error) {
	return r.borrowPeer(p, -1)
}

func (r *Router) borrowPeer(p durable.Peer, shard int) (pb.InternalActorServiceClient, func(), error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.conns == nil || r.wrong[p.Node] {
		return nil, nil, actor.ErrMoved
	}
	c := r.conns[p.Node]
	var pool *streamPool
	if shard >= 0 {
		pool = r.streams[p.Node]
		if pool == nil {
			if r.streamPeers >= maxStreamPeers {
				return nil, nil, actor.ErrOverloaded
			}
			pool = new(streamPool)
		}
		c = pool.shards[shard]
	}
	if c == nil {
		conn, err := grpc.NewClient("passthrough:///"+p.Address, grpc.WithTransportCredentials(r.creds.Clone()),
			grpc.WithInitialConnWindowSize(16<<20), grpc.WithInitialWindowSize(1<<20),
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(actor.DefaultMaxBytes), grpc.MaxCallSendMsgSize(actor.DefaultMaxBytes)),
			grpc.WithDisableRetry(), grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 15 * time.Second, Timeout: 5 * time.Second, PermitWithoutStream: true}))
		if err != nil {
			return nil, nil, actor.ErrMoved
		}
		c = &peerConn{ClientConn: conn}
		if pool == nil {
			r.conns[p.Node] = c
		} else {
			if r.streams[p.Node] == nil {
				r.streams[p.Node] = pool
				r.streamPeers++
			}
			pool.shards[shard] = c
		}
	}
	c.active++
	if pool != nil {
		pool.active++
	}
	release := func() {
		var idle []*grpc.ClientConn
		r.mu.Lock()
		c.active--
		detached := r.conns[p.Node] != c
		if pool != nil {
			pool.active--
			detached = r.streams[p.Node] != pool
			if pool.active == 0 {
				if detached {
					r.streamPeers--
				} else if r.streamPeers >= maxStreamPeers/2 {
					idle = r.retireStreamsLocked(p.Node)
				}
			}
		}
		if detached && c.active == 0 {
			idle = append(idle, c.ClientConn)
		}
		r.mu.Unlock()
		closeIdle(idle)
	}
	return pb.NewInternalActorServiceClient(c), release, nil
}

const (
	nodeHeader      = "x-expected-node-id"
	epochHeader     = "x-expected-epoch"
	drainHeader     = "x-node-draining"
	cordonHeader    = "x-node-cordoned"
	saturatedHeader = "x-node-saturated"
	syncHeader      = "x-actor-sync"
)

var errColdPlacementRejected = errors.New("cold placement rejected before dispatch")

func coldPlacementRejected(reason string, trailers metadata.MD) bool {
	return reason == "NodeSaturated" || reason == "RequestNotDelivered" &&
		(len(trailers.Get(cordonHeader)) > 0 || len(trailers.Get(drainHeader)) > 0 || len(trailers.Get(saturatedHeader)) > 0)
}

func outgoing(ctx context.Context, target route) context.Context {
	md := metadata.Pairs(nodeHeader, target.peer.Node.String())
	telemetry.Inject(ctx, md)
	if target.epoch != 0 {
		md.Set(epochHeader, strconv.FormatUint(target.epoch, 10))
	}
	if actor.RequireDurableFromContext(ctx) {
		md.Set(syncHeader, "true")
	}
	return metadata.NewOutgoingContext(ctx, md)
}

func (r *Router) admit(ctx context.Context) (uint64, error) {
	return r.admitKey(ctx, actor.Key{})
}

func (r *Router) admitKey(ctx context.Context, key actor.Key) (uint64, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	id := md.Get(nodeHeader)
	if len(id) != 1 || id[0] != r.pub.Self().Node.String() {
		return 0, status.Error(codes.FailedPrecondition, "WrongNode")
	}
	if r.draining.Load() || !r.pub.Ready() {
		if r.draining.Load() {
			grpc.SetTrailer(ctx, metadata.Pairs(drainHeader, "1"))
		}
		return 0, status.Error(codes.FailedPrecondition, "RequestNotDelivered")
	}
	values := md.Get(epochHeader)
	if len(values) == 0 {
		if key.Namespace != "" && r.isRendezvousEphemeral(key.Namespace) {
			if _, moved := r.handedOffPeer(key); moved || (r.manager != nil && r.manager.HasResident(key)) {
				return 0, nil
			}
		}
		if r.cordoned.Load() {
			grpc.SetTrailer(ctx, metadata.Pairs(cordonHeader, "1"))
			return 0, status.Error(codes.FailedPrecondition, "RequestNotDelivered")
		}
		if r.selfSaturated() {
			grpc.SetTrailer(ctx, metadata.Pairs(saturatedHeader, "1"))
			return 0, status.Error(codes.FailedPrecondition, "RequestNotDelivered")
		}
		return 0, nil
	}
	epoch, err := strconv.ParseUint(values[0], 10, 64)
	if len(values) != 1 || err != nil || epoch == 0 {
		return 0, status.Error(codes.FailedPrecondition, "ActorMoved")
	}
	return epoch, nil
}

func (r *Router) ForwardInvoke(ctx context.Context, req *actor.Request) (_ *actor.Response, err error) {
	inCtx := telemetry.Incoming(ctx)
	if vals := metadata.ValueFromIncomingContext(ctx, syncHeader); len(vals) > 0 && (vals[0] == "true" || vals[0] == "1") {
		inCtx = actor.WithRequireDurable(inCtx)
	}
	ctx, done := telemetry.Start(inCtx, "forward")
	defer func() { done(err) }()
	key := actor.Key{Namespace: req.GetNamespace(), ID: req.GetActorId()}
	epoch, err := r.admitKey(ctx, key)
	if err != nil {
		return nil, err
	}
	if !r.hasNamespace(req.GetNamespace()) {
		return nil, status.Error(codes.FailedPrecondition, "ActorMoved")
	}
	res, err := r.dispatch(ctx, req, epoch, false)
	switch {
	case err == nil:
		return res, nil
	case errors.Is(err, actor.ErrOverloaded):
		grpc.SetTrailer(ctx, metadata.Pairs("overloaded", "true"))
		return nil, status.Error(codes.ResourceExhausted, "Overloaded")
	case errors.Is(err, actor.ErrMoved):
		return nil, status.Error(codes.FailedPrecondition, "ActorMoved")
	case errors.Is(err, actor.ErrConflict):
		return nil, status.Error(codes.AlreadyExists, "conflict")
	case errors.Is(err, actor.ErrInvalid):
		return nil, status.Error(codes.InvalidArgument, "invalid request")
	case errors.Is(err, actor.ErrNotFound):
		return nil, status.Error(codes.NotFound, "not found")
	default:
		return nil, status.Error(codes.Aborted, "RequestDelivered")
	}
}

func (r *Router) Sync(ctx context.Context, req *pb.HandoffRequest) (*actor.Response, error) {
	ctx = telemetry.Incoming(ctx)
	if _, err := r.admit(ctx); err != nil {
		return nil, err
	}
	key := actor.Key{Namespace: req.GetNamespace(), ID: req.GetActorId()}
	err := r.manager.Sync(ctx, key)
	switch {
	case err == nil:
		return &actor.Response{}, nil
	case errors.Is(err, actor.ErrInvalid):
		return nil, status.Error(codes.InvalidArgument, "invalid request")
	case errors.Is(err, actor.ErrNotFound):
		return nil, status.Error(codes.NotFound, "not found")
	case errors.Is(err, actor.ErrOverloaded):
		return nil, status.Error(codes.ResourceExhausted, "Overloaded")
	default:
		return nil, status.Error(codes.Aborted, "sync failed")
	}
}

func (r *Router) Handoff(ctx context.Context, req *pb.HandoffRequest) (*actor.Response, error) {
	if _, err := r.admit(ctx); err != nil {
		return nil, err
	}
	key := actor.Key{Namespace: req.Namespace, ID: req.ActorId}
	if r.isEphemeral(req.Namespace) {
		if req.HandoffKey == "" || !r.supportsLocal(req.Namespace, req.Schema) {
			return nil, status.Error(codes.FailedPrecondition, "ActorMoved")
		}
		if !r.isRendezvousEphemeral(req.Namespace) {
			owner, _, _, err := r.pub.Owner(ctx, key)
			if err != nil || owner != (store.ID{}) {
				return nil, status.Error(codes.FailedPrecondition, "ActorMoved")
			}
		}
		hs, ok := r.pub.(ephemeralHandoffStore)
		if !ok {
			return nil, status.Error(codes.FailedPrecondition, "ActorMoved")
		}
		data, err := hs.TakeEphemeralHandoff(ctx, key, req.HandoffKey)
		if err != nil {
			if errors.Is(err, actor.ErrInvalid) || errors.Is(err, actor.ErrNotFound) {
				return nil, status.Error(codes.FailedPrecondition, "ActorMoved")
			}
			return nil, status.Error(codes.Aborted, "handoff download failed")
		}
		if err := r.manager.InstallEphemeral(ctx, key, data, req.Schema); err != nil {
			switch {
			case errors.Is(err, actor.ErrOverloaded):
				grpc.SetTrailer(ctx, metadata.Pairs(saturatedHeader, "1"))
				return nil, status.Error(codes.FailedPrecondition, "NodeSaturated")
			case errors.Is(err, actor.ErrConflict):
				return nil, status.Error(codes.FailedPrecondition, "ActorAlreadyActive")
			case errors.Is(err, actor.ErrMoved):
				return nil, status.Error(codes.FailedPrecondition, "ActorMoved")
			default:
				return nil, status.Error(codes.Aborted, "handoff install failed")
			}
		}
		return &actor.Response{}, nil
	}
	err := r.manager.WarmIf(ctx, key, func() error {
		epoch, err := r.admit(ctx)
		if err != nil {
			return err
		}
		owner, _, schema, err := r.pub.Owner(ctx, key)
		if err != nil || owner != (store.ID{}) || epoch != 0 || !r.supportsLocal(key.Namespace, schema) {
			return status.Error(codes.FailedPrecondition, "ActorMoved")
		}
		return nil
	})
	if err != nil {
		if status.Code(err) == codes.FailedPrecondition {
			return nil, err
		}
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		return nil, status.Error(codes.Aborted, "handoff failed")
	}
	return &actor.Response{}, nil
}

func (r *Router) forward(ctx context.Context, req *actor.Request, target route) (*actor.Response, error) {
	client, release, err := r.Borrow(target.peer)
	if err != nil {
		return nil, err
	}
	defer release()
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	var trailers metadata.MD
	res, err := client.ForwardInvoke(outgoing(ctx, target), req, grpc.Trailer(&trailers))
	if err == nil {
		return res, nil
	}
	id := target.peer.Node
	st := status.Convert(err)
	switch st.Code() {
	case codes.ResourceExhausted:
		if tag := trailers.Get("overloaded"); len(tag) == 1 && tag[0] == "true" {
			return nil, actor.ErrOverloaded
		}
		// A transport limit can discard a committed response. Stop here
		// without asserting non-delivery or replaying an oversized message.
		return nil, errors.New("peer transport limit")
	case codes.InvalidArgument:
		return nil, actor.ErrInvalid
	case codes.NotFound:
		return nil, actor.ErrNotFound
	case codes.AlreadyExists:
		return nil, actor.ErrConflict
	case codes.FailedPrecondition:
		r.rejected(id, st.Message(), trailers)
		if target.epoch == 0 && coldPlacementRejected(st.Message(), trailers) {
			return nil, errColdPlacementRejected
		}
		switch st.Message() {
		case "WrongNode", "ActorMoved", "RequestNotDelivered", "NodeSaturated":
			return nil, actor.ErrMoved
		}
	}
	// Transport errors (including Unavailable) are ambiguous after send.
	return nil, actor.ErrUnavailable
}

func (r *Router) rejected(id store.ID, reason string, trailers metadata.MD) {
	var idle []*grpc.ClientConn
	r.mu.Lock()
	if reason == "WrongNode" {
		r.wrong[id] = true
		idle = r.retireLocked(id)
	}
	if reason == "WrongNode" || len(trailers.Get(drainHeader)) > 0 {
		r.markDrainingLocked(id)
	}
	if peer, ok := r.peers[id]; ok && len(trailers.Get(cordonHeader)) > 0 {
		peer.Cordoned = true
		r.peers[id] = peer
	}
	if reason == "NodeSaturated" || len(trailers.Get(saturatedHeader)) > 0 {
		if r.saturated == nil {
			r.saturated = make(map[store.ID]time.Time)
		}
		ttl := r.saturatedTTL
		if ttl <= 0 {
			ttl = defaultSaturatedTTL
		}
		r.saturated[id] = time.Now().Add(ttl)
	}
	r.mu.Unlock()
	closeIdle(idle)
}
