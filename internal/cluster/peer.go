package cluster

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log/slog"
	"net"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/seal"
	pb "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// Credentials loads the peer certificate, key and CA from dir. The CA is
// private to this cluster. Boot identity remains a separate
// per-request check even on mutually authenticated, pooled connections.
//
// Each new connection reads the files again, so that a renewed certificate needs
// no restart. If they are invalid, the last good ones stay in use.
func Credentials(dir string, log *slog.Logger) (credentials.TransportCredentials, error) {
	creds, err := loadCredentials(dir)
	if err != nil {
		return nil, err
	}
	c := &reloadingCredentials{TransportCredentials: creds, dir: dir, log: log}
	c.last.Store(&creds)
	return c, nil
}

type reloadingCredentials struct {
	credentials.TransportCredentials // answers everything but handshakes
	dir                              string
	log                              *slog.Logger
	last                             atomic.Pointer[credentials.TransportCredentials]
}

func (c *reloadingCredentials) current() credentials.TransportCredentials {
	creds, err := loadCredentials(c.dir)
	if err != nil {
		c.log.Warn("peer certificate not reloaded", "error", err)
		return *c.last.Load()
	}
	c.last.Store(&creds)
	return creds
}

func (c *reloadingCredentials) ClientHandshake(ctx context.Context, authority string, conn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return c.current().ClientHandshake(ctx, authority, conn)
}

func (c *reloadingCredentials) ServerHandshake(conn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return c.current().ServerHandshake(conn)
}

// Clone shares c: the router never changes the server name.
func (c *reloadingCredentials) Clone() credentials.TransportCredentials { return c }

func loadCredentials(dir string) (credentials.TransportCredentials, error) {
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

// Server returns the gRPC server that peers call. The caller serves and stops it.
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

func (r *Router) retireStreamsLocked(id durable.NodeID) (idle []*grpc.ClientConn) {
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

func (r *Router) retireLocked(id durable.NodeID) (idle []*grpc.ClientConn) {
	idle = r.retireStreamsLocked(id)
	if c := r.conns[id]; c != nil && c.active == 0 {
		idle = append(idle, c.ClientConn)
	}
	delete(r.conns, id)
	return idle
}

// connectTimeout is short enough to try another peer within one call, since the
// address of a dead pod may never answer.
const connectTimeout = 3 * time.Second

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
			grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoff.DefaultConfig, MinConnectTimeout: connectTimeout}),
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
)

var errColdPlacementRejected = errors.New("cold placement rejected before dispatch")

func coldPlacementRejected(reason string, trailers metadata.MD) bool {
	return reason == "NodeSaturated" || reason == "RequestNotDelivered" &&
		(len(trailers.Get(cordonHeader)) > 0 || len(trailers.Get(drainHeader)) > 0 || len(trailers.Get(saturatedHeader)) > 0)
}

func (r *Router) outgoing(ctx context.Context, target route) context.Context {
	md := metadata.Pairs(nodeHeader, target.peer.Node.String())
	r.tel.Inject(ctx, md)
	if target.epoch != 0 {
		md.Set(epochHeader, strconv.FormatUint(target.epoch, 10))
	}
	return metadata.NewOutgoingContext(ctx, md)
}

func (r *Router) admit(ctx context.Context) (uint64, error) {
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

// ForwardInvoke serves a request that a peer routed to this node.
func (r *Router) ForwardInvoke(ctx context.Context, req *actor.Request) (_ *actor.Response, err error) {
	ctx, done := r.tel.Start(r.tel.Incoming(ctx), "forward")
	defer func() { done(err) }()
	epoch, err := r.admit(ctx)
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
	case errors.Is(err, actor.ErrMigration):
		return nil, status.Error(codes.Internal, "MigrationFailed")
	case errors.Is(err, actor.ErrStorageFull):
		return nil, status.Error(codes.Internal, "StorageFull")
	default:
		return nil, status.Error(codes.Aborted, "RequestDelivered")
	}
}

// Handoff warms an actor that a draining peer released.
func (r *Router) Handoff(ctx context.Context, req *pb.HandoffRequest) (*actor.Response, error) {
	if _, err := r.admit(ctx); err != nil {
		return nil, err
	}
	key := actor.Key{Namespace: req.Namespace, ID: req.ActorId}
	err := r.manager.Cluster(seal.Token{}).WarmIf(ctx, key, func() error {
		epoch, err := r.admit(ctx)
		if err != nil {
			return err
		}
		owner, _, schema, err := r.pub.Owner(ctx, key)
		if err != nil || owner != (durable.NodeID{}) || epoch != 0 || !r.supportsLocal(key.Namespace, schema) {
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
	var sentTo peer.Peer
	res, err := client.ForwardInvoke(r.outgoing(ctx, target), req, grpc.Trailer(&trailers), grpc.Peer(&sentTo))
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
	case codes.Internal:
		switch st.Message() {
		case "MigrationFailed":
			return nil, actor.ErrMigration
		case "StorageFull":
			return nil, actor.ErrStorageFull
		}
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
	if target.epoch == 0 && sentTo.Addr == nil {
		return nil, actor.ErrMoved // no connection, so nothing was sent
	}
	// Transport errors (including Unavailable) are ambiguous after send.
	return nil, actor.ErrUnavailable
}

func (r *Router) rejected(id durable.NodeID, reason string, trailers metadata.MD) {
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
			r.saturated = make(map[durable.NodeID]time.Time)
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
