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

func (r *Router) retireLocked(id store.ID) *grpc.ClientConn {
	c := r.conns[id]
	delete(r.conns, id)
	if c != nil && c.active == 0 {
		return c.ClientConn
	}
	return nil
}

func (r *Router) borrow(p durable.Peer) (pb.InternalActorServiceClient, func(), error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.conns == nil || r.wrong[p.Node] {
		return nil, nil, actor.ErrMoved
	}
	c := r.conns[p.Node]
	if c == nil {
		conn, err := grpc.NewClient("passthrough:///"+p.Address, grpc.WithTransportCredentials(r.creds.Clone()),
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(actor.DefaultMaxBytes), grpc.MaxCallSendMsgSize(actor.DefaultMaxBytes)),
			grpc.WithDisableRetry(), grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 15 * time.Second, Timeout: 5 * time.Second, PermitWithoutStream: true}))
		if err != nil {
			return nil, nil, actor.ErrMoved
		}
		c = &peerConn{ClientConn: conn}
		r.conns[p.Node] = c
	}
	c.active++
	release := func() {
		r.mu.Lock()
		c.active--
		retired := c.active == 0 && r.conns[p.Node] != c
		r.mu.Unlock()
		if retired {
			c.Close()
		}
	}
	return pb.NewInternalActorServiceClient(c), release, nil
}

const (
	nodeHeader  = "x-expected-node-id"
	epochHeader = "x-expected-epoch"
	drainHeader = "x-node-draining"
)

func outgoing(ctx context.Context, target route) context.Context {
	md := metadata.Pairs(nodeHeader, target.peer.Node.String())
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
		return 0, nil
	}
	epoch, err := strconv.ParseUint(values[0], 10, 64)
	if len(values) != 1 || err != nil || epoch == 0 {
		return 0, status.Error(codes.FailedPrecondition, "ActorMoved")
	}
	return epoch, nil
}

func (r *Router) ForwardInvoke(ctx context.Context, req *actor.Request) (*actor.Response, error) {
	epoch, err := r.admit(ctx)
	if err != nil {
		return nil, err
	}
	res, err := r.dispatch(ctx, req, epoch)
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

func (r *Router) Handoff(ctx context.Context, req *pb.HandoffRequest) (*actor.Response, error) {
	epoch, err := r.admit(ctx)
	if err != nil {
		return nil, err
	}
	key := actor.Key{Namespace: req.Namespace, ID: req.ActorId}
	owner, _, schema, err := r.pub.Owner(ctx, key)
	if err != nil || owner != (store.ID{}) || epoch != 0 || schema > r.pub.Self().MaxSchema {
		return nil, status.Error(codes.FailedPrecondition, "ActorMoved")
	}
	if err := r.manager.Warm(ctx, key); err != nil {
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
		var idle *grpc.ClientConn
		r.mu.Lock()
		if st.Message() == "WrongNode" {
			r.wrong[id] = true
			idle = r.retireLocked(id)
		}
		if st.Message() == "WrongNode" || len(trailers.Get(drainHeader)) > 0 {
			r.markDrainingLocked(id)
		}
		r.mu.Unlock()
		if idle != nil {
			idle.Close()
		}
		switch st.Message() {
		case "WrongNode", "ActorMoved", "RequestNotDelivered":
			return nil, actor.ErrMoved
		}
	}
	// Transport errors (including Unavailable) are ambiguous after send.
	return nil, actor.ErrUnavailable
}
