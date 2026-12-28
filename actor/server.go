package actor

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	actorv1 "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Server exposes a manager through gRPC, HTTP and WebSocket.
type Server struct {
	actorv1.UnimplementedActorServiceServer
	Manager     *Manager
	Route       func(context.Context, *Request) (*Response, error)
	RouteStream StreamRoute
	// Auth authenticates and authorizes HTTP, WebSocket and gRPC clients before
	// admission. The zero value accepts every caller.
	Auth AuthOptions
	// RequestTimeout caps unary HTTP and gRPC calls, as well as Auth hook calls
	// on unary and stream transports, in addition to any deadline the client
	// sends. Zero adds no cap.
	RequestTimeout time.Duration
}

// GRPCOptions returns the message size limits for a caller-owned gRPC server.
func (s Server) GRPCOptions() []grpc.ServerOption {
	n := s.Manager.opts.Admission.MaxBytes
	return []grpc.ServerOption{grpc.MaxRecvMsgSize(n), grpc.MaxSendMsgSize(n)}
}

// RegisterGRPC adds ActorService to a caller-owned gRPC server before it serves.
// Build that server with GRPCOptions to keep the configured size limits.
func (s Server) RegisterGRPC(r grpc.ServiceRegistrar) { actorv1.RegisterActorServiceServer(r, s) }

// GRPC returns a gRPC server with ActorService registered and size limits set.
func (s Server) GRPC() *grpc.Server {
	rpc := grpc.NewServer(s.GRPCOptions()...)
	s.RegisterGRPC(rpc)
	return rpc
}

func (s Server) invoke(ctx context.Context, req *Request) (_ *Response, err error) {
	ctx, done := s.Manager.tel.Start(ctx, "invoke")
	defer func() { done(err) }()
	if s.Route != nil {
		return s.Route(ctx, req)
	}
	return s.Manager.Invoke(ctx, req)
}

func (s Server) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if s.RequestTimeout > 0 {
		return context.WithTimeout(ctx, s.RequestTimeout)
	}
	return ctx, func() {}
}

// withSync applies the X-Actor-Sync header or metadata value.
func withSync(ctx context.Context, value string) (context.Context, error) {
	if value == "" {
		return ctx, nil
	}
	required, err := strconv.ParseBool(value)
	if err != nil {
		return ctx, ErrInvalid
	}
	if required {
		ctx = WithRequireDurable(ctx)
	}
	return ctx, nil
}

// Invoke implements the unary ActorService.Invoke RPC.
func (s Server) Invoke(ctx context.Context, req *Request) (*Response, error) {
	call, cancel := s.withTimeout(s.Manager.tel.Incoming(ctx))
	defer cancel()
	call, err := s.authenticate(call, func() Credentials { return grpcCredentials(ctx) })
	if err == nil {
		err = s.authorize(call, Operation{Transport: TransportGRPC, Action: ActionInvoke,
			Namespace: req.GetNamespace(), ActorID: req.GetActorId(), Method: req.GetMethod()})
	}
	if values := metadata.ValueFromIncomingContext(ctx, "x-actor-sync"); err == nil && len(values) > 0 {
		call, err = withSync(call, values[0])
	}
	var r *Response
	if err == nil {
		r, err = s.invoke(call, req)
	}
	if err == nil {
		return r, nil
	}
	code, _, message := classify(err)
	if code == codes.ResourceExhausted {
		grpc.SetTrailer(ctx, metadata.Pairs("overloaded", "true"))
	}
	return nil, status.Error(code, message)
}

// HTTP returns the unary and WebSocket HTTP handler.
func (s Server) HTTP() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/actors/{namespace}/{actor_id}/{method}", s.invokeHTTP)
	mux.HandleFunc("GET /v1/actors/{namespace}/{actor_id}/ws", s.websocket)
	return mux
}

func (s Server) invokeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := s.withTimeout(s.Manager.tel.Extract(r.Context(), r.Header))
	defer cancel()
	if raw := r.Header.Get("X-Request-Timeout-Ms"); raw != "" {
		ms, err := strconv.ParseUint(raw, 10, 32)
		if err != nil || ms == 0 {
			http.Error(w, "invalid timeout", http.StatusBadRequest)
			return
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(ms)*time.Millisecond)
		defer cancel()
	}
	req := &Request{
		Namespace: r.PathValue("namespace"), ActorId: r.PathValue("actor_id"), Method: r.PathValue("method"),
		IdempotencyKey: r.Header.Get("Idempotency-Key"),
	}
	ctx, err := s.authenticate(ctx, func() Credentials { return httpCredentials(r) })
	if err == nil {
		err = s.authorize(ctx, Operation{Transport: TransportHTTP, Action: ActionInvoke,
			Namespace: req.Namespace, ActorID: req.ActorId, Method: req.Method})
	}
	if err == nil {
		ctx, err = withSync(ctx, r.Header.Get("X-Actor-Sync"))
	}
	if err != nil {
		writeError(w, err)
		return
	}
	req.Payload, err = io.ReadAll(http.MaxBytesReader(w, r.Body, int64(s.Manager.opts.Admission.MaxBytes)))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
		} else {
			http.Error(w, "invalid body", http.StatusBadRequest)
		}
		return
	}
	response, err := s.invoke(ctx, req)
	if err != nil {
		writeError(w, err)
		return
	}
	if response.GetMetadata()["provisional"] == "true" {
		w.Header().Set("X-Actor-Provisional", "true")
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Write(response.Payload)
}

func writeError(w http.ResponseWriter, err error) {
	_, code, message := classify(err)
	if code == http.StatusTooManyRequests {
		w.Header().Set("X-Actor-Overloaded", "true")
	}
	http.Error(w, message, code)
}

func classify(err error) (codes.Code, int, string) {
	switch {
	case errors.Is(err, ErrUnauthenticated):
		return codes.Unauthenticated, http.StatusUnauthorized, ErrUnauthenticated.Error()
	case errors.Is(err, ErrForbidden):
		return codes.PermissionDenied, http.StatusForbidden, ErrForbidden.Error()
	case errors.Is(err, ErrInvalid):
		return codes.InvalidArgument, http.StatusBadRequest, ErrInvalid.Error()
	case errors.Is(err, ErrNotFound):
		return codes.NotFound, http.StatusNotFound, ErrNotFound.Error()
	case errors.Is(err, ErrConflict):
		return codes.AlreadyExists, http.StatusConflict, ErrConflict.Error()
	case errors.Is(err, ErrOverloaded):
		return codes.ResourceExhausted, http.StatusTooManyRequests, ErrOverloaded.Error()
	case errors.Is(err, ErrUnavailable), errors.Is(err, ErrMoved):
		return codes.Aborted, http.StatusServiceUnavailable, ErrUnavailable.Error()
	case errors.Is(err, context.DeadlineExceeded):
		return codes.DeadlineExceeded, http.StatusGatewayTimeout, "deadline exceeded"
	case errors.Is(err, context.Canceled):
		return codes.Canceled, http.StatusRequestTimeout, "request canceled"
	default:
		return codes.Internal, http.StatusInternalServerError, "handler failed"
	}
}
