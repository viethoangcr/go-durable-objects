package actor

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
	actorv1 "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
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
}

// GRPC returns a gRPC server with ActorService registered and size limits set.
func (s Server) GRPC() *grpc.Server {
	rpc := grpc.NewServer(grpc.MaxRecvMsgSize(s.Manager.opts.Admission.MaxBytes), grpc.MaxSendMsgSize(s.Manager.opts.Admission.MaxBytes))
	actorv1.RegisterActorServiceServer(rpc, s)
	return rpc
}

func (s Server) invoke(ctx context.Context, req *Request) (_ *Response, err error) {
	ctx, done := telemetry.Start(ctx, "invoke")
	defer func() { done(err) }()
	if s.Route != nil {
		return s.Route(ctx, req)
	}
	return s.Manager.Invoke(ctx, req)
}

// Invoke implements the unary ActorService.Invoke RPC.
func (s Server) Invoke(ctx context.Context, req *Request) (*Response, error) {
	inCtx := telemetry.Incoming(ctx)
	if vals := metadata.ValueFromIncomingContext(ctx, "x-actor-sync"); len(vals) > 0 && (vals[0] == "true" || vals[0] == "1") {
		inCtx = WithRequireDurable(inCtx)
	}
	r, err := s.invoke(inCtx, req)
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
	ctx := otel.GetTextMapPropagator().Extract(r.Context(), propagation.HeaderCarrier(r.Header))
	if syncHdr := r.Header.Get("X-Actor-Sync"); syncHdr == "true" || syncHdr == "1" {
		ctx = WithRequireDurable(ctx)
	}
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
	payload, err := io.ReadAll(http.MaxBytesReader(w, r.Body, int64(s.Manager.opts.Admission.MaxBytes)))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
		} else {
			http.Error(w, "invalid body", http.StatusBadRequest)
		}
		return
	}
	response, err := s.invoke(ctx, &Request{
		Namespace: r.PathValue("namespace"), ActorId: r.PathValue("actor_id"), Method: r.PathValue("method"),
		Payload: payload, IdempotencyKey: r.Header.Get("Idempotency-Key"),
	})
	if err != nil {
		_, code, message := classify(err)
		if code == http.StatusTooManyRequests {
			w.Header().Set("X-Actor-Overloaded", "true")
		}
		http.Error(w, message, code)
		return
	}
	if response.GetMetadata()["provisional"] == "true" {
		w.Header().Set("X-Actor-Provisional", "true")
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Write(response.Payload)
}

func classify(err error) (codes.Code, int, string) {
	switch {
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
