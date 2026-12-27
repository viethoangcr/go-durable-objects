package actor

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"runtime/debug"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
)

// Transport names the client protocol carrying an operation.
type Transport string

// Client transports. Peer and alarm traffic between replicas never uses them.
const (
	TransportHTTP       Transport = "http"
	TransportGRPC       Transport = "grpc"
	TransportWebSocket  Transport = "websocket"
	TransportGRPCStream Transport = "grpc_stream"
)

// Action names what a client asks an actor to do.
type Action string

// Client actions. Every stream frame is authorized under one of them.
const (
	// ActionInvoke calls a method, over any transport.
	ActionInvoke Action = "invoke"
	// ActionConnect upgrades to a WebSocket. A gRPC stream has no equivalent
	// because its first frame names the actor.
	ActionConnect Action = "connect"
	// ActionSubscribe opens a subscription with a tag and extra routing tags.
	ActionSubscribe Action = "subscribe"
	// ActionAttach replaces the stream's attachment.
	ActionAttach Action = "attach"
	// ActionBroadcast sends an ephemeral frame to streams matching Tag. An
	// empty Tag reaches every stream of the actor.
	ActionBroadcast Action = "broadcast"
	// ActionPing covers heartbeats and any other frame type, which the actor
	// rejects unless it is the namespace's configured ping.
	ActionPing Action = "ping"
)

// Identity is an authenticated caller. Build it only from verified credentials,
// never from tags, attachments, request metadata or unsigned headers.
type Identity struct {
	// Service names the calling workload.
	Service string
	// Tenant is the tenant the caller is bound to, if any.
	Tenant string
	// ExpiresAt rejects later operations and disconnects streams at that time.
	// Zero never expires.
	ExpiresAt time.Time
	// Attributes carries other verified claims for the policy.
	Attributes map[string]string
}

type identityKey struct{}

// WithIdentity attaches an identity verified by caller-owned HTTP middleware or
// a gRPC interceptor. AuthOptions.Authenticate replaces it when set.
func WithIdentity(ctx context.Context, id Identity) context.Context {
	return context.WithValue(ctx, identityKey{}, id)
}

// IdentityFromContext returns the verified caller. Handlers must not depend on
// it: it does not follow a request forwarded to another replica.
func IdentityFromContext(ctx context.Context) (Identity, bool) {
	id, ok := ctx.Value(identityKey{}).(Identity)
	return id, ok
}

// Credentials are the unverified inputs of one HTTP request, WebSocket upgrade,
// gRPC call or gRPC stream. They contain secrets; never log them.
type Credentials struct {
	// Header holds HTTP headers or gRPC metadata. Get ignores case for both.
	Header http.Header
	// TLS is nil when the listener did not terminate TLS.
	TLS *tls.ConnectionState
	// RemoteAddr is the direct peer, which may be a proxy.
	RemoteAddr string
}

// Operation describes one client operation before admission. It omits payloads
// and attachments. Hooks must not modify Tags.
type Operation struct {
	Transport Transport
	Action    Action
	Namespace string
	ActorID   string
	// Method is the method name for ActionInvoke, and empty for other actions.
	Method string
	Tag    string
	Tags   []string
}

// AuthOptions holds client authentication and authorization hooks. Setting
// either hook denies callers without an identity. Hooks run concurrently,
// before a turn is queued, and must honor ctx.
//
// Return an error matching ErrUnauthenticated, ErrForbidden, ErrOverloaded
// (rate limited) or ErrUnavailable (verifier down) to select the client status.
// An error matching context.DeadlineExceeded or context.Canceled reports a
// timeout or cancellation: 504 or 408 over HTTP, DeadlineExceeded or Canceled on
// unary gRPC and Unavailable on streams. Clients never see the error text. A
// hook that panics denies the operation as if it had returned any other error.
type AuthOptions struct {
	// Authenticate verifies credentials once per unary call or stream. Any error
	// not listed above is reported as ErrUnauthenticated. When nil, the identity
	// must come from WithIdentity.
	Authenticate func(ctx context.Context, credentials Credentials) (Identity, error)
	// Authorize runs for every unary call, WebSocket upgrade and stream frame,
	// and is the place for allowlists, tenant binding and rate limits. Any error
	// not listed above is reported as ErrForbidden. When nil, every identity is
	// allowed.
	Authorize func(ctx context.Context, id Identity, op Operation) error
}

func (o AuthOptions) enabled() bool { return o.Authenticate != nil || o.Authorize != nil }

func (s Server) authenticate(ctx context.Context, creds func() Credentials) (_ context.Context, err error) {
	defer s.denyPanic("Authenticate", ErrUnauthenticated, &err)
	if s.Auth.Authenticate != nil {
		authCtx, cancel := s.withTimeout(ctx)
		defer cancel()
		id, err := s.Auth.Authenticate(authCtx, creds())
		if err != nil {
			return ctx, s.refuse(err, ErrUnauthenticated)
		}
		ctx = WithIdentity(ctx, id)
	}
	if s.Auth.enabled() {
		if _, err := s.identity(ctx); err != nil {
			return ctx, err
		}
	}
	return ctx, nil
}

func (s Server) identity(ctx context.Context) (Identity, error) {
	id, ok := IdentityFromContext(ctx)
	if !ok || !id.ExpiresAt.IsZero() && !time.Now().Before(id.ExpiresAt) {
		return id, s.refuse(ErrUnauthenticated, ErrUnauthenticated)
	}
	return id, nil
}

func (s Server) authorize(ctx context.Context, op Operation) (err error) {
	defer s.denyPanic("Authorize", ErrForbidden, &err)
	if s.Auth.Authorize == nil {
		return nil
	}
	id, err := s.identity(ctx)
	if err != nil {
		return err
	}
	authCtx, cancel := s.withTimeout(ctx)
	defer cancel()
	if err := s.Auth.Authorize(authCtx, id, op); err != nil {
		return s.refuse(err, ErrForbidden)
	}
	return nil
}

// denyPanic must be deferred directly. Stream frames are authorized outside the
// transport's handler goroutine, where a panic would stop the process.
func (s Server) denyPanic(hook string, denial error, err *error) {
	if v := recover(); v != nil {
		// The panic value may hold credentials, so log only its type.
		s.Manager.tel.Log().Error("auth hook panicked", "hook", hook,
			"panic_type", fmt.Sprintf("%T", v), "stack", string(debug.Stack()))
		*err = s.refuse(denial, denial)
	}
}

// refuse counts a hook failure and maps unknown errors to fallback.
func (s Server) refuse(err, fallback error) error {
	reason := ""
	switch {
	case errors.Is(err, ErrUnauthenticated):
		reason = "unauthenticated"
	case errors.Is(err, ErrForbidden):
		reason = "forbidden"
	case errors.Is(err, ErrOverloaded):
		reason = "rate_limited"
	case errors.Is(err, ErrUnavailable), errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		reason = "auth_unavailable"
	default:
		return s.refuse(fmt.Errorf("%w: %w", fallback, err), fallback)
	}
	s.Manager.tel.Rejections.WithLabelValues(reason).Inc()
	return err
}

func httpCredentials(r *http.Request) Credentials {
	return Credentials{Header: r.Header, TLS: r.TLS, RemoteAddr: r.RemoteAddr}
}

func grpcCredentials(ctx context.Context) Credentials {
	md, _ := metadata.FromIncomingContext(ctx)
	c := Credentials{Header: make(http.Header, len(md))}
	for key, values := range md {
		for _, value := range values {
			c.Header.Add(key, value)
		}
	}
	if p, ok := peer.FromContext(ctx); ok {
		if p.Addr != nil {
			c.RemoteAddr = p.Addr.String()
		}
		if info, ok := p.AuthInfo.(credentials.TLSInfo); ok {
			c.TLS = &info.State
		}
	}
	return c
}

// accessError carries a refusal through Wire.Recv, whose other errors all mean
// a broken or malformed stream.
type accessError struct{ error }

func (e *accessError) Unwrap() error { return e.error }

type authorizedWire struct {
	Wire
	ctx    context.Context
	server Server
	op     Operation
	// received tells a slow hook from a client that sent no frame.
	received atomic.Bool
}

// Recv authorizes each well-formed frame. Malformed ones pass through for the
// stream to reject.
func (w *authorizedWire) Recv() (*Frame, error) {
	f, err := w.Wire.Recv()
	if err != nil || !validFrame(f) {
		return f, err
	}
	w.received.Store(true)
	if w.op.Namespace == "" {
		w.op.Namespace, w.op.ActorID = f.Namespace, f.ActorId
	}
	op := w.op
	op.Tag, op.Tags = f.Tag, f.Tags
	switch f.Type {
	case "invoke":
		op.Action, op.Method = ActionInvoke, f.Method
	case "subscribe":
		op.Action = ActionSubscribe
	case "attach":
		op.Action = ActionAttach
	case "ephemeral.broadcast":
		op.Action = ActionBroadcast
	default:
		op.Action = ActionPing
	}
	if err := w.server.authorize(w.ctx, op); err != nil {
		return nil, &accessError{err}
	}
	if f.Type == "subscribe" && len(f.Attachment) > 0 {
		attachOp := op
		attachOp.Action = ActionAttach
		if err := w.server.authorize(w.ctx, attachOp); err != nil {
			return nil, &accessError{err}
		}
	}
	return f, nil
}

// serveStream takes an authenticated ctx. A gRPC stream passes a zero key and
// is bound to the actor named by its first frame.
func (s Server) serveStream(ctx context.Context, wire Wire, transport Transport, key Key) error {
	if s.Auth.enabled() {
		var cancel context.CancelFunc
		if id, _ := IdentityFromContext(ctx); id.ExpiresAt.IsZero() {
			ctx, cancel = context.WithCancel(ctx)
		} else {
			ctx, cancel = context.WithDeadline(ctx, id.ExpiresAt)
		}
		defer cancel()
		wire = &authorizedWire{Wire: wire, ctx: ctx, server: s,
			op: Operation{Transport: transport, Namespace: key.Namespace, ActorID: key.ID}}
	}
	return s.Manager.ServeStream(ctx, wire, s.RouteStream)
}
