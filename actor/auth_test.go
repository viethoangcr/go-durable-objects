package actor

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"testing/synctest"

	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
	"google.golang.org/grpc/peer"
)

func TestGRPCCredentialsNilPeerAddr(t *testing.T) {
	ctx := peer.NewContext(t.Context(), &peer.Peer{})
	creds := grpcCredentials(ctx)
	if creds.RemoteAddr != "" {
		t.Fatalf("RemoteAddr = %q, want empty", creds.RemoteAddr)
	}
}

// An auth error from a handler rolls back its own turn only. It must not evict
// the actor, which would fail queued calls and drop provisional writes.
func TestHandlerAuthErrorsAreMasked(t *testing.T) {
	for name, ret := range map[string]error{
		"unauthenticated": ErrUnauthenticated,
		"forbidden":       ErrForbidden,
	} {
		t.Run(name, func(t *testing.T) {
			started, release := make(chan struct{}), make(chan struct{})
			reg := Registry{"ns": {
				Methods: map[string]Method{
					"deny": {Handle: func(context.Context, *Turn, *Request) (*Response, error) {
						close(started)
						<-release
						return nil, ret
					}},
					"ok": {Handle: func(context.Context, *Turn, *Request) (*Response, error) { return nil, nil }},
				},
			}}
			m, err := NewManager(reg, NewVolatile(16<<20), Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			invoke := func(method string) <-chan error {
				done := make(chan error, 1)
				go func() {
					_, err := m.Invoke(t.Context(), &Request{Namespace: "ns", ActorId: "1", Method: method, IdempotencyKey: method})
					done <- err
				}()
				return done
			}
			denied := invoke("deny")
			<-started
			queued := invoke("ok")
			var before *instance
			for calls := 0; calls < 2; runtime.Gosched() {
				m.mu.Lock()
				before = m.actors[Key{"ns", "1"}]
				calls = len(before.calls)
				m.mu.Unlock()
			}
			close(release)
			if err := <-denied; err == nil || errors.Is(err, ErrUnavailable) || errors.Is(err, ret) {
				t.Errorf("denied call returned %v, want an ordinary handler failure", err)
			}
			if err := <-queued; err != nil {
				t.Errorf("queued call failed: %v", err)
			}
			m.mu.Lock()
			defer m.mu.Unlock()
			if m.actors[Key{"ns", "1"}] != before {
				t.Error("handler auth error evicted the actor")
			}
		})
	}
}

type frameWire struct {
	Wire
	frames []*Frame
}

func (w *frameWire) Recv() (*Frame, error) {
	f := w.frames[0]
	w.frames = w.frames[1:]
	return f, nil
}

func TestStreamOperationMethodOnlyForInvoke(t *testing.T) {
	m, err := NewManager(Registry{"ns": {}}, NewVolatile(16<<20), Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	var got Operation
	s := Server{Manager: m, Auth: AuthOptions{Authorize: func(_ context.Context, _ Identity, op Operation) error {
		got = op
		return nil
	}}}
	wire := &frameWire{}
	w := &authorizedWire{Wire: wire, ctx: WithIdentity(t.Context(), Identity{Service: "s"}), server: s}
	for _, tc := range []struct {
		kind, method string
		action       Action
	}{
		{"invoke", "add", ActionInvoke},
		{"subscribe", "", ActionSubscribe},
		{"attach", "", ActionAttach},
		{"ephemeral.broadcast", "", ActionBroadcast},
		{"ping", "", ActionPing},
	} {
		wire.frames = []*Frame{{Type: tc.kind, Method: "add"}}
		if _, err := w.Recv(); err != nil {
			t.Fatal(err)
		}
		if got.Action != tc.action || got.Method != tc.method {
			t.Errorf("%s: action=%q method=%q", tc.kind, got.Action, got.Method)
		}
	}
}

type silentWire struct {
	Wire
	ctx context.Context
}

func (w silentWire) Recv() (*Frame, error) {
	<-w.ctx.Done()
	return nil, w.ctx.Err()
}

// A client that sent its first frame in time must see a retryable failure when
// the hook, not the client, uses up the handshake limit.
func TestFirstFrameTimeoutBlamesSlowHook(t *testing.T) {
	for _, tc := range []struct {
		name string
		sent bool
		want error
	}{
		{"slow hook", true, ErrUnavailable},
		{"silent client", false, ErrInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := Server{Manager: &Manager{tel: telemetry.Detached()}, Auth: AuthOptions{
					Authorize: func(ctx context.Context, _ Identity, _ Operation) error {
						<-ctx.Done()
						return ctx.Err()
					},
				}}
				ctx := WithIdentity(t.Context(), Identity{Service: "s"})
				var wire Wire = silentWire{ctx: ctx}
				if tc.sent {
					wire = &frameWire{frames: []*Frame{{Type: "subscribe", Namespace: "ns", ActorId: "1"}}}
				}
				_, err := firstFrame(ctx, &authorizedWire{Wire: wire, ctx: ctx, server: s})
				if !errors.Is(err, tc.want) {
					t.Fatalf("firstFrame = %v, want %v", err, tc.want)
				}
			})
		})
	}
}
