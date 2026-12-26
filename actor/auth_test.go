package actor

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc/peer"
)

func TestGRPCCredentialsNilPeerAddr(t *testing.T) {
	ctx := peer.NewContext(t.Context(), &peer.Peer{})
	creds := grpcCredentials(ctx)
	if creds.RemoteAddr != "" {
		t.Fatalf("RemoteAddr = %q, want empty", creds.RemoteAddr)
	}
}

func TestHandlerAuthErrorsAreMasked(t *testing.T) {
	for name, ret := range map[string]error{
		"unauthenticated": ErrUnauthenticated,
		"forbidden":       ErrForbidden,
	} {
		t.Run(name, func(t *testing.T) {
			reg := Registry{"ns": {
				Methods: map[string]Method{
					"op": {Handle: func(context.Context, *Turn, *Request) (*Response, error) { return nil, ret }},
				},
			}}
			m, err := NewManager(reg, NewVolatile(16<<20), Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			_, err = m.Invoke(t.Context(), &Request{Namespace: "ns", ActorId: "1", Method: "op", IdempotencyKey: "k"})
			if !errors.Is(err, ErrUnavailable) || errors.Is(err, ret) {
				t.Fatalf("Invoke returned %v, want ErrUnavailable only", err)
			}
		})
	}
}
