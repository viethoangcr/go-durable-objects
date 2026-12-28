package godo_test

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	godo "github.com/viethoangcr/go-durable-objects"
	"github.com/viethoangcr/go-durable-objects/actor"
	actorv1 "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// verify stands in for real token verification.
func verify(token string) (actor.Identity, bool) {
	return actor.Identity{Service: "checkout", Tenant: "acme"}, token == "Bearer valid"
}

func requireIdentity(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, ok := verify(r.Header.Get("Authorization"))
		if !ok {
			http.Error(w, "unauthenticated", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r.WithContext(actor.WithIdentity(r.Context(), id)))
	})
}

func grpcIdentity(ctx context.Context) (context.Context, error) {
	if tokens := metadata.ValueFromIncomingContext(ctx, "authorization"); len(tokens) == 1 {
		if id, ok := verify(tokens[0]); ok {
			return actor.WithIdentity(ctx, id), nil
		}
	}
	return nil, status.Error(codes.Unauthenticated, "unauthenticated")
}

func unaryIdentity(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	ctx, err := grpcIdentity(ctx)
	if err != nil {
		return nil, err
	}
	return next(ctx, req)
}

// identityStream replaces the context that the stream handler sees.
type identityStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s identityStream) Context() context.Context { return s.ctx }

func streamIdentity(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, next grpc.StreamHandler) error {
	ctx, err := grpcIdentity(stream.Context())
	if err != nil {
		return err
	}
	return next(srv, identityStream{stream, ctx})
}

// Mount the runtime on servers the host already owns. No managed listener is
// configured, so godo binds no port. Host middleware and interceptors verify
// the caller, and Auth.Authorize decides what that caller may do.
func Example_callerOwnedServers() {
	ctx := context.Background()
	app, err := godo.New(godo.Config{
		Volatile: true,
		Auth: actor.AuthOptions{
			Authorize: func(_ context.Context, id actor.Identity, op actor.Operation) error {
				if op.Namespace != "greeter" || !strings.HasPrefix(op.ActorID, id.Tenant+":") {
					return actor.ErrForbidden
				}
				return nil
			},
		},
		Diagnostics: godo.DiagnosticsOptions{MetricsRegisterer: prometheus.NewRegistry()},
	})
	if err != nil {
		log.Fatal(err)
	}
	err = app.Register("greeter", actor.Definition{
		Streams: &actor.StreamConfig{},
		Methods: map[string]actor.Method{
			"hello": {ReadOnly: true, Handle: func(_ context.Context, _ *actor.Turn, req *actor.Request) (*actor.Response, error) {
				return &actor.Response{Payload: []byte("hello " + req.GetActorId())}, nil
			}},
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := app.Start(ctx); err != nil {
		log.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.Handle("/v1/actors/", requireIdentity(app.HTTPHandler()))
	web := httptest.NewServer(mux)
	defer web.Close()

	opts, err := app.GRPCOptions() // keeps the actor size limits
	if err != nil {
		log.Fatal(err)
	}
	rpc := grpc.NewServer(append(opts,
		grpc.ChainUnaryInterceptor(unaryIdentity),
		grpc.ChainStreamInterceptor(streamIdentity))...)
	if err := app.RegisterGRPC(rpc); err != nil {
		log.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	go func() { _ = rpc.Serve(ln) }()

	conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	client := actorv1.NewActorServiceClient(conn)
	authorized := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer valid")

	for _, id := range []string{"acme:1", "other:1"} {
		req, err := http.NewRequest(http.MethodPost, web.URL+"/v1/actors/greeter/"+id+"/hello", nil)
		if err != nil {
			log.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer valid")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			log.Fatal(err)
		}
		res.Body.Close()
		fmt.Println("HTTP", id, res.StatusCode)

		_, err = client.Invoke(authorized, &actor.Request{Namespace: "greeter", ActorId: id, Method: "hello"})
		fmt.Println("gRPC", id, status.Code(err))

		stream, err := client.Stream(authorized)
		if err != nil {
			log.Fatal(err)
		}
		if err := stream.Send(&actor.Frame{Type: "subscribe", Namespace: "greeter", ActorId: id}); err != nil {
			log.Fatal(err)
		}
		_, err = stream.Recv() // "subscribed", or the refusal
		fmt.Println("stream", id, status.Code(err))
	}
	_, err = client.Invoke(ctx, &actor.Request{Namespace: "greeter", ActorId: "acme:1", Method: "hello"})
	fmt.Println("no token", status.Code(err))

	// Drain actors and streams first, then stop the servers you own.
	if err := app.Shutdown(ctx); err != nil {
		log.Fatal(err)
	}
	rpc.GracefulStop()
	// Output:
	// HTTP acme:1 200
	// gRPC acme:1 OK
	// stream acme:1 OK
	// HTTP other:1 403
	// gRPC other:1 PermissionDenied
	// stream other:1 PermissionDenied
	// no token Unauthenticated
}
