package godo_test

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	godo "github.com/viethoangcr/go-durable-objects"
	"github.com/viethoangcr/go-durable-objects/actor"
	"google.golang.org/grpc"
)

func Example() {
	ctx := context.Background()
	app, err := godo.New(godo.Config{Volatile: true})
	if err != nil {
		log.Fatal(err)
	}
	err = app.Register("greeter", actor.Definition{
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
	res, err := app.Invoke(ctx, &actor.Request{Namespace: "greeter", ActorId: "gopher", Method: "hello"})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(res.GetPayload()))
	if err := app.Shutdown(ctx); err != nil {
		log.Fatal(err)
	}
	// Output: hello gopher
}

// Mount the runtime on servers the host already owns. No managed listener is
// configured, so godo binds no port.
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
	err = app.Register("greeter", actor.Definition{Methods: map[string]actor.Method{
		"hello": {ReadOnly: true, Handle: func(_ context.Context, _ *actor.Turn, req *actor.Request) (*actor.Response, error) {
			return &actor.Response{Payload: []byte("hello " + req.GetActorId())}, nil
		}},
	}})
	if err != nil {
		log.Fatal(err)
	}
	if err := app.Start(ctx); err != nil {
		log.Fatal(err)
	}

	// verify stands in for real token verification.
	verify := func(token string) (actor.Identity, bool) {
		return actor.Identity{Service: "checkout", Tenant: "acme"}, token == "Bearer valid"
	}
	mux := http.NewServeMux()
	mux.Handle("/v1/actors/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, ok := verify(r.Header.Get("Authorization"))
		if !ok {
			http.Error(w, "unauthenticated", http.StatusUnauthorized)
			return
		}
		app.HTTPHandler().ServeHTTP(w, r.WithContext(actor.WithIdentity(r.Context(), id)))
	}))

	opts, err := app.GRPCOptions() // keeps the actor size limits
	if err != nil {
		log.Fatal(err)
	}
	logCalls := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		start := time.Now()
		res, err := next(ctx, req)
		log.Println(info.FullMethod, time.Since(start))
		return res, err
	}
	rpc := grpc.NewServer(append(opts, grpc.ChainUnaryInterceptor(logCalls))...)
	if err := app.RegisterGRPC(rpc); err != nil {
		log.Fatal(err)
	}

	for _, id := range []string{"acme:1", "other:1"} {
		req := httptest.NewRequest(http.MethodPost, "/v1/actors/greeter/"+id+"/hello", nil)
		req.Header.Set("Authorization", "Bearer valid")
		res := httptest.NewRecorder()
		mux.ServeHTTP(res, req)
		fmt.Println(res.Code, strings.TrimSpace(res.Body.String()))
	}

	// Drain actors and streams first, then stop the servers you own.
	if err := app.Shutdown(ctx); err != nil {
		log.Fatal(err)
	}
	rpc.GracefulStop()
	// Output:
	// 200 hello acme:1
	// 403 operation not permitted
}
