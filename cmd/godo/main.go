// Command godo currently serves a process-local counter for development only.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	actorv1 "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
)

func main() {
	local := flag.Bool("local", false, "development only: lose all state at process exit")
	flag.Parse()
	if !*local {
		log.Fatal("no durable publisher configured; use -local for a volatile development server")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := serve(ctx); err != nil {
		log.Fatal(err)
	}
}

func serve(ctx context.Context) error {
	m, err := actor.NewManager(counter(), actor.NewVolatile(128<<20), actor.Options{GroupWindow: 2 * time.Millisecond})
	if err != nil {
		return err
	}
	defer m.Close()
	api := actor.Server{Manager: m}
	rpc := grpc.NewServer()
	actorv1.RegisterActorServiceServer(rpc, api)
	listener, err := net.Listen("tcp", "127.0.0.1:9090")
	if err != nil {
		return err
	}
	defer rpc.Stop()
	web := &http.Server{Addr: "127.0.0.1:8080", Handler: api.HTTP(), ReadTimeout: 10 * time.Second, WriteTimeout: 35 * time.Second}
	defer web.Close()
	log.Print("VOLATILE development server: HTTP 127.0.0.1:8080, gRPC 127.0.0.1:9090; all state lost on exit")
	errs := make(chan error, 2)
	go func() { errs <- web.ListenAndServe() }()
	go func() { errs <- rpc.Serve(listener) }()
	select {
	case <-ctx.Done():
		return nil
	case err := <-errs:
		return fmt.Errorf("serve: %w", err)
	}
}

func counter() actor.Registry {
	method := func(query string, readOnly bool) actor.Method {
		return actor.Method{ReadOnly: readOnly, Retryable: true, Handle: func(ctx context.Context, t *actor.Turn, _ *actor.Request) (*actor.Response, error) {
			var value int64
			if err := t.SQL.QueryRowContext(ctx, query).Scan(&value); err != nil {
				return nil, err
			}
			return &actor.Response{Payload: []byte(strconv.FormatInt(value, 10))}, nil
		}}
	}
	return actor.Registry{"counter": {
		Migrations: []string{"CREATE TABLE counter(n INTEGER NOT NULL); INSERT INTO counter VALUES(0)"},
		Methods: map[string]actor.Method{
			"get":       method("SELECT n FROM counter", true),
			"increment": method("UPDATE counter SET n=n+1 RETURNING n", false),
		},
	}}
}
