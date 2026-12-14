// Command godo serves a SQLite counter backed by R2 or volatile local storage.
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
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/config"
	actorv1 "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
)

func main() {
	local := flag.Bool("local", false, "development only: lose all state at process exit")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := serve(ctx, *local); err != nil {
		log.Fatal(err)
	}
}

func serve(ctx context.Context, local bool) error {
	if local {
		log.Print("VOLATILE development server: all state lost on exit")
		return listen(ctx, actor.NewVolatile(128<<20), actor.Options{GroupWindow: 2 * time.Millisecond}, nil)
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if cfg.Bucket.Scheme != "r2" {
		return fmt.Errorf("durable mode requires r2:// BUCKET_URL")
	}
	startup, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	pub, err := durable.Open(startup, durable.Config{
		Endpoint: os.Getenv("R2_ENDPOINT"), Bucket: cfg.Bucket.Name, Prefix: cfg.Bucket.Prefix,
		AccessKeyID: os.Getenv("R2_ACCESS_KEY_ID"), SecretAccessKey: os.Getenv("R2_SECRET_ACCESS_KEY"),
		LeaseTTL: cfg.LeaseTTL,
	})
	if err != nil {
		return fmt.Errorf("R2 startup: %w", err)
	}
	defer pub.Close()
	cancel()
	return listen(ctx, pub, actor.Options{
		BucketPrefix: cfg.Bucket.Prefix, GroupWindow: cfg.GroupCommitWindow,
		ActivationTimeout: 6 * time.Hour,
	}, pub.Done())
}

func listen(ctx context.Context, pub actor.Publisher, opts actor.Options, fenced <-chan struct{}) error {
	m, err := actor.NewManager(counter(), pub, opts)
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
	log.Print("HTTP 127.0.0.1:8080, gRPC 127.0.0.1:9090")
	errs := make(chan error, 2)
	go func() { errs <- web.ListenAndServe() }()
	go func() { errs <- rpc.Serve(listener) }()
	select {
	case <-ctx.Done():
		return nil
	case <-fenced:
		return durable.ErrFenced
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
