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
	pod := flag.Bool("pod", false, "serve on all interfaces; own /data/godo-cache on a private emptyDir")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := serve(ctx, *local, *pod); err != nil {
		log.Fatal(err)
	}
}

func serve(ctx context.Context, local, pod bool) error {
	if local {
		if pod {
			return fmt.Errorf("-pod requires durable mode")
		}
		log.Print("VOLATILE development server: all state lost on exit")
		return listen(ctx, actor.NewVolatile(128<<20), actor.Options{GroupWindow: 2 * time.Millisecond}, nil, nil)
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if cfg.Bucket.Scheme != "r2" {
		return fmt.Errorf("durable mode requires r2:// BUCKET_URL")
	}
	opts := actor.Options{
		BucketPrefix: cfg.Bucket.Prefix, GroupWindow: cfg.GroupCommitWindow,
		IdleDBClose: cfg.IdleDBCloseDelay, MaxOpenDBs: cfg.MaxOpenDBsPerPod,
		ActivationTimeout: 6 * time.Hour,
	}
	if pod {
		opts.Dir = "/data/godo-cache"
		// A restarted container inherits the emptyDir, including speculative WALs.
		if err := os.RemoveAll(opts.Dir); err != nil {
			return err
		}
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
	if pod {
		return listen(ctx, pub, opts, pub.Done(), pub.Live)
	}
	return listen(ctx, pub, opts, pub.Done(), nil)
}

func listen(ctx context.Context, pub actor.Publisher, opts actor.Options, fenced <-chan struct{}, live func() bool) error {
	m, err := actor.NewManager(counter(), pub, opts)
	if err != nil {
		return err
	}
	defer m.Close()
	api := actor.Server{Manager: m}
	rpc := grpc.NewServer()
	actorv1.RegisterActorServiceServer(rpc, api)
	host := "127.0.0.1"
	if live != nil {
		host = ""
	}
	listener, err := net.Listen("tcp", host+":9090")
	if err != nil {
		return err
	}
	defer rpc.Stop()
	web := &http.Server{Addr: host + ":8080", Handler: api.HTTP(), ReadTimeout: 10 * time.Second, WriteTimeout: 35 * time.Second}
	defer web.Close()
	httpListener, err := net.Listen("tcp", web.Addr)
	if err != nil {
		return err
	}
	log.Printf("HTTP %s, gRPC %s", web.Addr, listener.Addr())
	errs := make(chan error, 3)
	go func() { errs <- web.Serve(httpListener) }()
	go func() { errs <- rpc.Serve(listener) }()
	if live != nil {
		mux := http.NewServeMux()
		mux.HandleFunc("GET /ready", func(w http.ResponseWriter, _ *http.Request) {
			if ctx.Err() != nil || !live() {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		})
		probe := &http.Server{Addr: ":7000", Handler: mux, ReadHeaderTimeout: 2 * time.Second}
		defer probe.Close()
		go func() { errs <- probe.ListenAndServe() }()
	}
	select {
	case <-ctx.Done():
		drain, cancel := context.WithTimeout(context.Background(), 35*time.Second)
		defer cancel()
		done := make(chan struct{})
		go func() {
			rpc.GracefulStop()
			close(done)
		}()
		web.Shutdown(drain)
		select {
		case <-done:
		case <-drain.Done():
			rpc.Stop()
		}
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
