// Command godo serves example actors backed by R2 or volatile local storage.
package main

import (
	"context"
	"errors"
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

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/examples/agents"
	"github.com/viethoangcr/go-durable-objects/examples/chat"
	"github.com/viethoangcr/go-durable-objects/examples/editor"
	"github.com/viethoangcr/go-durable-objects/internal/cluster"
	"github.com/viethoangcr/go-durable-objects/internal/config"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
	"github.com/viethoangcr/go-durable-objects/internal/version"
	"google.golang.org/grpc/credentials"
)

func main() {
	local := flag.Bool("local", false, "development only: lose all state at process exit")
	pod := flag.Bool("pod", false, "serve on all interfaces; own /data/godo-cache on a private emptyDir")
	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()
	if *showVersion {
		fmt.Println(version.String())
		return
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := serve(ctx, *local, *pod); err != nil {
		log.Fatal(err)
	}
}

func serve(ctx context.Context, local, pod bool) error {
	shutdown, err := telemetry.Configure(ctx)
	if err != nil {
		return err
	}
	defer shutdown()
	if local {
		if pod {
			return fmt.Errorf("-pod requires durable mode")
		}
		log.Print("VOLATILE development server: all state lost on exit")
		return listen(ctx, actor.NewVolatile(128<<20), actor.Options{GroupWindow: 2 * time.Millisecond}, counter(), nil, 0)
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
	registry := counter()
	switch os.Getenv("ALARMS_ENABLED") {
	case "", "0":
	case "1":
		enableAlarms(registry)
	default:
		return fmt.Errorf("ALARMS_ENABLED must be 0 or 1")
	}
	rollout := os.Getenv("PITR_ENABLED")
	if rollout != "" && rollout != "0" && rollout != "1" {
		return fmt.Errorf("PITR_ENABLED must be 0 or 1")
	}
	var peer durable.Peer
	var creds credentials.TransportCredentials
	if pod {
		if ip := os.Getenv("POD_IP"); ip != "" {
			if net.ParseIP(ip) == nil {
				return fmt.Errorf("invalid POD_IP")
			}
			creds, err = cluster.Credentials("/peer")
			if err != nil {
				return err
			}
			def := registry["counter"]
			switch os.Getenv("COUNTER_SCHEMA") {
			case "1", "":
			case "2":
				def.Migrations = append(def.Migrations, "ALTER TABLE counter ADD COLUMN upgraded INTEGER NOT NULL DEFAULT 1")
				registry["counter"] = def
			default:
				return fmt.Errorf("invalid COUNTER_SCHEMA")
			}
			// The release is independent of the enabled counter migration set.
			peer = durable.Peer{Address: net.JoinHostPort(ip, "7000"), MaxSchema: uint32(len(def.Migrations)), Binary: "v2"}
		}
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
		LeaseTTL: cfg.LeaseTTL, Peer: peer, CompactionRatio: cfg.CompactionRatio, EnablePITR: rollout == "1",
	})
	if err != nil {
		return fmt.Errorf("R2 startup: %w", err)
	}
	cancel()
	defer pub.Close()
	if creds == nil {
		return listen(ctx, pub, opts, registry, nil, cfg.LeaseTTL)
	}
	return superviseLease(ctx, pub.Done(), pub.LeaseDeadline, cfg.LeaseTTL, func() error {
		return listen(ctx, pub, opts, registry, creds, cfg.LeaseTTL)
	})
}

func superviseLease(ctx context.Context, done <-chan struct{}, deadline func() time.Time, ttl time.Duration, serve func() error) error {
	watch, disarm := context.WithCancel(ctx)
	defer disarm()
	go watchLease(watch, done, deadline, ttl)
	err := serve()
	// If listen won the race, exit before disarming the watchdog or running
	// any outer cleanup. A normal SIGTERM has already cancelled ctx.
	if errors.Is(err, durable.ErrFenced) && ctx.Err() == nil {
		os.Exit(1)
	}
	return err
}

// Never wait for the keeper, gRPC, logs, or a graceful shutdown here. A
// process pause stops the watchdog too: sample the clock, not the timer value.
func watchLease(ctx context.Context, done <-chan struct{}, deadline func() time.Time, ttl time.Duration) {
	last := time.Now()
	for {
		until := deadline()
		alarm := time.After(time.Until(until))
		now := time.Now()
		// Check after arming too: we may have paused during timer setup.
		if now.Sub(last) >= 3*ttl {
			break
		}
		if !now.Before(until) {
			if now.Before(deadline()) {
				continue
			}
			break
		}
		last = now
		select {
		case <-ctx.Done():
			return
		case <-done:
		case <-alarm:
			continue // a successful renewal may have advanced the deadline
		}
		break
	}
	if ctx.Err() == nil {
		os.Exit(1)
	}
}

func listen(ctx context.Context, pub actor.Publisher, opts actor.Options, registry actor.Registry, creds credentials.TransportCredentials, ttl time.Duration) error {
	var invoke agents.Invoke
	p, persistent := pub.(*durable.Publisher)
	if !persistent || registry["counter"].Alarm != nil {
		registry[agents.Namespace] = agents.Definition(func(ctx context.Context, req *actor.Request) (*actor.Response, error) {
			return invoke(ctx, req)
		}, persistent)
	}
	m, err := actor.NewManager(registry, pub, opts)
	if err != nil {
		return err
	}
	defer m.Close()
	invoke = m.Invoke
	api := actor.Server{Manager: m}
	var fenced <-chan struct{}
	if p != nil {
		fenced = p.Done()
	}
	errs := make(chan error, 4)
	var router *cluster.Router
	var alarmRouter durable.AlarmRouter
	health := ":7000"
	if creds != nil {
		startup, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		router, err = cluster.New(startup, p, m, registry, creds, ttl)
		if err != nil {
			return err
		}
		defer router.Close()
		alarmRouter = router
		api.Route = router.Invoke
		invoke = router.Invoke
		api.RouteStream = router.Stream
		health = ":7001"
		peers := router.Server()
		defer peers.Stop()
		l, err := net.Listen("tcp", ":7000")
		if err != nil {
			return err
		}
		go func() { errs <- peers.Serve(l) }()
		log.Printf("peer %s %s schema=%d", p.Self().Node, p.Self().Address, p.Self().MaxSchema)
	}
	if p != nil {
		run, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			p.RunAlarms(run, m, registry, alarmRouter)
		}()
		defer func() { stop(); <-done }()
	}
	rpc := api.GRPC()
	host := "127.0.0.1"
	if opts.Dir != "" {
		host = ""
	}
	listener, err := net.Listen("tcp", host+":9090")
	if err != nil {
		return err
	}
	defer rpc.Stop()
	public := http.NewServeMux()
	public.Handle("GET /chat/", http.StripPrefix("/chat", http.FileServerFS(chat.Files)))
	public.Handle("GET /editor/", http.StripPrefix("/editor", http.FileServerFS(editor.Files)))
	public.Handle("/", api.HTTP())
	web := &http.Server{Addr: host + ":8080", Handler: public, ReadTimeout: 10 * time.Second, WriteTimeout: 35 * time.Second}
	defer web.Close()
	httpListener, err := net.Listen("tcp", web.Addr)
	if err != nil {
		return err
	}
	log.Printf("HTTP %s, gRPC %s", web.Addr, listener.Addr())
	go func() { errs <- web.Serve(httpListener) }()
	go func() { errs <- rpc.Serve(listener) }()
	if opts.Dir != "" {
		mux := http.NewServeMux()
		mux.Handle("GET /metrics", promhttp.Handler())
		mux.HandleFunc("GET /ready", func(w http.ResponseWriter, _ *http.Request) {
			if ctx.Err() != nil || !p.Ready() {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		})
		probe := &http.Server{Addr: health, Handler: mux, ReadHeaderTimeout: 2 * time.Second}
		defer probe.Close()
		go func() { errs <- probe.ListenAndServe() }()
	}
	select {
	case <-ctx.Done():
		if router != nil {
			// Let endpoint removal propagate while continuing to serve.
			select {
			case <-time.After(15 * time.Second):
			case <-fenced:
				return durable.ErrFenced
			}
		}
		drain, cancel := context.WithTimeout(context.Background(), 35*time.Second)
		defer cancel()
		// Keep serving peer unary calls until public calls and staggered
		// stream closes finish. Announcing earlier strands live owners
		// behind the drain fence for the entire stream-close window.
		m.DrainStreams(drain, 5*time.Second)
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
		if router != nil {
			handoff, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			router.Drain(handoff)
			if err := p.AnnounceDrain(handoff, true); err != nil {
				log.Printf("deregister: %v", err)
			}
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
	return actor.Registry{"document": editor.Definition(), "chatroom": chatroom(), "counter": {
		Migrations: []string{"CREATE TABLE counter(n INTEGER NOT NULL); INSERT INTO counter VALUES(0)"},
		Methods: map[string]actor.Method{
			"get":       method("SELECT n FROM counter", true),
			"increment": method("UPDATE counter SET n=n+1 RETURNING n", false),
		},
	}}
}

func chatroom() actor.Definition {
	send := actor.Method{Retryable: true, Handle: func(ctx context.Context, t *actor.Turn, req *actor.Request) (*actor.Response, error) {
		if len(req.Payload) == 0 {
			return nil, actor.ErrInvalid
		}
		seq, err := t.EmitBroadcast(ctx, "", "message.created", req.Payload)
		if err != nil {
			return nil, err
		}
		if _, err := t.SQL.ExecContext(ctx, "INSERT INTO messages VALUES(?,?)", seq, req.Payload); err != nil {
			return nil, err
		}
		return &actor.Response{Payload: []byte(strconv.FormatUint(seq, 10))}, nil
	}}
	return actor.Definition{
		Migrations: []string{"CREATE TABLE messages(seq INTEGER PRIMARY KEY, body BLOB NOT NULL)"},
		Methods:    map[string]actor.Method{"send_message": send},
		Streams:    &actor.StreamConfig{},
	}
}
