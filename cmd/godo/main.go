// Command godo serves example actors backed by R2 or volatile local storage.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/pprof"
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
		if os.Getenv("WRITE_BEHIND_WINDOWS") != "" {
			return fmt.Errorf("WRITE_BEHIND_WINDOWS cannot be used with -local")
		}
		log.Print("VOLATILE development server: all state lost on exit")
		return listen(ctx, actor.NewVolatile(128<<20), actor.Options{GroupWindow: 2 * time.Millisecond}, counter(), nil, 0)
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	opts := actor.Options{
		BucketPrefix: cfg.Bucket.Prefix, GroupWindow: cfg.GroupCommitWindow,
		IdleDBClose: cfg.IdleDBCloseDelay, MaxOpenDBs: cfg.MaxOpenDBsPerPod,
		ActivationTimeout: 6 * time.Hour,
		OpenFresh:         os.Getenv("OPEN_FRESH") == "1",
		LeaseBoundedReads: os.Getenv("LEASE_BOUNDED_READS") == "1",
	}
	if raw := os.Getenv("MAX_DIRTY_ACTORS_PER_POD"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			return fmt.Errorf("MAX_DIRTY_ACTORS_PER_POD must be a positive integer")
		}
		opts.MaxDirtyActors = n
	}
	if raw := os.Getenv("MAX_ACTORS_PER_POD"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 256 || n > 100000 {
			return fmt.Errorf("MAX_ACTORS_PER_POD must be 256..100000")
		}
		opts.MaxActors = n
	}
	if raw := os.Getenv("ACTOR_GROWTH_RESERVE_MIB"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 2 || n > 32 {
			return fmt.Errorf("ACTOR_GROWTH_RESERVE_MIB must be 2..32")
		}
		opts.GrowthReserveBytes = int64(n) << 20
	}
	if raw := os.Getenv("ACTOR_RESTORE_RESERVE_MIB"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 4 || n > 1024 {
			return fmt.Errorf("ACTOR_RESTORE_RESERVE_MIB must be 4..1024")
		}
		opts.RestoreReserveBytes = int64(n) << 20
	}
	registry := counter()
	switch os.Getenv("ALARMS_ENABLED") {
	case "", "0":
	case "1":
		enableAlarms(registry)
	default:
		return fmt.Errorf("ALARMS_ENABLED must be 0 or 1")
	}
	if err := applyWriteBehind(registry, os.Getenv("WRITE_BEHIND_WINDOWS")); err != nil {
		return err
	}
	rollout := os.Getenv("PITR_ENABLED")
	if rollout != "" && rollout != "0" && rollout != "1" {
		return fmt.Errorf("PITR_ENABLED must be 0 or 1")
	}
	journalEnabled := os.Getenv("JOURNAL_ENABLED") == "1"
	inlineEnabled := journalEnabled
	if raw := os.Getenv("JOURNAL_INLINE"); raw != "" {
		if raw != "0" && raw != "1" {
			return fmt.Errorf("JOURNAL_INLINE must be 0 or 1")
		}
		inlineEnabled = raw == "1"
	}
	alarmShards := 16
	if raw := os.Getenv("ALARM_SHARDS"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 16 {
			return fmt.Errorf("ALARM_SHARDS must be an integer in [1, 16]")
		}
		alarmShards = n
	}
	repairInterval := time.Minute
	if raw := os.Getenv("ALARM_REPAIR_INTERVAL_S"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			return fmt.Errorf("ALARM_REPAIR_INTERVAL_S must be a positive integer")
		}
		repairInterval = time.Duration(n) * time.Second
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
	pub, err := durable.Open(startup, storeConfig(cfg, peer, rollout == "1", journalEnabled, inlineEnabled, alarmShards, repairInterval))
	if err != nil {
		return fmt.Errorf("storage startup: %w", err)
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
		if os.Getenv("PPROF_ENABLED") == "1" {
			mux.HandleFunc("GET /debug/pprof/", pprof.Index)
			mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
			mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
			mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
			mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
		}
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
			drainErr := router.DrainErr(handoff)
			if err := p.AnnounceDrain(handoff, true); err != nil {
				log.Printf("deregister: %v", err)
			}
			if drainErr != nil {
				return fmt.Errorf("drain failed: %w", drainErr)
			}
		} else if err := m.DrainErr(nil); err != nil {
			return fmt.Errorf("drain failed: %w", err)
		}
		return nil
	case <-fenced:
		return durable.ErrFenced
	case err := <-errs:
		return fmt.Errorf("serve: %w", err)
	}
}

func applyWriteBehind(registry actor.Registry, raw string) error {
	if raw == "" {
		return nil
	}
	var policy map[string]string
	if err := json.Unmarshal([]byte(raw), &policy); err != nil {
		return fmt.Errorf("invalid WRITE_BEHIND_WINDOWS JSON: %w", err)
	}
	for ns, val := range policy {
		def, ok := registry[ns]
		if !ok {
			return fmt.Errorf("unknown namespace %q in WRITE_BEHIND_WINDOWS", ns)
		}
		d, err := time.ParseDuration(val)
		if err != nil || d < 0 {
			return fmt.Errorf("invalid write-behind duration %q for %q", val, ns)
		}
		def.WriteBehindWindow = d
		registry[ns] = def
	}
	return nil
}

func storeConfig(cfg config.Config, peer durable.Peer, pitr, journal, inline bool, alarmShards int, repairInterval time.Duration) durable.Config {
	dc := durable.Config{
		Scheme:               cfg.Bucket.Scheme,
		Bucket:               cfg.Bucket.Name,
		Prefix:               cfg.Bucket.Prefix,
		LeaseTTL:             cfg.LeaseTTL,
		Peer:                 peer,
		CompactionRatio:      cfg.CompactionRatio,
		EnablePITR:           pitr,
		EnableJournal:        journal,
		EnableInline:         inline,
		EnableDeferredAlarms: os.Getenv("DEFERRED_ALARMS") == "1" || journal,
		AlarmShards:          alarmShards,
		AlarmRepairInterval:  repairInterval,
	}
	switch cfg.Bucket.Scheme {
	case "s3":
		dc.Endpoint = os.Getenv("AWS_ENDPOINT_URL_S3")
		if dc.Endpoint == "" {
			dc.Endpoint = os.Getenv("AWS_ENDPOINT_URL")
		}
		dc.Region = os.Getenv("AWS_REGION")
		dc.AccessKeyID = os.Getenv("AWS_ACCESS_KEY_ID")
		dc.SecretAccessKey = os.Getenv("AWS_SECRET_ACCESS_KEY")
		dc.SessionToken = os.Getenv("AWS_SESSION_TOKEN")
		dc.VirtualHostedStyle = os.Getenv("AWS_VIRTUAL_HOSTED_STYLE_REQUEST") == "true" || os.Getenv("AWS_VIRTUAL_HOSTED_STYLE_REQUEST") == "1"
	case "az":
		dc.Endpoint = os.Getenv("AZURE_STORAGE_SERVICE_ENDPOINT")
		dc.Account = os.Getenv("AZURE_STORAGE_ACCOUNT")
		dc.SecretAccessKey = os.Getenv("AZURE_STORAGE_KEY")
		dc.BearerToken = os.Getenv("AZURE_STORAGE_TOKEN")
	default:
		dc.Endpoint = os.Getenv("R2_ENDPOINT")
		dc.AccessKeyID = os.Getenv("R2_ACCESS_KEY_ID")
		dc.SecretAccessKey = os.Getenv("R2_SECRET_ACCESS_KEY")
	}
	return dc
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
